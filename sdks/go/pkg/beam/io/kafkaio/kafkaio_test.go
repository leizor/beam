// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements.  See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License.  You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package kafkaio

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/apache/beam/sdks/v2/go/pkg/beam"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/testing/passert"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/testing/ptest"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestMain(m *testing.M) {
	ptest.Main(m)
}

// --- Unit tests for options ---

func TestReadMaxNumRecords_valid(t *testing.T) {
	opt := &readOption{MaxNumRecords: 100}
	if err := ReadMaxNumRecords(50)(opt); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if opt.MaxNumRecords != 50 {
		t.Errorf("MaxNumRecords = %d, want 50", opt.MaxNumRecords)
	}
}

func TestReadMaxNumRecords_invalid(t *testing.T) {
	opt := &readOption{}
	if err := ReadMaxNumRecords(0)(opt); err == nil {
		t.Error("expected error for MaxNumRecords=0, got nil")
	}
	if err := ReadMaxNumRecords(-1)(opt); err == nil {
		t.Error("expected error for MaxNumRecords=-1, got nil")
	}
}

func TestReadMaxReadTime_valid(t *testing.T) {
	opt := &readOption{}
	if err := ReadMaxReadTime(5 * time.Second)(opt); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if opt.MaxReadTime != 5*time.Second {
		t.Errorf("MaxReadTime = %v, want 5s", opt.MaxReadTime)
	}
}

func TestReadMaxReadTime_invalid(t *testing.T) {
	opt := &readOption{}
	if err := ReadMaxReadTime(0)(opt); err == nil {
		t.Error("expected error for MaxReadTime=0, got nil")
	}
	if err := ReadMaxReadTime(-time.Second)(opt); err == nil {
		t.Error("expected error for negative MaxReadTime, got nil")
	}
}

// --- Unit tests for splitBrokers ---

func TestSplitBrokers(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  []string
	}{
		{
			name:  "single broker",
			input: "host1:9092",
			want:  []string{"host1:9092"},
		},
		{
			name:  "multiple brokers with spaces",
			input: "host1:9092, host2:9092",
			want:  []string{"host1:9092", "host2:9092"},
		},
		{
			name:  "empty entry in middle filtered out",
			input: "host1:9092,,host2:9092",
			want:  []string{"host1:9092", "host2:9092"},
		},
		{
			name:  "whitespace-only entry filtered out",
			input: "host1:9092, ,host2:9092",
			want:  []string{"host1:9092", "host2:9092"},
		},
		{
			name:  "all entries empty returns empty slice",
			input: ",,,",
			want:  []string{},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := splitBrokers(tc.input)
			if len(got) != len(tc.want) {
				t.Fatalf("splitBrokers(%q) = %v, want %v", tc.input, got, tc.want)
			}
			for i := range got {
				if got[i] != tc.want[i] {
					t.Errorf("splitBrokers(%q)[%d] = %q, want %q", tc.input, i, got[i], tc.want[i])
				}
			}
		})
	}
}

// --- Unit tests for Read/Write validation ---

func TestRead_panicOnEmptyBrokers(t *testing.T) {
	tests := []struct {
		name   string
		brokers string
	}{
		{name: "empty string", brokers: ""},
		{name: "whitespace only", brokers: "   "},
		{name: "commas only", brokers: ",,,"},
		{name: "whitespace entries only", brokers: " , , "},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if r := recover(); r == nil {
					t.Errorf("Read(%q) did not panic", tc.brokers)
				}
			}()
			_, s := beam.NewPipelineWithRoot()
			Read(s, tc.brokers, []string{"topic"})
		})
	}
}

func TestRead_panicOnEmptyTopics(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Error("Read with empty topics did not panic")
		}
	}()
	_, s := beam.NewPipelineWithRoot()
	Read(s, "localhost:9092", []string{})
}

func TestRead_panicOnBlankTopicName(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Error("Read with blank topic name did not panic")
		}
	}()
	_, s := beam.NewPipelineWithRoot()
	Read(s, "localhost:9092", []string{"  "})
}

func TestWrite_panicOnEmptyBrokers(t *testing.T) {
	tests := []struct {
		name    string
		brokers string
	}{
		{name: "empty string", brokers: ""},
		{name: "whitespace only", brokers: "   "},
		{name: "commas only", brokers: ",,,"},
		{name: "whitespace entries only", brokers: " , , "},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if r := recover(); r == nil {
					t.Errorf("Write(%q) did not panic", tc.brokers)
				}
			}()
			_, s := beam.NewPipelineWithRoot()
			col := beam.CreateList(s, []KafkaRecord{})
			Write(s, tc.brokers, col)
		})
	}
}

func TestWrite_blankTopic(t *testing.T) {
	fn := &writeFn{}
	err := fn.ProcessElement(context.Background(), KafkaRecord{Topic: "   ", Value: []byte("v")})
	if err == nil {
		t.Error("expected error for whitespace-only topic, got nil")
	}
}

// --- Integration tests using kfake ---

// newFakeCluster creates a single-broker kfake cluster and returns it along
// with the broker address. The cluster is automatically closed when the test
// finishes.
func newFakeCluster(t *testing.T, topics ...string) (*kfake.Cluster, string) {
	t.Helper()

	opts := []kfake.Opt{kfake.AllowAutoTopicCreation()}
	if len(topics) > 0 {
		opts = append(opts, kfake.SeedTopics(1, topics...))
	}

	c, err := kfake.NewCluster(opts...)
	if err != nil {
		t.Fatalf("kfake.NewCluster: %v", err)
	}
	t.Cleanup(c.Close)

	addrs := c.ListenAddrs()
	if len(addrs) == 0 {
		t.Fatal("kfake cluster has no listen addresses")
	}
	return c, addrs[0]
}

// produceRecords writes records to a kfake cluster and returns when they are
// all acknowledged.
func produceRecords(t *testing.T, bootstrapServer string, records []*kgo.Record) {
	t.Helper()

	client, err := kgo.NewClient(kgo.SeedBrokers(bootstrapServer))
	if err != nil {
		t.Fatalf("kgo.NewClient: %v", err)
	}
	defer client.Close()

	results := client.ProduceSync(context.Background(), records...)
	if err := results.FirstErr(); err != nil {
		t.Fatalf("ProduceSync: %v", err)
	}
}

// consumeAll polls a kfake cluster until numRecords have been received and
// returns them. It fails the test if it times out.
func consumeAll(t *testing.T, bootstrapServer string, topic string, numRecords int) []*kgo.Record {
	t.Helper()

	client, err := kgo.NewClient(
		kgo.SeedBrokers(bootstrapServer),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		t.Fatalf("kgo.NewClient: %v", err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var got []*kgo.Record
	for len(got) < numRecords {
		fetches := client.PollFetches(ctx)
		if fetches.IsClientClosed() {
			t.Fatalf("client closed before collecting all records: got %d, want %d", len(got), numRecords)
		}
		if err := ctx.Err(); err != nil {
			t.Fatalf("timed out waiting for %d records, got %d", numRecords, len(got))
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
				return
			}
			t.Errorf("consumeAll: fetch error on topic %s partition %d: %v", topic, partition, err)
		})
		fetches.EachRecord(func(r *kgo.Record) {
			got = append(got, r)
		})
	}
	return got
}

func TestWrite(t *testing.T) {
	topic := "test-write"
	_, addr := newFakeCluster(t, topic)

	ts := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	input := []KafkaRecord{
		{Topic: topic, Key: []byte("k1"), Value: []byte("v1"), Timestamp: ts},
		{Topic: topic, Key: []byte("k2"), Value: []byte("v2"), Timestamp: ts},
		{Topic: topic, Key: []byte("k3"), Value: []byte("v3"), Timestamp: ts},
	}

	p, s := beam.NewPipelineWithRoot()
	col := beam.CreateList(s, input)
	Write(s, addr, col)

	ptest.RunAndValidate(t, p)

	// Verify records appeared in Kafka using order-independent comparison,
	// since Beam does not guarantee PCollection element ordering.
	got := consumeAll(t, addr, topic, len(input))
	if len(got) != len(input) {
		t.Fatalf("got %d records, want %d", len(got), len(input))
	}
	type wantRecord struct {
		value     string
		timestamp time.Time
	}
	wantByKey := make(map[string]wantRecord, len(input))
	for _, r := range input {
		wantByKey[string(r.Key)] = wantRecord{value: string(r.Value), timestamp: r.Timestamp.Truncate(time.Millisecond)}
	}
	for _, r := range got {
		want, ok := wantByKey[string(r.Key)]
		if !ok {
			t.Errorf("unexpected key %q in Kafka output", r.Key)
			continue
		}
		if string(r.Value) != want.value {
			t.Errorf("key %q: Value=%q, want %q", r.Key, r.Value, want.value)
		}
		if got := r.Timestamp.Truncate(time.Millisecond); !got.Equal(want.timestamp) {
			t.Errorf("key %q: Timestamp=%v, want %v", r.Key, got, want.timestamp)
		}
	}
}

func TestWrite_withHeaders(t *testing.T) {
	topic := "test-write-headers"
	_, addr := newFakeCluster(t, topic)

	input := []KafkaRecord{
		{
			Topic: topic,
			Key:   []byte("k1"),
			Value: []byte("v1"),
			Headers: []RecordHeader{
				{Key: "env", Value: []byte("test")},
			},
		},
	}

	p, s := beam.NewPipelineWithRoot()
	col := beam.CreateList(s, input)
	Write(s, addr, col)

	ptest.RunAndValidate(t, p)

	got := consumeAll(t, addr, topic, 1)
	if len(got) != 1 {
		t.Fatalf("got %d records, want 1", len(got))
	}
	if len(got[0].Headers) != 1 {
		t.Fatalf("got %d headers, want 1", len(got[0].Headers))
	}
	if got[0].Headers[0].Key != "env" {
		t.Errorf("header key = %q, want %q", got[0].Headers[0].Key, "env")
	}
	if string(got[0].Headers[0].Value) != "test" {
		t.Errorf("header value = %q, want %q", got[0].Headers[0].Value, "test")
	}
}

func TestRead_bounded(t *testing.T) {
	topic := "test-read-bounded"
	_, addr := newFakeCluster(t, topic)

	ts := time.Date(2024, 6, 1, 12, 0, 0, 0, time.UTC)
	records := []*kgo.Record{
		{Topic: topic, Key: []byte("k1"), Value: []byte("v1"), Timestamp: ts},
		{Topic: topic, Key: []byte("k2"), Value: []byte("v2"), Timestamp: ts},
		{Topic: topic, Key: []byte("k3"), Value: []byte("v3"), Timestamp: ts},
	}
	produceRecords(t, addr, records)

	want := make([]any, len(records))
	for i, r := range records {
		want[i] = KafkaRecord{
			Topic:     topic,
			Partition: 0,
			Offset:    int64(i),
			Timestamp: r.Timestamp.UTC(),
			Headers:   []RecordHeader{},
			Key:       r.Key,
			Value:     r.Value,
		}
	}

	p, s := beam.NewPipelineWithRoot()
	got := Read(s, addr, []string{topic}, ReadMaxNumRecords(int64(len(records))))

	passert.Equals(s, got, want...)
	ptest.RunAndValidate(t, p)
}

func TestRead_count(t *testing.T) {
	topic := "test-read-count"
	_, addr := newFakeCluster(t, topic)

	numRecords := 5
	records := make([]*kgo.Record, numRecords)
	for i := range records {
		records[i] = &kgo.Record{
			Topic: topic,
			Key:   []byte(fmt.Sprintf("key-%d", i)),
			Value: []byte(fmt.Sprintf("val-%d", i)),
		}
	}
	produceRecords(t, addr, records)

	p, s := beam.NewPipelineWithRoot()
	got := Read(s, addr, []string{topic}, ReadMaxNumRecords(int64(numRecords)))

	passert.Count(s, got, "record count", numRecords)
	ptest.RunAndValidate(t, p)
}

// TestRead_maxReadTime verifies that ReadMaxReadTime causes the pipeline to
// stop after the specified duration.
func TestRead_maxReadTime(t *testing.T) {
	topic := "test-read-time"
	_, addr := newFakeCluster(t, topic)

	records := []*kgo.Record{
		{Topic: topic, Key: []byte("k1"), Value: []byte("v1")},
		{Topic: topic, Key: []byte("k2"), Value: []byte("v2")},
	}
	produceRecords(t, addr, records)

	p, s := beam.NewPipelineWithRoot()
	// Read with a short timeout - the pipeline should stop after the duration elapses.
	// We do not assert an exact count because MaxReadTime only guarantees termination,
	// not that any specific number of records will be read within the window.
	Read(s, addr, []string{topic}, ReadMaxReadTime(3*time.Second))

	// Verify the pipeline terminates without error.
	ptest.RunAndValidate(t, p)
}

func TestWriteThenRead(t *testing.T) {
	topic := "test-write-then-read"
	_, addr := newFakeCluster(t, topic)

	ts := time.Date(2024, 3, 15, 10, 30, 0, 0, time.UTC)
	toWrite := []KafkaRecord{
		{Topic: topic, Key: []byte("key1"), Value: []byte("hello"), Timestamp: ts},
		{Topic: topic, Key: []byte("key2"), Value: []byte("world"), Timestamp: ts},
	}

	// Write records.
	{
		p, s := beam.NewPipelineWithRoot()
		col := beam.CreateList(s, toWrite)
		Write(s, addr, col)
		ptest.RunAndValidate(t, p)
	}

	// Read them back.
	{
		p, s := beam.NewPipelineWithRoot()
		got := Read(s, addr, []string{topic}, ReadMaxNumRecords(int64(len(toWrite))))
		passert.Count(s, got, "write-then-read", len(toWrite))
		ptest.RunAndValidate(t, p)
	}
}
