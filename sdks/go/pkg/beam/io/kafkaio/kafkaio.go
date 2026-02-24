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

// Package kafkaio contains transforms for reading from and writing to Apache Kafka.
//
// Read reads records from a Kafka topic and returns a PCollection<KafkaRecord>.
// By default it reads unboundedly (until the pipeline is cancelled). Use
// ReadMaxNumRecords or ReadMaxReadTime to produce a bounded read.
//
// Write writes a PCollection<KafkaRecord> to Kafka. Each element's Topic
// field determines which topic the record is written to.
package kafkaio

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/apache/beam/sdks/v2/go/pkg/beam"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/core/graph/mtime"
	"github.com/apache/beam/sdks/v2/go/pkg/beam/register"
	"github.com/twmb/franz-go/pkg/kgo"
)

const defaultPollTimeout = 2 * time.Second

// splitBrokers splits a comma-separated list of broker addresses, trims
// whitespace from each element, and filters out any empty entries. This
// prevents empty strings from reaching franz-go, which would otherwise treat
// them as ":9092" and silently route traffic to localhost.
func splitBrokers(s string) []string {
	parts := strings.Split(s, ",")
	result := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			result = append(result, trimmed)
		}
	}
	return result
}

func init() {
	register.DoFn3x1[context.Context, []byte, func(beam.EventTime, KafkaRecord), error](&readFn{})
	register.Emitter2[beam.EventTime, KafkaRecord]()
	beam.RegisterType(reflect.TypeOf((*KafkaRecord)(nil)).Elem())
	beam.RegisterType(reflect.TypeOf((*RecordHeader)(nil)).Elem())

	register.DoFn2x1[context.Context, KafkaRecord, error](&writeFn{})
}

// RecordHeader is a Kafka record header key-value pair.
type RecordHeader struct {
	Key   string
	Value []byte
}

// KafkaRecord represents a single record read from or written to Kafka.
type KafkaRecord struct {
	// Topic is the Kafka topic the record belongs to.
	Topic string
	// Partition is the partition of the topic the record belongs to.
	Partition int32
	// Offset is the offset of the record within the partition.
	Offset int64
	// Timestamp is the timestamp of the record (in UTC).
	Timestamp time.Time
	// Headers contains optional key-value metadata attached to the record.
	Headers []RecordHeader
	// Key is the record key, used for partition assignment when producing.
	Key []byte
	// Value is the record payload.
	Value []byte
}

// readOption holds the configuration for a Read transform.
type readOption struct {
	MaxNumRecords int64
	MaxReadTime   time.Duration
}

// ReadOptionFn is a function that configures a Read transform.
type ReadOptionFn func(*readOption) error

// ReadMaxNumRecords sets the maximum number of records to read. When reached
// the read transform stops.
func ReadMaxNumRecords(n int64) ReadOptionFn {
	return func(o *readOption) error {
		if n <= 0 {
			return fmt.Errorf("MaxNumRecords must be > 0, got %d", n)
		}
		o.MaxNumRecords = n
		return nil
	}
}

// ReadMaxReadTime sets the maximum duration to read records. The read
// transform stops after the duration has elapsed since reading began.
func ReadMaxReadTime(d time.Duration) ReadOptionFn {
	return func(o *readOption) error {
		if d <= 0 {
			return fmt.Errorf("MaxReadTime must be positive, got %v", d)
		}
		o.MaxReadTime = d
		return nil
	}
}

// Read reads records from one or more Kafka topics and returns a PCollection<KafkaRecord>.
// The bootstrapServers argument is a comma-separated list of Kafka broker
// addresses (e.g. "localhost:9092"). The topics argument is the list of topic
// names to read from.
//
// By default, records are read from the beginning of each topic until the
// pipeline is cancelled. Use ReadMaxNumRecords or ReadMaxReadTime options to
// produce a bounded read.
func Read(
	s beam.Scope,
	bootstrapServers string,
	topics []string,
	opts ...ReadOptionFn,
) beam.PCollection {
	s = s.Scope("kafkaio.Read")

	if len(splitBrokers(bootstrapServers)) == 0 {
		panic("kafkaio.Read: bootstrapServers contains no valid broker addresses")
	}
	if len(topics) == 0 {
		panic("kafkaio.Read: at least one topic must be specified")
	}
	for _, t := range topics {
		if strings.TrimSpace(t) == "" {
			panic("kafkaio.Read: topic names must not be empty")
		}
	}

	option := &readOption{
		MaxNumRecords: math.MaxInt64,
	}

	for _, opt := range opts {
		if err := opt(option); err != nil {
			panic(fmt.Sprintf("kafkaio.Read: invalid option: %v", err))
		}
	}

	imp := beam.Impulse(s)
	return beam.ParDo(s, newReadFn(bootstrapServers, topics, option), imp)
}

// Write writes a PCollection<KafkaRecord> to Kafka. Each element's Topic field
// determines which Kafka topic the record is written to. The bootstrapServers
// argument is a comma-separated list of Kafka broker addresses.
func Write(s beam.Scope, bootstrapServers string, col beam.PCollection) {
	s = s.Scope("kafkaio.Write")
	if len(splitBrokers(bootstrapServers)) == 0 {
		panic("kafkaio.Write: bootstrapServers contains no valid broker addresses")
	}
	beam.ParDo0(s, &writeFn{BootstrapServers: bootstrapServers}, col)
}

// readFn is the DoFn that reads records from Kafka.
// It is triggered by a single impulse element and runs until MaxNumRecords
// records have been read, MaxReadTime has elapsed, or the context is cancelled.
type readFn struct {
	BootstrapServers string
	Topics           []string
	MaxNumRecords    int64
	MaxReadTime      time.Duration
	client           *kgo.Client
}

func newReadFn(bootstrapServers string, topics []string, option *readOption) *readFn {
	return &readFn{
		BootstrapServers: bootstrapServers,
		Topics:           topics,
		MaxNumRecords:    option.MaxNumRecords,
		MaxReadTime:      option.MaxReadTime,
	}
}

func (fn *readFn) Setup() error {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(splitBrokers(fn.BootstrapServers)...),
		kgo.ConsumeTopics(fn.Topics...),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		return fmt.Errorf("kafkaio: error creating Kafka client: %w", err)
	}
	fn.client = client
	return nil
}

func (fn *readFn) Teardown() {
	if fn.client != nil {
		fn.client.Close()
	}
}

// ProcessElement reads records from Kafka until the configured bound is reached
// or the bundle context is cancelled.
func (fn *readFn) ProcessElement(
	ctx context.Context,
	_ []byte,
	emit func(beam.EventTime, KafkaRecord),
) error {
	var count int64
	var deadline time.Time
	if fn.MaxReadTime > 0 {
		deadline = time.Now().Add(fn.MaxReadTime)
	}

	for {
		if count >= fn.MaxNumRecords {
			return nil
		}
		if !deadline.IsZero() && time.Now().After(deadline) {
			return nil
		}
		if ctx.Err() != nil {
			return nil
		}

		pollCtx, cancel := context.WithTimeout(ctx, defaultPollTimeout)
		fetches := fn.client.PollFetches(pollCtx)
		cancel()

		if fetches.IsClientClosed() {
			return nil
		}

		// Process all available records before checking for errors, so that
		// records from healthy partitions are not dropped when another
		// partition has a transient error.
		iter := fetches.RecordIter()
		for !iter.Done() {
			if count >= fn.MaxNumRecords {
				break
			}
			rec := iter.Next()

			headers := make([]RecordHeader, len(rec.Headers))
			for i, h := range rec.Headers {
				headers[i] = RecordHeader{Key: h.Key, Value: h.Value}
			}

			kafkaRec := KafkaRecord{
				Topic:     rec.Topic,
				Partition: rec.Partition,
				Offset:    rec.Offset,
				Timestamp: rec.Timestamp.UTC(),
				Headers:   headers,
				Key:       rec.Key,
				Value:     rec.Value,
			}

			et := mtime.FromTime(rec.Timestamp)
			emit(et, kafkaRec)
			count++
		}

		// If we have already collected all requested records, return
		// without checking for errors; the fetch may have included errors
		// from partitions we no longer need to read.
		if count >= fn.MaxNumRecords {
			return nil
		}

		// Check for per-partition errors, ignoring context errors which
		// indicate a poll timeout or bundle context cancellation.
		// ErrClientClosed is also filtered here as a defensive measure,
		// since the IsClientClosed() guard above already handles it.
		var fetchErr error
		fetches.EachError(func(_ string, _ int32, err error) {
			if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || errors.Is(err, kgo.ErrClientClosed) {
				return
			}
			if fetchErr == nil {
				fetchErr = err
			}
		})
		if fetchErr != nil {
			return fmt.Errorf("kafkaio: fetch error: %w", fetchErr)
		}
	}
}

// writeFn is the DoFn that writes KafkaRecords to Kafka.
type writeFn struct {
	BootstrapServers string
	client           *kgo.Client
	mu               sync.Mutex
	firstErr         error
}

func (fn *writeFn) Setup() error {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(splitBrokers(fn.BootstrapServers)...),
	)
	if err != nil {
		return fmt.Errorf("kafkaio: error creating Kafka client: %w", err)
	}
	fn.client = client
	return nil
}

func (fn *writeFn) Teardown() {
	if fn.client != nil {
		fn.client.Close()
	}
}

func (fn *writeFn) ProcessElement(ctx context.Context, rec KafkaRecord) error {
	fn.mu.Lock()
	err := fn.firstErr
	fn.mu.Unlock()
	if err != nil {
		return fmt.Errorf("kafkaio: error from earlier record: %w", err)
	}

	if strings.TrimSpace(rec.Topic) == "" {
		return fmt.Errorf("kafkaio: KafkaRecord.Topic must not be empty or blank")
	}
	headers := make([]kgo.RecordHeader, len(rec.Headers))
	for i, h := range rec.Headers {
		headers[i] = kgo.RecordHeader{Key: h.Key, Value: h.Value}
	}

	kgoRec := &kgo.Record{
		Topic:     rec.Topic,
		Key:       rec.Key,
		Value:     rec.Value,
		Headers:   headers,
		Timestamp: rec.Timestamp,
	}

	fn.client.Produce(ctx, kgoRec, func(_ *kgo.Record, produceErr error) {
		if produceErr != nil {
			fn.mu.Lock()
			if fn.firstErr == nil {
				fn.firstErr = produceErr
			}
			fn.mu.Unlock()
		}
	})
	return nil
}

func (fn *writeFn) FinishBundle(ctx context.Context) error {
	if err := fn.client.Flush(ctx); err != nil {
		return fmt.Errorf("kafkaio: error flushing records: %w", err)
	}
	fn.mu.Lock()
	err := fn.firstErr
	fn.firstErr = nil
	fn.mu.Unlock()
	if err != nil {
		return fmt.Errorf("kafkaio: error producing record: %w", err)
	}
	return nil
}
