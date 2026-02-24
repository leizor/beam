# KafkaIO

KafkaIO provides Apache Beam transforms for reading from and writing to
[Apache Kafka](https://kafka.apache.org/). It uses
[franz-go](https://github.com/twmb/franz-go) as the underlying Kafka client.

## Installation

The package is part of the Apache Beam Go SDK:

```
import "github.com/apache/beam/sdks/v2/go/pkg/beam/io/kafkaio"
```

## Records

All operations use the `KafkaRecord` type:

```go
type KafkaRecord struct {
    Topic     string
    Partition int32
    Offset    int64
    Timestamp time.Time       // always in UTC
    Headers   []RecordHeader
    Key       []byte
    Value     []byte
}

type RecordHeader struct {
    Key   string
    Value []byte
}
```

## Reading from Kafka

`Read` reads records from a Kafka topic and returns a
`PCollection<KafkaRecord>`. Records are consumed starting from the earliest
available offset.

### Unbounded read (streaming)

By default, `Read` runs until the pipeline is cancelled:

```go
p, s := beam.NewPipelineWithRoot()

col := kafkaio.Read(s, "localhost:9092", []string{"my-topic"})
// col is a PCollection<KafkaRecord>
```

### Bounded read by record count

Use `ReadMaxNumRecords` to stop after reading a fixed number of records:

```go
col := kafkaio.Read(s, "localhost:9092", []string{"my-topic"},
    kafkaio.ReadMaxNumRecords(1000),
)
```

### Bounded read by time

Use `ReadMaxReadTime` to stop after a duration has elapsed:

```go
col := kafkaio.Read(s, "localhost:9092", []string{"my-topic"},
    kafkaio.ReadMaxReadTime(5*time.Minute),
)
```

### Bootstrap servers

The `bootstrapServers` argument accepts a comma-separated list of
`host:port` pairs:

```go
col := kafkaio.Read(s, "broker1:9092,broker2:9092", []string{"my-topic"})
```

## Writing to Kafka

`Write` writes a `PCollection<KafkaRecord>` to Kafka. The `Topic` field on
each `KafkaRecord` element determines which topic the record is written to.

Note: when writing records, the `Topic`, `Key`, `Value`, `Headers`, and
`Timestamp` fields are forwarded to Kafka. The `Partition` and `Offset` fields
are ignored; Kafka assigns the partition and offset. A zero `Timestamp` is
replaced with the current time by the Kafka client.

```go
p, s := beam.NewPipelineWithRoot()

records := []kafkaio.KafkaRecord{
    {Topic: "my-topic", Key: []byte("key1"), Value: []byte("hello")},
    {Topic: "my-topic", Key: []byte("key2"), Value: []byte("world")},
}

col := beam.CreateList(s, records)
kafkaio.Write(s, "localhost:9092", col)
```

## Full example

```go
package main

import (
    "context"
    "log"

    "github.com/apache/beam/sdks/v2/go/pkg/beam"
    "github.com/apache/beam/sdks/v2/go/pkg/beam/io/kafkaio"
    "github.com/apache/beam/sdks/v2/go/pkg/beam/x/beamx"
    "github.com/apache/beam/sdks/v2/go/pkg/beam/x/debug"
)

func main() {
    beam.Init()
    p, s := beam.NewPipelineWithRoot()

    // Read the first 100 records from a topic.
    col := kafkaio.Read(s, "localhost:9092", []string{"events"},
        kafkaio.ReadMaxNumRecords(100),
    )

    debug.Print(s, col)

    if err := beamx.Run(context.Background(), p); err != nil {
        log.Fatalf("Failed to run pipeline: %v", err)
    }
}
```

## Limitations

- Reads always start from the **earliest** offset. There is currently no option
  to start from the latest offset or a specific offset.
- The `Read` transform does not use a Kafka consumer group, so offsets are not
  committed. Each pipeline run reads from the beginning of the topic.
- Unbounded reads do not provide Beam watermark estimates. For production
  streaming use cases, consider implementing a custom watermark strategy.
- `ReadMaxReadTime` has a granularity of approximately 2 seconds (the internal
  poll timeout). The pipeline may read for up to 2 seconds longer than the
  specified duration, and records fetched in the final poll batch after the
  deadline are still emitted.
