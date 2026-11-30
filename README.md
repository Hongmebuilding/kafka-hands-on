[![progress-banner](https://backend.codecrafters.io/progress/kafka/d2eeb3e4-68e2-4b08-8ab6-040a1f9a733a)](https://app.codecrafters.io/users/Hongmebuilding?r=2qF)

# Building a Kafka Broker in Java

A toy Kafka broker written in plain Java, with no external dependencies. It speaks the Kafka
wire protocol over TCP, reads topic metadata from the KRaft cluster metadata log, and stores
and serves record batches on disk.

Built for the CodeCrafters
["Build Your Own Kafka"](https://codecrafters.io/challenges/kafka) challenge.

## Why I built this

I wanted to understand how Kafka works internally: not just how to use it as a library, but
how a broker actually reads a request, handles it and stores the data. This small broker is
my way of finding out.

## What I achieved

I passed **all 25 stages** of the challenge.

| Part | What it covers | Stages |
|---|---|:---:|
| Base | TCP server, correlation ID, `ApiVersions` | 5 / 5 |
| Concurrent Clients | Serial and concurrent requests | 2 / 2 |
| Listing Partitions | `DescribeTopicPartitions` | 5 / 5 |
| Consuming Messages | `Fetch` | 6 / 6 |
| Producing Messages | `Produce` | 7 / 7 |

### Supported APIs

| API | Key | Version | Behaviour |
|---|:---:|:---:|---|
| `Produce` | 0 | v11 | Checks that the topic and partition exist (error `3` if not), then appends the record batch to the partition log |
| `Fetch` | 1 | v16 | Returns the record batches stored on disk (error `100` for an unknown topic ID) |
| `ApiVersions` | 18 | v4 | Lists the supported APIs (error `35` for an unsupported version) |
| `DescribeTopicPartitions` | 75 | v0 | Returns topic IDs and partition details, sorted by topic name (error `3` for an unknown topic) |

### What I worked with

- **Binary protocol:** big-endian integers, unsigned and zigzag varints, compact strings and
  arrays, tagged fields, and request and response header versions
- **Storage format:** parsing `TopicRecord` and `PartitionRecord` from the
  `__cluster_metadata` log, and writing `RecordBatch` data to partition logs
- **Server basics:** message framing over TCP, one thread per connection, and synchronized
  appends
- **Java:** records, switch expressions, try-with-resources and `ByteBuffer`

## How it works

A message produced to the broker is written to disk as received, and a fetch reads it back.

```mermaid
sequenceDiagram
    participant C as Client
    participant B as Broker
    participant M as Cluster metadata log
    participant L as Partition log

    C->>B: Produce v11 with a record batch
    B->>M: Do the topic and partition exist?
    B->>L: Append the batch unchanged
    B-->>C: error_code 0, or 3 if not found

    C->>B: Fetch v16 with a topic ID and partition
    B->>M: Look up the topic name
    B->>L: Read the log file
    B-->>C: Record batches
```

Logs follow Kafka's directory layout:

```text
<log dir>/
├── __cluster_metadata-0/00000000000000000000.log     # topics and partitions
└── <topic>-<partition>/00000000000000000000.log      # record batches
```

### Code layout

| File | Role |
|---|---|
| [`Main.java`](src/main/java/Main.java) | TCP server, request dispatch and the four API handlers |
| [`ClusterMetadata.java`](src/main/java/ClusterMetadata.java) | Parser for the cluster metadata log |
| [`ByteUtils.java`](src/main/java/ByteUtils.java) | Readers and writers for Kafka's primitive types |
| [`Basic.java`](src/main/java/Basic.java) | Early single-request version, kept for reference |

## Timeline

Built from 26 to 30 November 2026. Most commits are `codecrafters submit` checkpoints, so the
descriptions below summarize what each one changed. Some stages passed with code written for
an earlier one, so there is not one commit per stage.

### 26 Nov: protocol basics

| Commit | Milestone |
|---|---|
| [`dcdccee`](https://github.com/Hongmebuilding/kafka-hands-on/commit/dcdccee) | Accept a TCP connection on port 9092 |
| [`0618558`](https://github.com/Hongmebuilding/kafka-hands-on/commit/0618558) | Send a first response with a correlation ID |
| [`f027baf`](https://github.com/Hongmebuilding/kafka-hands-on/commit/f027baf) | Echo the correlation ID from the request |
| [`6ac1429`](https://github.com/Hongmebuilding/kafka-hands-on/commit/6ac1429) | Parse the API version and reject unsupported ones |
| [`f2207a1`](https://github.com/Hongmebuilding/kafka-hands-on/commit/f2207a1) | Build the full `ApiVersions` response and add `ByteUtils` |
| [`9abe12c`](https://github.com/Hongmebuilding/kafka-hands-on/commit/9abe12c) | Handle multiple requests on one connection |

### 29 Nov: concurrency and metadata

| Commit | Milestone |
|---|---|
| [`c273699`](https://github.com/Hongmebuilding/kafka-hands-on/commit/c273699) | Serve concurrent clients with a thread per connection |
| [`d2e7745`](https://github.com/Hongmebuilding/kafka-hands-on/commit/d2e7745) | Advertise `DescribeTopicPartitions` |
| [`b3145ca`](https://github.com/Hongmebuilding/kafka-hands-on/commit/b3145ca) | Respond to unknown topics |
| [`5260101`](https://github.com/Hongmebuilding/kafka-hands-on/commit/5260101) | Parse the cluster metadata log and return real partitions |

### 30 Nov: consuming and producing

| Commit | Milestone |
|---|---|
| [`14b1799`](https://github.com/Hongmebuilding/kafka-hands-on/commit/14b1799) | Describe multiple topics, sorted by name |
| [`63b83ca`](https://github.com/Hongmebuilding/kafka-hands-on/commit/63b83ca) | Advertise `Fetch` |
| [`fddfa6d`](https://github.com/Hongmebuilding/kafka-hands-on/commit/fddfa6d) | Answer a `Fetch` with no topics |
| [`3b4c94a`](https://github.com/Hongmebuilding/kafka-hands-on/commit/3b4c94a) | Parse `Fetch` topics and report unknown topic IDs |
| [`5f6bf19`](https://github.com/Hongmebuilding/kafka-hands-on/commit/5f6bf19) | Serve record batches from disk |
| [`b5701aa`](https://github.com/Hongmebuilding/kafka-hands-on/commit/b5701aa) | Advertise `Produce` |
| [`2255207`](https://github.com/Hongmebuilding/kafka-hands-on/commit/2255207) | Answer `Produce` with an error response |
| [`455fc4f`](https://github.com/Hongmebuilding/kafka-hands-on/commit/455fc4f) | Validate topics and partitions against the metadata |
| [`ddab46c`](https://github.com/Hongmebuilding/kafka-hands-on/commit/ddab46c) | Persist produced record batches |

## Limitations and next steps

This is a learning project, checked with the CodeCrafters tester rather than a real Kafka
client.

- [ ] Assign offsets: `base_offset` is always `0`, so a second produce to a partition appends
      data without new offsets
- [ ] Honour `fetch_offset` and `max_wait_ms`: a fetch returns the whole log file immediately
- [ ] Match the advertised version ranges: only the versions in the table above are encoded
- [ ] Validate record batch CRCs and check the log directory UUID
- [ ] Apply partition changes and topic removals from the metadata log, and cache it instead
      of reading it on every request
- [ ] Support multiple log segments, and keep a fetch from reading a half-written batch
- [ ] Use varints for every length: some are still assumed to fit in one byte

## Run it locally

You need JDK 21 or later.

```sh
javac -encoding UTF-8 -d target/classes src/main/java/*.java

java -Dmetadata.log=/path/to/__cluster_metadata-0/00000000000000000000.log \
     -Dlog.dir=/path/to/log-dir \
     -cp target/classes Main
```

The broker listens on port `9092`. Both options default to locations under
`/tmp/kraft-combined-logs`. Without a metadata log, every topic is reported as unknown.

To run the challenge tests, use `codecrafters submit`. CodeCrafters builds the project with
Maven through [`.codecrafters/compile.sh`](.codecrafters/compile.sh).
