# Antithesis workloads

## `wgo`

Tests the `wgo` client (`pkg/wgo`) under Antithesis fault injection.

### What runs

- **`agent1`..`agent4`** (`wgo/agent`): fake WarpStream agents. Each is a
  stateless Kafka-protocol server (ApiVersions, Metadata, Produce) that accepts
  any partition, lists every advertised agent in Metadata, validates each record
  batch (CRC, offsets, counts, timestamps, codec), and stores the records in the
  driver's store before acknowledging them. Agents misbehave as the driver's
  control file (`/control/control.json`, a shared volume) says: latency, stalls,
  retriable and non-retriable partition errors, partitions left out of the
  response, dropped connections, stored-but-failed partitions, agents leaving
  Metadata, partitions with no leader or a leader missing from the broker list,
  partition growth, and topic-level errors. An agent stores a partition it
  answers with an error, omits, or drops only when its behaviour says so.
- **`driver`** (`wgo/driver`): a [hegel](https://hegel.dev) state machine that
  runs the real `wgo` client in-process. It produces self-describing records
  (a metadata header carries an ID and a checksum of topic, partition, key,
  value, headers and timestamp) through `Produce` and `ProduceSync`, with drawn
  sizes around `BatchMaxBytes`, nil/empty keys and values, explicit and client
  stamped timestamps, out-of-range partitions, missing topics, and canceled
  contexts. It changes agent behaviour and Metadata, and restarts the client with
  a newly drawn configuration (linger, batch budget, timeouts, hedging, health
  thresholds, refresh intervals, produce hooks), sometimes closing it while
  records are still being produced to it. It also serves the store the agents
  write to.

The driver runs the client in its own fault-excluded container rather than in
faulted client containers (the stateful-clients pattern): at-least-once makes
no promise for records buffered in a crashed client, so killing the client
process would test nothing. The client still sees every network fault, pause
and kill on the agents, plus thread pausing, CPU modulation and clock skips.

### Properties

In the driver:

- An acknowledged record was stored by an agent, with the timestamp the record
  reports.
- Agents only store records the workload produced, unchanged, in the topic and
  partition they were produced to, with the hook header when hooks ran.
- Every produce outcome is reported exactly once, for the record it was given;
  `ProduceSync` returns one result per record, in input order, and a repeated
  pointer gets one outcome.
- A record over `BatchMaxBytes` is rejected as too large; one within it isn't.
  A record rejected before dispatch, or produced with an already-canceled
  context, is never stored or acknowledged.
- The produce hooks fire once each per record, the unbuffered hook before the
  outcome is reported.
- No produce stays unresolved past linger plus `WriteTimeout` (plus slack), and
  `Close` doesn't block past twice that; `Close` resolves every record whose
  `Produce` returned before it started.
- A config that passes `Validate` builds a client.
- Once faults stop (the eventually): agents serve again, every produce resolves,
  every partition accepts produces, and the client closes.

In the agents: they receive well-formed record batches. In `pkg/wgo`: exploration
assertions on hedge races, cascades, probes, demotion, stand-in routing, merged
hedge legs, split partitions, closed buffers, and refresh backoff.

### Build, run, launch

From `wgo/`:

- `scripts/local.sh [SECONDS]` builds coverage images, runs the workload locally,
  and lists assertions that would fail in a run. Set `DRIVER_EVENTUALLY_AFTER=60`
  to run the eventually after 60 seconds of workload. Output goes to
  `antithesis/.local-runs/`.
- `scripts/launch.sh COMPUTE_HOURS [DESCRIPTION]` builds, validates, and launches
  with `--fault-tolerance high_availability --fault-exclusions '^wgo-driver$'`.

Container names carry a `wgo-` prefix so the local loop doesn't collide with
other Compose projects; hostnames are `driver` and `agent1`..`agent4`.

Findings are in [`FINDINGS.md`](FINDINGS.md).
