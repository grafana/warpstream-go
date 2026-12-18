# wgo – A Warpstream-aware Kafka client

> [!WARNING]
> **Experimental.** This client is not battle tested yet. Use it at your own risk, and please don't run it in production unless you've extensively tested it first. Testing and feedback are very welcome!

A Kafka client tailored to [Warpstream](https://www.warpstream.com/)'s stateless-agent architecture.

## What it is

`WarpstreamClient` produces records to a Kafka-protocol-compatible cluster — specifically Warpstream — using a custom orchestration layer that sits on top of [franz-go](https://github.com/twmb/franz-go). It reuses franz-go for connection management, Metadata refresh, TLS/SASL, and wire encoding (`pkg/kmsg`), but bypasses franz-go's standard producer state machine. The public surface mirrors `kgo.Client`'s producer methods (`Produce`, `TryProduce`, `ProduceSync`, `Close`) plus a few non-producer ones (`Request`, `RequestSharded`, `Ping`, `ForceMetadataRefresh`, `RequestCachedMetadata`, `OptValue`, `OptValues`, `Context`). The franz-go client itself is not exposed.

## Why we built it

In vanilla Kafka every partition has exactly one leader broker. The Kafka protocol requires the client to send each partition's batch to its current leader; sending the same batch to a non-leader broker fails with `NotLeaderForPartition`. This makes retries on a different broker, or hedging, impossible.

Warpstream is different. Its agents are fully stateless — every agent can serve every partition at any time. The "leader" returned in a Metadata response is a Kafka-protocol concession, not a real routing constraint.

In some applications – like [Grafana Mimir](https://github.com/grafana/mimir) – the ingestion path tolerates duplicates: writes are at-least-once and have no in-partition sequencing requirement. So the cost franz-go pays to honor the Kafka protocol — pinning every partition to one specific broker — buys these applications nothing on Warpstream. In this custom client, we trade that guarantee away and get something more valuable in return: the ability to **race a slow primary against a different agent and accept whichever responds first**, plus the ability to **route away from a sick agent entirely** while it's degraded.

That's the thing this client does that franz-go can't.

## Non-negotiable principles

This client has been designed around the following non-negotiable assumptions:

1. **Warpstream-specific.** Hedging the same batch across agents only works because any agent can serve any partition. Pointed at vanilla Kafka, the secondary leg would fail with `NotLeaderForPartition`.
2. **At-least-once delivery only.** Duplicates are tolerable. Any code that assumes exactly-once or in-partition record ordering must stay on franz-go.
3. **No transactional or idempotent producer support.** `DisableIdempotentWrite()` semantics are baked in — no `producerId`/`producerEpoch`/`baseSequence` handshake.
4. **Produce never blocks on Metadata.** The agent pool is refreshed on a timer and also on demand. A routing miss fails that Produce immediately and asks for a refresh; a later Produce can use the updated pool. A refresh that excluded a leader asks for another fetch on its own, with no Produce in flight. Those follow-ups start at `OnDemandMetadataRefreshInterval` (default 1s) and double up to `MetadataRefreshInterval` (default 10s) while the exclusion continues. The chain stops when a refresh excludes nobody: that fetch does not ask for another, the periodic refresh runs, and the gap returns to the floor. Neither the Produce nor the follow-up waits on the fetch. On-demand refreshes are coalesced.
5. **No custom partitioner.** wgo has no default partitioning logic and does not accept a custom `kgo.Partitioner`. The caller must set `record.Partition` on every record before calling Produce. An unset `Partition` field silently routes to partition 0.

## How it works

The client is a small pipeline of independent components, each with a narrow concern. From caller to wire:

```
Produce(record) ──► routing ──► cluster buffer ──► per-agent buffer ──► Hedger ──► DirectProducer ──► kgo broker.Request
                    (Demoter:                      (linger, batch)              (race, retry)        (wire)
                     skip/probe
                     sick agents)
```

The `Demoter` is not a separate pipeline stage: it wraps the routing strategy, so "route away from a sick agent" happens inside the routing step that every Produce call and every hedge retry consults.

### Routing: pick a primary per partition

`MetadataRefreshInterval` controls the background agent-pool refresh and sets both franz-go metadata ages. It accepts 10ms through 1h, inclusive, and defaults to 10s. Setting both ages keeps franz-go's normal automatic refreshes at least that far apart. The client's on-demand pool refreshes request fresh metadata separately and follow `OnDemandMetadataRefreshInterval` and its backoff.

For every record the client asks a `PartitionAssignmentStrategy` for an ordered candidate list. The first entry is the primary, the rest are fallbacks. Two properties matter:

- **Deterministic.** Given the same Metadata view, every client instance picks the same primary and the same secondary for a given partition. Hedge load is predictable and analysable instead of randomly smeared across agents.
- **State-aware.** A wrapper around the base strategy (the **Demoter**, see below) can mark an agent as demoted so it's elided from the candidate list or surfaced as a probe.

A partition's leader can briefly go missing from that map during a Metadata refresh, even though nothing is actually wrong. When the topic is known and the partition is within the range Metadata has actually reported for that topic, the client picks a live agent for that partition instead of treating it as unroutable — any agent can serve any partition that exists. That call succeeds without waiting. The refresh that excluded the leader asks for another fetch on its own, even when no Produce is in flight. Further exclusions double the wait from `OnDemandMetadataRefreshInterval` up to `MetadataRefreshInterval`. Repeated routing misses climb the same way. While on-demand refreshes keep being requested, the periodic refresh does not run, so the gap stays at the ceiling until they stop. A refresh that excludes nobody stops the follow-ups, and the next periodic refresh puts the wait back. A topic is known when another partition still has a leader, and also when this refresh listed the topic's partitions and kept none of the leaders it named. A partition Metadata reported with no leader (`Leader` below 0) is left unroutable, including when a sibling partition still has one, so that produce fails and still gets an on-demand refresh. A topic that has never appeared in Metadata, or that came back with an error, is left alone for the same reason. A partition index Metadata has never reported at any partition count for that topic — negative, or genuinely nonexistent — is left unroutable too, rather than guessed: no agent anywhere owns a partition that doesn't exist, so guessing there would only cost a wire round trip certain to fail, and that rejection still asks for an on-demand refresh like the cases above. A later refresh that grows the topic's partition count (for example via WarpStream's partition auto-scaler) makes that index routable the same way a newly-created topic becomes known.

`Produce` rejects only the record whose partition has no candidate. `ProduceSync` does the same within one call: a partition with a candidate is buffered and the call waits for it, and a partition with no candidate is rejected on its own and is not sent. That rejection does not fail the other records.

Candidates are keyed by NodeID and assume each NodeID is its own agent. If Metadata reports several NodeIDs on the same Host and Port (for example one load-balanced hostname), hedges to different NodeIDs may reach the same agent. Routing is unchanged; the client reports it with `warpstream_agentpool_agents{agent_address="unique|shared"}` and a warning when the shared-address picture changes. Addresses are compared exactly as Metadata reports them, with no DNS lookup.

### Buffering: linger by destination agent, not by partition

Records are buffered through a `ClusterRecordBuffer`, which bins them by the destination agent picked at routing time, then through a per-agent `AgentRecordBuffer`, which applies a configurable linger window before flushing. Each flush ships one Produce request to one agent carrying batches for as many partitions as the buffer accumulated.

Linger starts at the first pending record and is not reset when more records join. After a flush, the next batch gets its own linger window. Size pressure and Close can flush earlier; scheduling can delay the flush.

Linger by agent (not by partition) is what lets a single wire request fan out across many partitions, and what makes the hedge cascade efficient: a hedge wave sends one request per fallback-agent too, not one per partition.

`BatchMaxBytes` is an uncompressed admission and batching budget. `Produce` and `ProduceSync` reject an individual record whose standalone batch estimate exceeds it. Primary buffering can split unencoded multi-record partition items; for fitting items, it flushes before their summed estimates would exceed the budget. Equality is accepted.

The budget is not a hard cap on final merged batches or complete Produce requests. Combining same-partition batches changes offset and timestamp encodings, so final size can exceed the admission estimate. That overshoot is allowed by the batching policy, with no guaranteed maximum delta. Server limits still apply independently.

One `ProduceSync` call that puts more than `BatchMaxBytes` on a single partition is split across flushes and completed once. The call fails if any of those flushes fails that partition. Another partition in the same flush does not decide it.

Each logical hedge group stays in one physical request. Several complete groups may share a request. If a group does not fit alongside pending contents, the buffer flushes those contents before admitting any entry from that group. A group that exceeds the budget on its own is sent whole in an immediate, separate flush.

### Hedger: race the primary against a fallback

When a per-agent buffer flushes, the resulting batch goes to the `Hedger`, which decides whether to race the primary against a secondary agent. Per call it produces one of three outcomes:

- **Primary wins outright.** The primary leg returns first with a clean result; we surface it and the secondary never fires.
- **Primary fails, cascade retries.** A leg counts as failed if *any* partition it sent errors (per-leg outcome is all-or-nothing — successful partitions are not credited when a sibling from the same call fails). Hedge legs from concurrent calls to the same agent can share one flush, but one leg's partitions never straddle two flushes, so the first response that reaches the leg is the response for all of its partitions. Each leg reads only the partitions it sent, so another call's outcome never resolves or fails it. The Hedger walks down the candidate list and re-attempts the unresolved partitions, up to `MaxHedgeAgents` total per partition. A broker-call failure local to one agent (unknown broker, a refused dial, or any other wire error) continues to the next candidate. On a fallback leg, a TLS failure, a closed client, a non-retriable Kafka error, or an error from outside the broker call stops the cascade; a primary failure always starts the fallback. Retryability is judged on the response's request-level error or, when there is none, on the first non-zero error among the leg's own partitions in response order, so an earlier retryable code can mask a later non-retriable one in the same response. Different partitions can land on different agents in the same wave when their candidate orderings diverge.
- **Hedge timer fires first.** The primary is taking longer than expected. The Hedger fires a fallback alongside the in-flight primary; whichever returns first with a usable result wins, and the loser is abandoned: its wire request stays under its per-attempt deadline instead of being canceled, because franz-go sends every produce to an agent on one connection and kills it on cancel, failing every other attempt awaiting a response on it. While an agent holds an abandoned attempt, new attempts continue pipelining on the live connection rather than stalling at a client-side gate, the Hedger races a primary to that agent against a fallback at once and prefers other agents as fallbacks, and hedge-buffer flushes cancel once all of their callers have canceled. Healthy abandoned attempts drain naturally without tearing down the TCP connection; only if an abandoned attempt is still in flight after its bounded drain grace (`min(3s, ProduceRequestTimeout)`) is the connection reset (pausing new admissions until the reset epoch unwinds. The reset also retires the agent's existing connections for produce requests: the client wraps every connection it dials (with TLS enabled it performs the TLS dial itself, as franz-go would) and learns each one's agent from franz-go's connect hook. A produce request later written to a retired connection fails before sending a byte, so franz-go kills that connection and retries the request once on a new one; other requests, such as SASL re-authentication, are unaffected. With SASL, franz-go can hold a request for re-authentication before writing it while a response is unread, and fails it if the connection then dies, so admissions stay paused, including for a gate recreated meanwhile, until each retired SASL produce connection has read every response or closed. That wait has no time cap but is bounded: nothing more is written to a retired connection and franz-go kills it once a response read passes its deadline; waiting callers are bounded by their own contexts and the Hedger prefers other agents meanwhile. No new attempt lands on the dying connection, and a reset that canceled only unwritten requests costs a reconnect, not a failure) so a genuinely stuck head cannot wedge callers or live siblings, and any live sibling still awaiting a response receives a retriable `context.DeadlineExceeded` so the Hedger retries it on another agent.

`MaxHedgeAgents` counts the primary, so the default budget is one primary plus two fallbacks. The Prometheus [metric help strings](pkg/wgo/metrics.go) describe attempt counts, failure reasons, and candidate availability.

Before accepting a primary response, the Hedger checks that it includes every requested topic-partition. An incomplete response triggers the existing retry path and logs a warning with the agent ID and first missing topic-partition, even if a retry succeeds. Partitions still unacknowledged after retries are exhausted are reported as failed.

The hedge decision is **data-driven**, not unconditional. The Hedger consults rolling per-agent latency and error stats (the same window the `Demoter` uses, so both components agree on "is agent X bad?"). When the primary looks unhealthy the hedge delay is the cluster's baseline latency, so the fallback fires quickly. When the primary looks healthy the delay is multiplied so we don't stampede the cluster during normal operation — but we still hedge, because tail-latency amplification (every application request fans out to all partitions; one slow primary stalls the whole request) is the dominant cost we're trying to avoid. Either way the computed delay is floored at the configured `MinHedgeDelay` (probes are the exception — they fire the fallback immediately with no delay).

Two cluster-wide guards suppress proactive latency hedging. Retries after a failed primary and immediate hedges for demoted-agent probes remain possible.
- **Slow-fraction guard.** Too many agents are slower than baseline → hedging would amplify the problem; back off. An agent is slow when its latency exceeds `SlowMultiplier` times the baseline, the mean of the per-agent latencies. At a `SlowMultiplier` near 1, agents just above the mean count as slow, so normal latency differences between agents can push the slow fraction over `MaxSlowFraction` and suppress proactive hedging. To run with a `SlowMultiplier` near 1 on purpose, raise `MaxSlowFraction` with it; a `MaxSlowFraction` of 1 turns the guard off. The default `SlowMultiplier` is 2.
- **Faulty-fraction guard.** Too many agents are erroring → ditto.

These guards make the client fail safely under correlated outages instead of multiplying produce traffic just when the cluster can least afford it.

### Demoter: route away from sick agents

The `Demoter` wraps the routing strategy and adds a "skip demoted agents, occasionally probe them" policy. An agent crosses into the demoted set when its rolling error rate exceeds a configured absolute threshold (`FaultyThreshold`), gated by a volume-adaptive minimum request count so a fluke or two on a barely-used agent can't trip it. While demoted:

- Most routing decisions skip the demoted agent to the next healthy candidate — no traffic, no further damage.
- A small fraction of decisions (governed by a per-agent `ProbeInterval`) are routed back as **probes**: explicit hedge-eligible requests where we already expect the primary to fail, so the `Hedger` fires the fallback immediately with no delay.

Demotion is driven only by error rate, not by latency — the `Hedger` already covers "slow but working" agents, so the Demoter only has to handle "really broken" ones. Two properties make error rate the safer demotion signal:

- **It doesn't cascade.** Routing around a faulty agent moves its traffic to healthy agents without making *them* faulty. Routing around a *slow* agent adds that load to the others, which can push the next-slowest over the line and demote it too, and so on. Latency is coupled across agents through load; error rate is not.
- **Its threshold is absolute.** Faulty means "windowed error rate over a fixed `FaultyThreshold`", so the bar to recover never moves. A latency threshold would have to be relative to the cluster baseline, which itself drifts as load redistributes — a moving target for a recovering agent.

Recovery is *not* instantaneous, and this is symmetric between error- and latency-based signals: both read the same rolling stats window (~60s), so a demoted agent is judged on that window, not on its latest request. For the error path, recovery happens when the windowed error rate is at or below the threshold, or when the agent no longer has qualifying stats (see below). It does not require every old error to expire: good probe traffic can bring the rate down while older errors are still in the window. What the error path adds is hysteresis that keeps recovery from stalling on low probe volume: once an agent is demoted, its per-agent sample gate relaxes to a single request, so even sparse probes are enough to re-evaluate it. If probes are so sparse the agent drops below the minimum filled-bucket count, the Demoter fails open and restores it rather than leaving it stuck demoted: it is routed as healthy, no longer counted as demoted, and held to the strict sample gate again.

The `Hedger` handles the "slow but working" case; the Demoter handles the "really broken" case. Together they cover the spectrum without either component having to decide both.

### Stats: a single rolling-window view shared by both controllers

Every produce attempt (primary or hedge wave) feeds latency and error data into a rolling per-agent stats tracker. Both the `Hedger` and the `Demoter` read from the same tracker through the same `HealthCheckConfig`, so they always agree on which agents are slow and which are faulty. The tracker is bucketed over a rolling 60s window (6 buckets, 10s each) so a transient blip doesn't trigger immediate intervention and a recovery is reflected quickly.

After a backward wall-clock jump, buckets more than one 10s bucket ahead of the current bucket are ignored. Allowing the next bucket avoids discarding concurrent writes that cross a bucket boundary after a stats read captures the time. Ignored buckets remain stored until new traffic overwrites their slots.

### Wire layer: franz-go, used as a transport

The bottom layer is a thin `KafkaDirectProducer` that hands a built `ProduceRequest` to `kgo.Client.Broker().Request()`. We do not use `kgo.Client.Produce()` because that's where franz-go's leader-pinning lives. By dropping into the raw `Broker.Request` path we keep all of franz-go's connection pooling, TLS/SASL, and wire encoding while taking complete control of which broker each request actually goes to.

### Hooks

The client accepts [franz-go hooks](https://pkg.go.dev/github.com/twmb/franz-go/pkg/kgo#Hook)
via `WithHooks`, so you can attach your own metrics, tracing, or connection
instrumentation. Some produce hooks are intentionally not invoked — see
[Known differences from franz-go](#known-differences-from-franz-go).

### Tracing

The client is a drop-in for a franz-go producer traced with
[`kotel`](https://pkg.go.dev/github.com/twmb/franz-go/plugin/kotel): pass your kotel hooks
(or any hook implementing the produce-record hooks) via `WithHooks`. On each produce your
tracer starts a producer span and injects the trace-context header into the record, so the
record carries the trace to downstream consumers; the span ends when the produce is
acknowledged or fails. See [`docs/internal/tracing.md`](docs/internal/tracing.md) for the design.

## Known differences from franz-go

`wgo` aims to be a drop-in for a franz-go producer on the produce path, but currently a few
known behaviours differ:

| Area | Difference |
| --- | --- |
| Raw produce requests | `Request` and `RequestSharded` reject produce requests with an error; use `Produce` or `ProduceSync`. |
| `TryProduce` | Same as `Produce`: the client has no buffered-records or buffered-bytes cap, so it never fails with `kgo.ErrMaxBuffered`. |
| Produce hooks | `HookProduceBatchWritten` and `HookProduceRecordPartitioned` are never invoked. |
| `Record.Offset` | Not populated: the record's `Offset` is left unchanged (it stays `0` on a fresh record, and a reused record keeps its previous value). franz-go stamps the assigned offset on a successful produce. |
| `Record.Attrs` compression type | Set on successful completions only; a failed record keeps its existing `Attrs`. `Attrs.CompressionType()` is the codec the record's partition batch was encoded with, which can differ from the batch actually written: (1) when one `ProduceSync` call exceeds `BatchMaxBytes` for a partition, it is split into several batches and one chunk's codec is applied to every record of the group; (2) a hedge attempt can merge concurrent same-partition batches and re-encode them, changing the wire codec. The timestamp type is `CreateTime`, matching the outgoing batch; broker-side conversion to `LogAppendTime` is not reflected. |

## FAQ

### Is this a replacement for franz-go?

No. [franz-go](https://github.com/twmb/franz-go) is an excellent, full-featured Kafka client, and we recommend it for the vast majority of use cases. This client is not a general-purpose client and it is not trying to compete with franz-go — in fact it is built *on top of* franz-go, which it relies on for connection management, Metadata, TLS/SASL, and wire encoding.

### When should I use this client instead?

Only when **all** of the following hold:

- You're producing to a [Warpstream](https://www.warpstream.com/) cluster (or another backend with fully stateless, any-agent-serves-any-partition brokers).
- You want better tail-latency and resilience on Produce requests via hedging and routing around sick agents.
- Your workload tolerates at-least-once delivery and does not need ordering, idempotent, or transactional producers.

If any of these don't apply, use franz-go. See [Non-negotiable principles](#non-negotiable-principles) for the full list of assumptions.
