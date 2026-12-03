# Findings

## 1. `MetadataRefreshInterval` below 5s fails `NewWarpstreamClient` (fixed)

Found by the local loop, when a client restart drew a short refresh interval.

`Config.Validate` accepts any positive `MetadataRefreshInterval`, and
`newKgoClient` passes it to franz-go as `kgo.MetadataMaxAge`. franz-go's
`MetadataMinAge` defaults to 5s and franz-go rejects a max age below the min
age, so every interval under 5s failed with `creating kgo client: metadata max
age 2s is erroneously less than metadata min age 5s`.

Fix: `newKgoClient` lowers franz-go's min age to the refresh interval when it is
shorter than 5s (and keeps both at or above franz-go's 10ms floor). Test:
`TestNewWarpstreamClient_ShortMetadataRefreshInterval`.

## 2. A demoted agent that fails open stays counted as demoted, on the relaxed gate (fixed)

Found while designing the "demoted agents are restored once faults stop" check,
by reading `Demoter.isDemoted`; reproduced in a unit test.

When a demoted agent's traffic thins out below the two-filled-bucket gate,
`AgentStats` returns no data and `isDemoted` fails open (routes it as healthy),
as the README describes, but it left the agent's `lastDemotedProbe` entry in
place. So `warpstream_demoter_demoted_agents` kept counting an agent that routing
treated as healthy, and the agent stayed on the relaxed one-request demotion
gate: as soon as two requests landed in the window, a single error demoted it
again, skipping the volume-adaptive minimum that protects healthy agents.

Fix: a demoted agent without qualifying stats goes through the restore
transition (entry cleared, `restored` counted). Test:
`TestDemoter_FailOpenClearsDemotion`. README updated.

## 3. A decided hedge race kills the agent's connection and fails unrelated requests (fixed)

Found by Antithesis in run `126969676e31fea29d54caaab9e5c47a-67-43`: "with one
agent broken, every partition still accepts produces" failed after faults
stopped and every agent had recovered. In each counterexample the failed
partition's single fallback attempt (`MaxHedgeAgents=2`) failed with a
transport error on a healthy agent, in the same moment as a canceled attempt.

franz-go closes a broker connection when a request's context is canceled while
it awaits its response, and every other request in flight on that connection
fails ("the broker connection has died"). The Hedger runs the primary attempt
under a context it cancels as soon as the race is decided, for example when a
fallback wins. That killed the primary agent's produce connection and failed
other flushes' attempts to the same agent, including other calls' hedge legs:
they spent their hedge budget, failing records when it had no slack, and
counted as errors toward demoting an agent that was only slow. A probe to a
demoted agent races an immediate fallback, so its canceled attempt also went
unrecorded and the agent's recovery went unseen.

Fix: `KafkaDirectProducer` keeps the caller's deadline but ignores its
cancellation, so a sent request runs to its deadline and is still recorded.
Test: `TestKafkaDirectProducer_CancelSparesOtherAttempts` (fails before the fix
with "the broker connection has died"). README updated. `make simulation`
results are unchanged; its latency is injected after kfake answers, so it never
cancels a request still awaiting its response.

## 4. Design question: demoted agents are never last-resort fallbacks (kept, documented)

Found by Antithesis in run `f4fb273bb840b9af25fb5fd7d55b3fca-67-43`: property
"with one agent broken, every partition still accepts produces" failed in about
120 of 2,200 eventuallys.

The Demoter drops demoted agents from the candidate list entirely, fallbacks
included (`TestDemoter_Candidates`: "demoted agents in non-primary positions are
filtered out"). Right after an incident, agents that were faulty stay demoted
until their errors age out of the 60s window, even when they have recovered. If
the one remaining non-demoted candidate then fails, the cascade has no alternate
(`produceStopNoAlternate`) and the record fails within one linger, although
`MaxHedgeAgents` allows more attempts and the demoted agents would have
succeeded. Every counterexample had `MaxFaultyFraction` >= 0.8, which is what
lets most of the pool be demoted at once (the workload draws it from 0.1 to 1).

This matches the documented design, so the workload now waits for demotions to
clear before breaking an agent, and checks that recovery separately ("demoted
agents are restored once faults stop"). Whether a cascade should fall back to
demoted agents once healthy candidates run out, rather than fail, is a design
decision for the maintainers; they kept the design, and the README now states it.

## 5. Config question: `SlowMultiplier` 1.0 keeps hedging suppressed in a healthy cluster (documented)

Found by Antithesis in run `edec1f9a2155b597892acecc52c3a63e-67-43`: "with one
agent stalled, every partition still accepts produces through a hedge" failed
115 times, all for one client config: `SlowMultiplier=1.0`,
`MaxSlowFraction=0.44`. Each failure shows
`warpstream_hedge_attempts_suppressed_total{reason="slow_fraction_exceeded"}`
rising and the stalled primary running out the `WriteTimeout`.

`ClusterStats` takes the baseline as the mean of per-agent average latencies and
counts an agent as slow above `baseline * SlowMultiplier`. `Validate` accepts
`SlowMultiplier >= 1`; at exactly 1, any agent above the mean is "slow", so in a
healthy cluster the slow fraction sits around 0.25 to 0.5 and any
`MaxSlowFraction` below that keeps proactive hedging off permanently. Options
for the maintainers: require `SlowMultiplier > 1` (or a larger floor), document
the interaction, or compare against a median. The maintainers chose to document
it (README and the `SlowMultiplier` docs). The workload checks the stalled-agent
guarantee only for `SlowMultiplier >= 1.5`.

## Runs

| Run | Compute hours | Workload change | Result |
| --- | --- | --- | --- |
| `e8569c4d55d859d5ec34a306a92ab9e8-67-43` | 12 | first run | no client property failed; `Logging output was limited` failed (franz-go dial warnings while agents were down; now filtered) |
| `f2f4b1b1226f77b5143407324f295145-67-43` | 24 | agents store failed/omitted/dropped partitions only on `StoreOnError`; hedge-budget, `Produce` return-time and rejected-timestamp checks | nothing failed |
| `f4fb273bb840b9af25fb5fd7d55b3fca-67-43` | 48 (cancelled at 38) | record reuse after completion; one broken agent after faults stop; buffer counts after `Close`; sparse Metadata and hidden topics | finding 4 (a check stricter than the design); everything else passed |
| `9289994f1a8fe0d887bb2a5fdc0de2d3-67-43` | 48 (cancelled) | demoter fix; flush-coverage assertion; wait for demotions before breaking an agent | the broken-agent check still failed: a client restart could swap the client partway through the eventually, and the demoted gauge reads 0 while demotion is suppressed (workload bugs, fixed) |
| `126969676e31fea29d54caaab9e5c47a-67-43` | 48 (cancelled) | eventually holds one client; restored means not demoted and not suppressed; throttling agents; goroutine-leak check | finding 3 (4 counterexamples); 1 more from judging recovery before fault-period errors aged out of the stats window (workload, fixed) |
| `fa183173cb3d037a06530ef865000bd6-67-43` | 48 | cancellation fix; recovery judged after a full stats window | nothing failed; the broken-agent check passed in about 1,800 eventuallys; no driver crashes or panics |
| `edec1f9a2155b597892acecc52c3a63e-67-43` | 72 | stalled agent hedged around once faults stop | finding 5 (272 counterexamples, all `SlowMultiplier=1.0`); everything else passed; no driver crashes |
| `3f59faffac795e13b5f6fce464c88c66-67-43` | 24 | stalled-agent check scoped to `SlowMultiplier >= 1.5` | nothing failed; no driver crashes |

## Notes

- The per-agent stats window (`AverageAgentStatsTracker`) buckets by wall-clock
  time and only ages out buckets older than the window. After a backward clock
  jump, older buckets look like they are in the future and keep counting until
  a new request reuses their ring slot, so stale error rates can linger for up
  to one window (60s) of traffic. Robustness only; no guarantee depends on it.
