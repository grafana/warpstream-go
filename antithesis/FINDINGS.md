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

## Notes

- The per-agent stats window (`AverageAgentStatsTracker`) buckets by wall-clock
  time and only ages out buckets older than the window. After a backward clock
  jump, older buckets look like they are in the future and keep counting until
  a new request reuses their ring slot, so stale error rates can linger for up
  to one window (60s) of traffic. Robustness only; no guarantee depends on it.
