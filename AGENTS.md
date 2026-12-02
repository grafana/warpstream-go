# AGENTS.md

`github.com/grafana/warpstream-go` is a produce-only Kafka client for
[Warpstream](https://www.warpstream.com/)'s stateless-agent architecture.

The client lives under `pkg/wgo`. See [`README.md`](README.md) for the architecture.

Keep [`README.md`](README.md) up to date whenever the client's logic or behaviour
changes — its "How it works" section describes the routing/buffering/hedging/
demotion design and must stay accurate. If a change alters that behaviour, update
the README in the same change.

Design notes that aren't user-facing live under [`docs/internal/`](docs/internal/) —
read it when planning changes to the areas it covers, and keep it current:

- [`docs/internal/metrics.md`](docs/internal/metrics.md) — how metrics are split
  (transport vs producer-state vs warpstream-specific) and the franz-go/`kprom`
  drop-in-compatibility contract. Update it when that categorization or parity
  contract changes. Do not catalog individual custom metrics here; their
  Prometheus help strings are the source of truth.
- [`docs/internal/tracing.md`](docs/internal/tracing.md) — how the client drives
  franz-go's produce-record hooks on its own produce path to support tracing (e.g.
  `kotel`) as a drop-in. Update it when changing hook or tracing behaviour.

This file holds repo-wide conventions. More specific instructions live in nested
`AGENTS.md` files — read the one closest to the files you're editing:

- [`pkg/AGENTS.md`](pkg/AGENTS.md) — Go code: comment style, tests.
- [`.github/AGENTS.md`](.github/AGENTS.md) — GitHub Actions / CI, Renovate.

## Common commands

- `make test` — runs the unit tests with the race detector.
- `make fuzz` — runs every fuzz test for `FUZZTIME` each (default `1m`), e.g.
  `make fuzz FUZZTIME=10m`. CI runs it on every pull request. Go saves a
  failing input under the package's `testdata/fuzz/`; commit it with the fix
  so `make test` replays it.
- `make lint` — runs the linters.
- `make format` — formats the code to match what `make lint` checks. Run it
  before committing.
- `antithesis/wgo/scripts/local.sh` — runs the Antithesis workload locally. See
 [`antithesis/README.md`](antithesis/README.md); its Antithesis SDK assertions
 in `pkg/wgo` are exploration markers and do not change behaviour.
- `make simulation` — runs every simulation scenario. See
  [`pkg/internal/simulation/README.md`](pkg/internal/simulation/README.md) to
  list scenarios or run a subset.

## Commits

- Keep PR descriptions short and focused on the "why".
- Commit/push only when explicitly asked.
