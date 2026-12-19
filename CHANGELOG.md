# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project uses
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Candle completeness marks carry a `GapKind` (`volume_incomplete`, `provisional`,
  `unknown`) through the fold chain, hot/cold tiers and HTTP responses (`gapCause`),
  with folded-parent sanity checks and conflict-safe revision merging.
- Single-owner write paths: the hot tier uses a bounded write-behind queue, and
  refused cold writes are marked `cold_pending` for repair while ambiguous DAYs are
  quarantined instead of fencing the tier.
- Operator recovery API: `GET /api/recovery/projection` for sparse provenance marks
  and pending repairs, and `POST /api/recovery/reproof` for queued or inline re-proof.
- `GET /api/batch/timeseries` for one timeframe across many symbols, with strict
  per-request validation (`invalid_timeframe`, `batch_too_large`).
- Configurable boot warm-seed budget (`candle_engine.warm_seed_budget_seconds`,
  30–240 s, default 120) and its strict `GOWHALE_CANDLE_ENGINE_WARM_SEED_BUDGET_SECONDS`
  override.
- Partition-scoped kline reconnect/redial with per-partition stream budgets, a
  reconnect stability floor, edge circuit breaking, bounded redial, and `/health`
  rows for partitions, silent partitions, reconnect exhaustion and timeframe freshness.
- `AddSymbols` merges newly discovered kline symbols into live same-class partitions
  with a make-before-break handoff (ADR 0044), keeping the partition count bounded;
  `/health.membership_census.muted_attached` and `kline_membership_muted_attached`
  report muted symbols that still have an attached producer.
- Cold completeness and recovery telemetry: `cold_seed_inflight_skipped_total` counts
  buckets deferred because the symbol's seed is in flight, and
  `cold_day_attempts_total` counts DAY resolution outcomes by phase and result.
- Additive observability: gap targeted-validation reason/bucket counters and logs,
  kline handler/pong/restart/redial metrics, membership census gauges and
  `/health.membership_census`, cold health/fence/quarantine counters and
  `/health.cold_health`, derivatives series-unavailable metrics with severity
  classification, realtime queue depth/age gauges, and per-symbol trade buffer and
  worker metrics with classified drop counter labels.

### Changed

- WebSocket edge mounts with `GOWHALE_REALTIME_WS_TICKET_SECRET`; the mint token is
  optional for gateways that mint tickets server-side, and ticket `seq` restart
  semantics are documented for consumers.
- Cold flush ambiguity is resolved by WAL read-back proof: a sequenced and applied
  batch is confirmed without replay, while an unprovable DAY is quarantined.
- Ingestion dispatch drains the fullest symbol first and bounds buffer
  preallocation. The default trade buffer capacity is 12000 and is shared by config
  and adapters with a bounded per-symbol pre-allocation (ADR 0043).
- Kline symbols wait for the venue-session (TradFi) exemption at subscribe time:
  partition-liveness staleness and post-reconnect resubscribe verification skip
  venue-session symbols while keeping them assigned and redialed; deferred dynamic
  subscribes stay in partition 0's membership.
- Cold completeness treats the tail settle window as a deferral: the newest closed
  bucket is not measured until 3 minutes after its close, gap buckets are ordered
  active-first and newest-first, and `ScanGapBuckets` filters inactive-symbol tails
  before expansion.
- Boot seeds mark the fleet in flight so cold completeness skips those symbols and
  starts after a short initial delay; targeted settles add deterministic spread and
  readback re-reads, and closed-bucket repairs share one closed-read dedupe phase.
- Go toolchain, Docker image and CI workflows updated to 1.26.12, fixing stdlib
  vulnerabilities reported by govulncheck (including GO-2026-7037).
- Recovery scheduling prioritizes bounded targeted repairs, applies retry fairness
  and per-timeframe cold-write budgets, and Coinalyze seeding runs coarsest-first
  with finest-first tails.

### Fixed

- Targeted repair validation tolerates float64 representation noise with a strict
  relative 1e-9 tolerance and reports empty stored reads as `stored_missing` without
  changing retry policy.
- Cold completeness and gap scans align weekly buckets to the Monday 00:00 UTC grid
  used by the candle engine (`BucketTimestamp`), eliminating phantom 1w repairs for
  every symbol when the scan runs on a Thursday; legacy bucket keys are unchanged.
- WebSocket pong timeouts no longer close a connection while data frames are still
  arriving, and the read deadline renews on any inbound frame; a silent peer still
  times out.
- The kline silence watchdog lists every silent partition and only redials one when
  a member has a recent trade, holding quiet one-symbol partitions without marking
  buckets while keeping transport faults and active-symbol recovery unchanged.
- A late `x=true` venue frame clears only `GapUnknown` on the closed bucket and
  refolds its ancestors; provisional and volume-incomplete marks still require
  settled REST proof.
- Canonical derivatives baseline absence is classified as expected unavailable
  instead of a series error, while genuine store errors remain errors.
- Flush-error WAL verification uses its own bounded context after the turn context
  expires, avoiding false uncertain quarantines of sequenced commits.
- QuestDB DAY fence retries back off with a jittered cooldown (10 s to 120 s) and
  reset after an applied DAY; the flush loop resumes on the cooldown timer without
  replaying an acknowledged DAY.
- Cold completeness gauges reflect only repairable buckets: venue-confirmed-empty
  spans and in-flight seeds are excluded, and gauges reset to zero when the exact
  scan finds nothing instead of holding stale values.
- Single-bucket continuity gaps repair only the closing timeframe, and targeted
  repairs that hit a just-closed bucket settle with deterministic spread instead of
  re-enqueueing a bulk batch across every timeframe.
- Venue-session (TradFi) symbols no longer mark a quiet partition dead or get
  revalidated onto partition 0 by resubscribe verification.
- `questdb pipeline: DAY fenced` logs per-phase elapsed time and the last observed
  WAL writer/sequencer position without issuing I/O after the deadline.

### Planned

- Certification of the first additional venue (Bybit first, then OKX).

## [0.1.0] - 2026-11-10

The first public tree. The code was extracted from a private monorepo and is
prepared for publication as the standalone module `github.com/marxms/go-whale`;
this is the release candidate that the first authorized push publishes.

### Added

- Standalone Go module with one entrypoint, `cmd/gowhale`.
- Binance USD-M futures as the reference scope; Binance spot and BingX spot/swap
  through the native REST adapter.
- Owned WebSocket transport with bounded buffers, deadlines, renewal and
  idempotent close.
- Canonical `trade.Trade`, `trade.Side`, `candle.Candle` and derivatives values.
- Trade aggregation into configurable timeframes, deterministic open/close
  election by trade id, and taker buy/sell attribution.
- Gap detection, historical seeding and closed-bucket repair.
- Recovery over explicit windows, seed normalization at the write gate and boot gap
  marking across every configured timeframe, each covered by a regression test.
- Venue contract harness exercising the four scopes and every declared driver
  absence.
- Funding, open interest, open-interest history and long/short ratio where the
  venue declares them.
- Redis hot tier and optional QuestDB cold tier behind ports.
- HTTP read API, opt-in ticket-authenticated WebSocket feed, Prometheus metrics,
  `/health`, `/ready` and `/openapi.json`.
- Strict configuration loader with `GOWHALE_*` environment overrides.
- `gowhale serve`, `gowhale doctor` and `gowhale version`.
- Example Dockerfile, Compose stack, configuration and environment files.
- QuestDB DDL fixture inside the repository, exercised by the schema test.
- Architecture, adapter, operations, schema and decision documentation.
- Brand assets, README, roadmap and branding policy.
- Contribution, code-of-conduct, security, issue and pull-request templates.
- CI, integration, schema and security workflows, validated locally with
  `actionlint`.

### Changed

- The module path is `github.com/marxms/go-whale`; the binary, environment prefix
  and wire names keep the GoWhale spelling.
- Public comments, CLI output and documentation are in English.
- `doctor` defaults to the public example (`compose.example.yaml`, service
  `redis`, `config.yaml`) instead of a deployment-specific path.
- The example Compose declares the ZSET listpack step so `doctor` can compare it
  with the indicator cap.
- The testnet is no longer a configuration default: production hosts are the only
  default, and a legacy testnet host is reported loudly when configured.
- Documentation that described CCXT as a supported adapter was removed; the
  historical ADR remains marked as history.
- Task and phase narrative was removed from the tree, and the 37 remaining
  `deadcode` survivors are triaged in `docs/dead-code.md`.

### Removed

- CCXT and the `go-ethereum` (GPL-3.0) dependency; every venue read is native.
- `third_party/` and the local module replacement.
- Private configuration, `.env` and build output from the published tree.
- Monorepo-only CI conformance tests; `actionlint` and the public workflows replace
  them.

### Known limitations

- The API and configuration are pre-1.0 and may change between minor versions.
- Only `binance:future` has a transportable kline feed; the other scopes declare
  the absence and aggregate from trades.
- Interior gaps behind the head are not located; recovery windows derive from the
  head and need a coverage index for the middle of a series.
- The boot migration remains until `SoleCopyKeysAtRisk == 0` is proven against
  production data.
- The GitHub workflows have not yet executed on the public remote.
- Ten benchmarks remain inconclusive under the measurement protocol; none is
  reported as a pass.
