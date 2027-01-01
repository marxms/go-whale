# Smoke analysis: GoWhale repository overview

## 1. Repository purpose

GoWhale (`github.com/marxms/go-whale`) is a real-time, correctness-first crypto
market data service written in Go. It ingests public exchange WebSocket streams,
aggregates trades into canonical OHLCV candles with measured taker buy/sell flow,
serves them over HTTP (and an opt-in WebSocket feed), and persists them to a Redis
hot tier with an optional QuestDB cold tier. It is market data infrastructure only:
it does not place orders, hold funds or provide trading signals.

The project is pre-1.0. The reference scope is `binance:future`; `binance:spot`,
`bingx:swap` and `bingx:spot` are supported only where the capability matrix in
`internal/market/capability.go` declares a capability. Other venues (Bybit, OKX,
Coinbase, Kraken, Bitget, Gate.io, Hyperliquid, Backpack, Deribit) are planned, not
supported.

## 2. Main packages and directories

```text
cmd/gowhale/              entry point: serve, doctor, version
internal/market/          exchange, market type, timeframe, capability matrix
internal/trade/           canonical trade, side and last-trade values
internal/candle/          candle values, aggregation and storage ports
internal/candle/engine/   ring buffer, hot/cold tiers, QuestDB adapters
internal/derivatives/     derivatives values, collectors and baselines
internal/ingestion/       transports and trade admission
internal/recovery/        gap detection, seeding and repair
internal/health/          liveness, readiness and budget signals
internal/adapters/inbound/{httpapi,realtime,scheduler}/
internal/adapters/outbound/{binance,binancews,binancerest,bingx,venue,redis,questdb,prometheus,coinalyze}/
internal/platform/{config,doctor,logging,netdiag,ops,version}/
internal/pruning/         retention-aware pruning and the sole-copy guard
internal/retention/       retention policy builders
internal/distribution/    realtime fan-out
scripts/                  boundary, health and QuestDB helpers
docs/                     architecture, adapters, operations, schemas, decisions
```

The architecture is hexagonal: domain packages (`market`, `trade`, `candle`,
`derivatives`) do not import configuration, adapters, Redis, QuestDB or Prometheus.
Adapters convert venue payloads into canonical values at the boundary; the single
exception (the Binance SDK gap filler in `internal/recovery`) stays behind the
recovery port and does not leak a vendor type into the domain.

## 3. Entry points and runtime flow

The binary is `cmd/gowhale`. `gowhale serve` is the default mode and starts the
service; `gowhale doctor` diagnoses boot preconditions without opening a port and
exits `0` (approved), `1` (fatal), `2` (unreadable declaration) or `3`
(indeterminate because an input was not measured); `gowhale version` prints the
build identity.

Runtime flow:

```text
exchange WebSocket ──► ingestion ──► candle aggregation ──► Redis hot tier
                                      │                        │
                                      ├── derivatives          ├── HTTP API
                                      └── recovery ◄── venue REST
                                                               └── QuestDB cold tier
```

Configuration is one strict YAML file plus `GOWHALE_*` environment overrides;
unknown fields and invalid timeframes or market types are errors, and an explicitly
selected file is never silently replaced by environment values. The HTTP surface
includes `/health`, `/ready`, `/metrics`, `/openapi.json`, `/api/subscriptions`,
`/api/timeseries`, the `/api/batch/*` endpoints, the recovery endpoints, and the
opt-in `/api/ws-ticket` + `/api/ws` pair (disabled when
`GOWHALE_REALTIME_WS_TICKET_SECRET` is empty).

## 4. Build and test commands

Requirements: Go 1.26.12 (pinned toolchain, `GOTOOLCHAIN=auto`) and Redis 8.x.

```bash
make help        # list targets
make fmt-check   # gofumpt + goimports
make vet         # go vet
make lint        # golangci-lint v2.13.2
make test        # unit suite
make race        # unit suite with the race detector
make integration # tests behind the integration build tag
make build       # bin/gowhale
make verify      # all gates (the product gate)
```

`make verify` is the product gate: it pins tool versions and checks formatting,
lint, import boundaries, module hygiene, vulnerabilities, vet, unit and race
suites, the executed test-case count, integration compilation and the binary
build, stopping at the first failing stage. The plain Go equivalent of the unit
suite is `go test -count=1 ./...`. Integration tests need the QuestDB stack from
`compose.integration.yaml` and the DDL in `scripts/questdb/questdb-init.sql`.

## 5. Notable risks and follow-ups

- **Pre-1.0 API and configuration.** Both may change between minor versions; the
  GitHub Actions workflows have not yet executed and publication is pending owner
  authorization, so CI is unproven as a gate.
- **Single reference venue.** Only `binance:future` is fully exercised; the other
  scopes are partial by design and return typed absences rather than values, so
  coverage gaps are expected rather than bugs.
- **Stateful dependencies.** Redis is the hot tier and the source for `/api/*`
  reads; QuestDB is optional but owns a single writer, WAL barrier and retention
  policy. The example Compose uses `noeviction` with resident families that have no
  TTL, which `doctor` refuses by default (exit `1`) unless
  `-immortal-families ''` is passed.
- **Operational strictness.** Startup gates refuse to serve when a declaration
  cannot be read, and `/health` distinguishes absent coverage, stale data, degraded
  and healthy; a component that is not mounted is never reported healthy. Operators
  must expect `503` when a declared scope is unhealthy.
- **WebSocket edge is opt-in and not a user-auth boundary.** Without
  `GOWHALE_REALTIME_WS_MINT_TOKEN`, `/api/ws-ticket` must stay behind a gateway's
  JWT `auth_request`.
- **Follow-ups.** Execute and validate the CI workflows, expand venue coverage
  against the roadmap certification checklist, and keep the capability matrix as
  the single source of truth for what is supported.
