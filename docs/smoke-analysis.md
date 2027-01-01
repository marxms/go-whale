# Smoke analysis — GoWhale repository overview

Concise, factual overview of `github.com/marxms/go-whale` for the smoke run of issue #28. Evidence base: `README.md`, `go.mod`, `cmd/gowhale/main.go` and `internal/app/run.go`.

## 1. Repository purpose

GoWhale is real-time, correctness-first crypto market data infrastructure written in Go, currently **pre-1.0** (API and configuration may change between minor versions). It:

- **Ingests** public trade streams from Binance USD-M futures, Binance spot and BingX, plus the Binance futures kline feed, over a cancellation-safe WebSocket transport.
- **Aggregates** trades into configurable timeframes with deterministic open/close election by trade id and explicit taker buy/sell attribution.
- **Repairs** gaps through venue REST APIs, seeds history, and keeps the live measurement when a closed bucket is recovered.
- **Serves** a small HTTP surface plus an opt-in WebSocket feed, and a separate Redis Pub/Sub producer that carries candle events to external consumers.
- **Persists** candles and derivatives snapshots to Redis (hot tier); QuestDB is an optional cold tier behind ports.

It is explicitly *not* a trading system: it does not place orders, execute trades, hold funds or custody assets, and it provides no investment advice.

The reference scope is `binance:future`. The capability matrix in `internal/market/capability.go` is the single source of truth for what each of the four scopes (`binance:future`, `binance:spot`, `bingx:swap`, `bingx:spot`) supports; an absent capability returns a typed absence instead of an invented value. Planned venues (Bybit, OKX, Coinbase, Kraken, Bitget, Gate.io, Hyperliquid, Backpack, Deribit) are not supported yet.

## 2. Main packages and directories

From the README "Repository layout":

```text
cmd/gowhale/              serve, doctor, version
internal/market/          exchange, market type, timeframe and capability matrix
internal/trade/           canonical trade, side and last-trade values
internal/candle/          candle values, aggregation and storage ports
internal/candle/engine/   ring, hot/cold tiers and QuestDB adapters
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
docs/                     architecture, adapters, operations, schemas and decisions
```

`internal/app` is the composition root and lifecycle wiring. The domain packages (`market`, `trade`, `candle`, `derivatives`) do not import configuration, adapters, Redis, QuestDB or Prometheus; adapters convert venue payloads into canonical values at the boundary. Root-level files include `Dockerfile`, `compose.example.yaml`, `compose.integration.yaml`, `config.example.yaml`, `Makefile`, `.golangci.yml`, `ROADMAP.md`, `CHANGELOG.md`, `SECURITY.md` and `CONTRIBUTING.md`.

Dependencies (`go.mod`): Go 1.26.0 language version with pinned `toolchain go1.26.12`; direct requirements include chi v5 (router), gorilla/websocket, go-redis v9, pgx v5, questdb go-questdb-client v3, prometheus client_golang, the Binance connector clients, `golang.org/x/sync` and `yaml.v3`; test-only: miniredis v2, testify and goleak. A `tool` directive pins `golang.org/x/tools/cmd/deadcode`.

## 3. Entry points and runtime flow

`cmd/gowhale/main.go` calls `run(os.Args[1:])`, which dispatches:

- `doctor` → `doctor.Run`: diagnoses boot preconditions without opening a port; exits `0` (approved), `1` (fatal), `2` (unreadable declaration) or `3` (indeterminate because an input was not measured).
- `version` → prints `version.Current()`.
- anything else → `serve` (the default mode), with a `-config` flag.

`serve` loads configuration with `config.Load`, builds the process logger (`logger.ConfigFromProcess`, overridden by `cfg.LogLevel`/`cfg.LogFormat`), creates `candle.NewTimeframeRegistry(cfg.CandleEngine.Timeframes)`, constructs `app.NewApp(cfg, tfReg, log)` and calls `App.Run(ctx)`. `App.Run` then:

1. runs `preflightGates` synchronously — a failure returns and nothing starts;
2. releases retention only when the QuestDB boot migration is not `INCOMPLETE`;
3. warms the candle engine (cold store = QuestDB when wired, plus Redis);
4. starts gap recovery and the ingestion manager on a stream context;
5. starts the goroutine monitor, cold completeness, realtime hub and margin brackets;
6. builds the HTTP router/server and serves on `cfg.Port`, with a pprof server bound to `127.0.0.1:6060` only;
7. starts auto-subscribe, per-exchange periodic discovery, periodic gap reconciliation, fleet liveness, the derivatives poller lifecycle, Coinalyze, sizing-sheet logging and the Redis budget observer;
8. blocks on SIGINT/SIGTERM, context cancellation or an HTTP server error, then shuts down gracefully.

HTTP surface: `/health`, `/ready`, `/metrics`, `/openapi.json`, `/api/subscriptions`, `/api/timeseries`, `/api/batch/{timeseries,prices,derivatives-series}`, `/api/recovery/*`, and the opt-in `/api/ws-ticket` + `/api/ws` (disabled when `GOWHALE_REALTIME_WS_TICKET_SECRET` is empty).

## 4. Build and test commands

From the README "Development" and "From source":

```bash
make help        # list targets
make fmt-check   # gofumpt + goimports
make vet         # go vet
make lint        # golangci-lint v2.13.2
make test        # unit suite
make race        # unit suite with the race detector
make integration # tests behind the integration build tag
make build       # bin/gowhale
make verify      # all gates
```

`make verify` is the product gate: pinned tool versions, formatting, lint, import boundaries, module hygiene, vulnerabilities, vet, unit and race suites, executed test-case count, integration compilation and the binary build; it stops at the first failing stage. `make integration` needs the QuestDB stack from `compose.integration.yaml` with `scripts/questdb/questdb-init.sql` applied first. Direct Go usage: `go run ./cmd/gowhale serve -config config.yaml` and `go test -count=1 ./...` (the proof command for this issue). Docker: `docker compose -f compose.example.yaml up --build`.

## 5. Notable risks and follow-ups

- **Pre-1.0 surface**: the API and configuration may change between minor versions; consumers should pin a version.
- **Release readiness**: the Binance futures ingestion path has been exercised in a private deployment, but the GitHub Actions have not yet executed and publication is pending owner authorization.
- **Venue coverage**: only Binance and BingX scopes are supported; the nine planned venues are not, and a venue is not "supported" until the capability matrix declares it and the contract harness certifies it.
- **Operational dependencies**: Redis is required (hot tier and the source for `/api/*` reads); QuestDB is optional but adds a boot migration and a single writer/WAL barrier. The example Compose uses `noeviction` with resident families that have no TTL, so `doctor` refuses that example by default.
- **Opt-in WebSocket edge**: an empty ticket secret disables it, and `/api/ws-ticket` is not a user-auth boundary — it must stay behind a gateway's JWT `auth_request` when no mint token is configured.
- **Follow-ups**: read `ROADMAP.md` for shipped/broken/blocked/planned work and the reliability debt, and `docs/operations.md` for health semantics, shutdown and the boot-migration runbook.
