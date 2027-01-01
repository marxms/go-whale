# Smoke analysis — go-whale

Concise overview of the repository, based on `README.md`, `go.mod`, `cmd/gowhale/main.go`
and `internal/app/run.go`. For depth see the existing docs in `docs/`.

## 1. Repository purpose

GoWhale (module `github.com/marxms/go-whale`) is market-data infrastructure for crypto
venues. It:

- ingests public trade streams (Binance USD-M futures, Binance spot, BingX) plus the
  Binance futures kline feed over a cancellation-safe WebSocket transport;
- aggregates trades into configurable-timeframe candles with deterministic open/close
  election;
- repairs gaps and seeds history via venue REST;
- serves a consumer-driven HTTP API and an opt-in WebSocket feed (in-process fan-out),
  plus a Redis Pub/Sub producer for candle events;
- persists candles and derivatives snapshots to Redis (hot tier, source for `/api/*`
  reads), with QuestDB as an optional cold tier.

It explicitly does **not** place orders, hold funds, or give advice.

Status: pre-1.0. Reference scope is `binance:future`; `binance:spot`, `bingx:swap` and
`bingx:spot` are limited per the capability matrix in `internal/market/capability.go`.
Planned venues (Bybit, OKX, Coinbase, Kraken, Bitget, Gate.io, Hyperliquid, Backpack,
Deribit) are not supported yet.

## 2. Main packages and directories

- `cmd/gowhale/` — CLI entry point (`serve`, `doctor`, `version`).
- Domain packages (no imports of config, adapters, Redis, QuestDB or Prometheus):
  `internal/market`, `internal/trade`, `internal/candle`, `internal/candle/engine`,
  `internal/derivatives`.
- `internal/ingestion` — transports and trade admission.
- `internal/recovery` — gap detection, seeding, repair.
- `internal/health` — health/readiness checks.
- `internal/adapters/inbound/{httpapi,realtime,scheduler}` — HTTP API, realtime feed,
  scheduler.
- `internal/adapters/outbound/{binance,binancews,binancerest,bingx,venue,redis,questdb,prometheus,coinalyze}`
  — venue and infrastructure adapters.
- `internal/platform/{config,doctor,logging,netdiag,ops,version}` — platform services.
- `internal/pruning`, `internal/retention`, `internal/distribution` — retention and
  distribution concerns.
- `internal/app` — wiring and lifecycle; `internal/conformance` — conformance harness.
- `scripts/` — boundary, health and QuestDB helpers.
- `docs/` — architecture, adapters, operations, schemas, decisions.
- Root: `compose.example.yaml`, `compose.integration.yaml`, `config.example.yaml`,
  `Dockerfile`, `Makefile`, `ROADMAP.md`, `CHANGELOG.md`, `SECURITY.md`,
  `CONTRIBUTING.md`.

## 3. Entry points and runtime flow

`cmd/gowhale/main.go` exposes three subcommands:

- `doctor` — checks boot preconditions without opening a port; exit 0 approved,
  1 fatal, 2 unreadable declaration, 3 indeterminate.
- `version` — prints version information.
- `serve` (default) — loads config via `config.Load` (strict YAML plus `GOWHALE_*`
  environment overrides), builds the logger and `candle.NewTimeframeRegistry`, then
  constructs `app.NewApp(...)` and calls `application.Run(ctx)`.

`internal/app/run.go` (`App.Run`) then:

1. runs synchronous `preflightGates` (startup gates refuse to serve if a declaration
   cannot be read);
2. releases the retention license only if the QuestDB boot migration is not
   `INCOMPLETE`;
3. warms the candle engine, starts gap recovery, then `manager.Start` (ingestion);
4. starts cold completeness, the fan-out hub and margin brackets;
5. serves HTTP on `cfg.Port` (`/health`, `/ready`, `/metrics`, `/openapi.json`,
   `/api/*`; the example stack uses 3000) and binds pprof to loopback
   `127.0.0.1:6060`;
6. auto-subscribes and runs periodic discovery, gap-reconciliation backstop, fleet
   liveness, the derivatives poller lifecycle (scheduler with backoff, max 3 restarts),
   Coinalyze, sizing sheet, Redis budget observer and a goroutine monitor (15s);
7. blocks on SIGINT/SIGTERM/ctx/HTTP error, then performs a graceful `Shutdown`.

## 4. Build and test commands

Requires Go 1.26.12 (`go.mod`: `go 1.26.0`, `toolchain go1.26.12`) and Redis 8.x.

- `make build` — builds `bin/gowhale`.
- `make fmt-check`, `make vet`, `make lint` (golangci-lint v2.13.2).
- `make test`, `make race`.
- `make integration` — integration build tag; QuestDB DDL via
  `scripts/questdb/questdb-init.sql` first.
- `make verify` — product gate: formatting, lint, boundaries, module hygiene,
  vulnerabilities, vet, unit/race suites, test count, integration compile, binary build.
- From source: `go run ./cmd/gowhale serve -config config.yaml`.

Key dependencies: chi v5, gorilla/websocket, pgx v5, go-redis v9, Prometheus client,
QuestDB client, Binance connector SDK, yaml.v3; test deps miniredis, testify, goleak.

## 5. Notable risks and follow-ups

- Pre-1.0: API and configuration may change between minor versions.
- GitHub Actions have not yet executed and publication is pending owner authorization.
- Redis is mandatory; QuestDB is optional.
- `doctor` is intentionally strict and refuses the example Compose by default
  (exit 1, `noeviction` with immortal families).
- The WebSocket edge is opt-in and `/api/ws-ticket` is not a user-auth boundary; it must
  sit behind a gateway JWT when the mint token is absent.
- Retention is gated on boot-migration completion: an unconditional retention release
  once erased 130,284 migrated candles.
- pprof is loopback-only by design.
- Goroutine-leak detection is a heuristic (warns when the count doubles and exceeds 200).
- Venue expansion is roadmap work requiring a capability-matrix declaration and
  contract-harness certification.
