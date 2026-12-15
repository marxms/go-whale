# HTTP API

The OpenAPI document served at `/openapi.json` lists the routes and path
parameters. This page documents the query parameters and the response shapes that a
consumer needs to build a request; the handler code is the final authority.

Base URL in the example stack: `http://127.0.0.1:3000`.

## Common query parameters

| Parameter | Meaning | Default |
| --- | --- | --- |
| `exchange` | venue id (`binance`, `bingx`) | `binance` |
| `marketType` | `spot` or `future` | `future` |
| `symbol` | canonical `BASE/QUOTE` (URL-encode the slash) | required for single-symbol reads |
| `timeframe` | configured timeframe (`5m`, `1h`, `1d`, …) | endpoint-specific |
| `from`, `to` | Unix epoch milliseconds; include either or both for a range | latest window |
| `limit` | maximum points (`1`–`5000`) | `800` |
| `symbols` | comma-separated canonical symbols | all active symbols |

The symbol is `BTC/USDT`, not `BTCUSDT`; URL-encode the slash as `%2F`.

## `GET /api/timeseries`

One candle window for one symbol and timeframe.

```bash
curl -sS 'http://127.0.0.1:3000/api/timeseries?symbol=BTC%2FUSDT&timeframe=5m&limit=2'
```

Response shape:

```json
{
  "symbol": "BTC/USDT",
  "timeframe": "5m",
  "count": 2,
  "total": 2,
  "lastTrade": {"timestamp": 0, "price": 0, "volume": 0, "side": "buy"},
  "data": [
    {"timestamp": 0, "open": 0, "high": 0, "low": 0, "close": 0, "volume": 0,
     "takerBuyVolume": 0, "takerSellVolume": 0}
  ]
}
```

Values are examples of the fields only. A first request can return `count: 0`
until discovery, seed and a closed bucket exist for the symbol. An unsupported
timeframe returns `400` with `{"error":"unsupported timeframe","code":"invalid_timeframe"}`.

## `GET /api/batch/prices`

Latest close and 24 h volume for a set of symbols. `symbols` is optional; without
it the endpoint uses the active symbols for the scope.

```bash
curl -sS 'http://127.0.0.1:3000/api/batch/prices?exchange=binance&marketType=future&timeframe=30m&symbols=BTC%2FUSDT,ETH%2FUSDT'
```

## `GET /api/batch/derivatives-series`

Derivatives series for a set of symbols. Required: `symbols`; optional:
`exchange`, `marketType`, `timeframe` (defaults to the configured default) and
`limit` (default 30). A missing `symbols` returns `400`.

## `GET /api/subscriptions`

Active symbols grouped by exchange and market type, with the configured
timeframes and, when a margin-bracket source is wired, the tier-1 maintenance
margin rate per symbol.

```json
{
  "total": 1,
  "exchanges": {
    "binance": {
      "total_symbols": 1,
      "markets": {
        "future": {
          "total_symbols": 1,
          "symbols": ["BTC/USDT"],
          "timeframes": ["5m", "1h"],
          "maintenance_margin_rate": {"BTC/USDT": 0.004}
        }
      }
    }
  }
}
```

## Batch timeseries

`GET /api/batch/timeseries?exchange=binance&marketType=future&timeframe=5m&limit=500&symbols=BTC/USDT,ETH/USDT`
returns one timeframe for many symbols in a single pipeline. `limit` defaults to 500
and caps at 1000; `symbols` caps at 1000; the PRODUCT caps at 10,000 candles per
request (`code: batch_too_large` — page instead). The timeframe must be one the
process models (`code: invalid_timeframe`, the same code as the single-symbol route).
Each row carries `gapCause` when the bar is marked incomplete.

## Recovery projection and re-proof

`GET /api/recovery/projection?exchange=binance&marketType=future&limit=50` returns a
bounded, read-only projection of newest-bucket provenance. `exchange` and `marketType`
are required; `limit` defaults to 50 and clamps to 500. `counts` partitions the
scope's symbols × timeframes grid into `PROVEN`, `IN_REPAIR`, `UNPROVEN` and
`NO_DATA`; `cells` lists only sparse exceptions (`UNPROVEN` or pending repair) with
`symbol`, `timeframe`, `state`, `cause`, `bucket`, `ageMs` and optional
`nextAttemptAt`/`attempts`/`lastAttemptAt`/`lastFailureCause`. `pendingRepairs`
counts repairs whose bucket is older than the newest one, and `truncated` reports
whether `cells` was capped. The route is mounted only when the candle-engine marks
and recovery repair sources are wired; otherwise it is absent.

`POST /api/recovery/reproof` re-proves one bucket still retained in the engine. The
JSON body requires `exchange`, `marketType`, `symbol`, `timeframe`, `bucket`
(timeframe-aligned open time in Unix milliseconds) and `reason`; optional
`wait: true` runs the two-read proof inline. A queued request answers `202` with
`state` (`enqueued` or `dropped`) and `enqueued`. An inline request answers `200`
with `state` (`cleared` or `diverged`), `cleared`, and the two observed candles
`first` and `second`. Errors: `400` for an invalid body or unaligned bucket, `409`
`bucket_not_retained`, `429` `reproof_budget_denied`, `502` `reproof_failed`, `503`
when re-proof is not wired, and `504` `reproof_timeout`.

## Health and metrics

- `GET /health`: process status, timeframe checksum and per-component state. The
  body can be `starting`, `healthy`, `degraded` or `unhealthy`.
- `GET /ready`: whether at least one venue stream is connected.
- `GET /metrics`: Prometheus exposition.
- `GET /openapi.json`: route contract.

## WebSocket edge

The edge is opt-in and mounts when `GOWHALE_REALTIME_WS_TICKET_SECRET` is set
(at least 32 random bytes). `GOWHALE_REALTIME_WS_MINT_TOKEN` is OPTIONAL: it belongs
to a gateway that mints tickets on the server's behalf. When it is not configured,
`/api/ws-ticket` has no shared-secret check of its own and MUST stay behind the
gateway's JWT `auth_request` — the ticket endpoint is not a user-auth boundary.

1. The authenticating gateway verifies the user and proxies `GET /api/ws-ticket`;
   when `GOWHALE_REALTIME_WS_MINT_TOKEN` is set, it also injects
   `X-Gowhale-Mint-Token: <mint token>`.
2. The server returns `{"ticket":"…","expiresAt":…}` with `Cache-Control: no-store`.
3. The browser opens `GET /api/ws?ticket=<ticket>` from an origin in
   `GOWHALE_REALTIME_WS_ALLOWED_ORIGINS`.

The mint endpoint is not a user-auth boundary by itself; a direct client that knows
the mint token can mint a ticket, so the gateway must not expose either secret. The
ticket's `seq` is per process and per channel: it starts at 1 on every restart. A
consumer that sees it move BACKWARDS must treat that as a new producer epoch (the old
events will not be replayed), not as a gap; a forward jump is the loss signal.
Connections and per-connection subscriptions are capped by
`GOWHALE_REALTIME_WS_MAX_CONNECTIONS` and
`GOWHALE_REALTIME_WS_MAX_SCOPES_PER_CONNECTION`.

## Errors

Errors use JSON with an `error` string; some routes also return a stable `code`.
The HTTP status is the contract: `400` for an invalid request (including `code: invalid_timeframe` and
`code: batch_too_large`), `401` for an invalid ticket or missing mint token, `403` for a
rejected origin, `404` when the edge is not mounted (no ticket secret), `503` when it
is mounted but its auth is not configured, and `500` for a read failure.
