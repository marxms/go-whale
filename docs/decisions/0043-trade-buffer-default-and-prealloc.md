# 0043 — Trade buffer default covers the burst contract; pre-allocation is bounded

- **Status:** Accepted
- **Date:** 2026-12-19

## Context

Each exchange adapter buffers trades per symbol in a slice drained on the engine
poll tick. The default capacity was 5000 slots, below the 2x burst fixture
(`internal/adapters/outbound/binance/testdata/burst-2x.json`, burst 10364,
resolvedCap 12000), so a default deployment could drop trades during a burst.
Raising the capacity to 12000 is cheap only if the buffer does not eagerly
allocate the full cap for every subscribed symbol (500 symbols × 12000 slots
pushed GC headroom into the degraded band). The three adapters and the config
validator each carried their own copy of the default and the pre-allocation
bound, which could drift apart, and a negative `trade_buffer_size` slipped
through validation.

## Decision

- `internal/ingestion/streaming` owns the shared contract:
  `DefaultTradeBufferSize = 12000` and `TradeInitialPrealloc = 500`.
- The config default and the Binance and BingX adapters reference the shared
  constants instead of local copies.
- Buffers pre-allocate `min(capacity, TradeInitialPrealloc)` slots and grow to
  the configured capacity only for symbols that actually fill.
- `config.Validate` rejects `trade_buffer_size < 0` and keeps an advisory
  struct-only memory estimate that warns above 512 MiB.

## Consequences

- Default configurations cover the measured burst contract without per-symbol
  over-allocation; hot symbols still grow to the full configured cap.
- `trade_buffer_size` remains operator-tunable; high caps are accepted with a
  warning rather than refused.
- A drift test compares the shared default against the burst fixture, and the
  BingX subscribe path is exercised to confirm pre-allocation stays bounded.
