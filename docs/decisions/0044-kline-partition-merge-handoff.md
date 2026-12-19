# 0044 — Kline partition merge uses a make-before-break handoff

- **Status:** Accepted
- **Date:** 2026-12-19

## Context

The kline feed dials combined-stream connections with a fixed stream list per
connection. `AddSymbols`, used by periodic discovery, attached newly discovered
symbols on new connections. Over repeated discovery cycles the partition count
grew without bound, and each new connection consumed stream and URL budget. The
alternatives were not acceptable: redialling a live partition to append symbols
drops its in-flight frames, and leaving symbols unsubscribed leaves them with no
producer.

## Decision

- `AddSymbols` packs new symbols into the smallest live partition of the same
  risky/safe class that has stream and URL budget.
- The replacement connection is established make-before-break: it dials with
  delivery suppressed and buffers the latest snapshot per (symbol, bucket) in
  `pending` while the old connection keeps delivering.
- `replacePartition` holds both partitions' `publishMu` locks, cancels the old
  partition, swaps membership, and flushes pending snapshots whose venue event
  time is newer than the old stream's last delivered event for that symbol, in
  venue-clock order, before any live replacement frame is delivered.
- A short stability grace (`klineHandoffStabilityGrace`) lets the replacement
  prove healthy before the swap. If the replacement is unhealthy or the merge
  dial fails, the feed falls back to a new partition without disturbing the old
  connection.

## Consequences

- Partition count stays bounded by
  `ceil(active_slots / maxKlineStreamsPerConnection)` per risky/safe class.
- Existing symbols see no frame gap, duplicate delivery or transport fault
  during a merge.
- Each partition carries handoff state (`suppressed`, `publishMu`, `pending`,
  `lastEvents`) serialized by `publishMu`; the pending buffer is bounded to one
  snapshot per bucket per symbol.
