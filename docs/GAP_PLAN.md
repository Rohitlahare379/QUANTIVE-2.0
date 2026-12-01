# QUANTIVE 2.0 — Gap Plan

Status legend: ✅ done in this pass · 🟡 partly done · ⬜ planned

| # | Gap | Severity | Status |
|---|-----|----------|--------|
| 1 | Strategy layer unreachable from API | High | 🟡 |
| 2 | Strategy evaluation is thin / no backtest engine | Medium | ⬜ |
| 3 | README drift | Low | ✅ |
| 4 | Single exchange (Binance only) | Medium | ⬜ |
| 5 | Float prices vs Decimal contracts | High | ⬜ |
| 6 | Coarse API auth | High | ⬜ |
| 7 | Legacy actors still loaded | Low | ⬜ |
| 8 | Worker scaling limits | Medium | ⬜ |
| 9 | Oversized `strategy_monitoring.py` + duplicated lease code | Medium | ⬜ |
| 10 | No user-facing view of system state | Medium | ✅ |

## 1. Strategy layer unreachable from API — 🟡
**Problem.** Catalog, backtest ingestion, activation, comparison and monitoring are only driven by workers/tests.
**Done.** Read-only `GET /overview` aggregates strategy, activation and incident counts; the dashboard shows them.
**Next.**
1. Add `routes/strategies.py`: `POST /strategies`, `POST /strategies/{key}/versions`, `GET` list/detail (wraps `StrategyCatalogService`).
2. Add `POST /backtests` (wraps `BacktestResultService.persist`) and `POST /activations`, `DELETE /activations/{id}`.
3. Add `GET /incidents` with filters (status, severity), paginated.
4. All write routes require the scoped keys from gap 6.
**Done when.** A strategy can be registered, activated and its incidents read using only HTTP; route tests cover each.

## 2. Thin strategy evaluation — ⬜
**Problem.** Live evaluation is threshold-based; no engine produces backtests.
**Plan.** Decide scope first (product decision): (a) keep ingest-only and document the external backtest contract, or (b) build a deterministic backtest runner that reuses the live evaluator over historical candles, so both sides share one code path. (b) is recommended because it removes a whole class of live/backtest divergence.
**Done when.** A backtest run over a fixed candle window is byte-for-byte reproducible and comparable by `StrategyComparisonService` with zero divergence against an identical live replay.

## 3. README drift — ✅
README rewritten to cover WS sharding, repair/merge pipeline, strategy layer, dashboard, and the real env vars.

## 4. Single exchange — ⬜
**Plan.** Extract an `ExchangeConnector` protocol (REST klines, WS stream, symbol validation, rate-limit policy). Move Binance behind it; make `ws_sharding.registry` and `workers/ws_sharding.py` select the connector by `asset_registry.exchange`. Add a connector contract test suite that any new exchange must pass.
**Done when.** A fake second exchange passes the contract tests and ingests through the same pipeline.

## 5. Float prices vs Decimal contracts — ⬜ (highest correctness risk)
**Problem.** `raw_1m_candles` uses `Float`; backtest/divergence use `Decimal`.
**Plan.**
1. First, measure: add a test that round-trips real Binance decimal strings through raw storage and into comparison, and report false divergences.
2. If non-zero: migrate OHLCV to `NUMERIC(24,12)` (requires Timescale chunk decompression, a staged migration, CAGG recreation) — or keep float storage and make `ComparisonPolicy` tolerance explicit and mandatory.
3. Update CHECK constraints (they reference `'Infinity'::double precision`).
**Done when.** Identical inputs never produce a price-based divergence.

## 6. Coarse API auth — ⬜
**Plan.** Add `scopes` (`read`, `export`, `strategies:write`, `admin`) to `api_keys`; a `require_scope()` dependency; retire the un-peppered legacy hash via a one-time rehash-on-use then removal; per-key rate limits; `last_used_at`. The dashboard should use a `read`-only key.
**Done when.** A `read` key gets 403 on write/export routes; tests cover each scope.

## 7. Legacy actors — ⬜
`workers/tasks.py` keeps a deprecated `_run_sync` still covered by tests. Plan: confirm nothing enqueues the old actor names in production, keep thin enqueue-only shims for one release, delete `_run_sync` and its tests, then drop the module from the compose `worker` command.

## 8. Worker scaling — ⬜
Measure before changing. Add a load test (N gap jobs, M assets) and record connection churn from per-actor engines. If significant, introduce one long-lived loop + engine per worker process. Make `TimeLimit` per-queue (exports long, evaluators short).

## 9. Refactor monitoring + shared lease code — ⬜
Extract `LeasedJob` helper (claim, heartbeat, assert-owned, backoff) used by gap repair, merge, CAGG refresh, export. Split `strategy_monitoring.py` into assess / incident-lifecycle / escalation modules. Do it behind the existing tests; no behavior change per PR.

## 10. System visibility — ✅
`GET /overview` + Next.js dashboard in `frontend/` (see README).

## Suggested order
5 (measure) → 6 → 1 → 9 → 7 → 8 → 2 → 4.
