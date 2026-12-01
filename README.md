# QUANTIVE 2.0 ⚡

**High-Throughput Time-Series Market Data & Continuous Aggregates Engine**

QUANTIVE 2.0 is a robust, production-grade backend infrastructure designed for ingesting, staging, aggregating, and querying high-frequency crypto market data (OHLCV candles). Powered by **TimescaleDB Continuous Aggregates (CAGGs)**, **FastAPI**, **Dramatiq (Redis)**, and **Prometheus/Grafana** observability, it provides resilient real-time ingestion, deterministic multi-timeframe rollup processing, gap staging, and distributed lease-managed aggregate refreshes.

---

## 🏛 Architecture Overview

Three layers, each depending only on the one before it:

1. **Market-data foundation.** A WebSocket supervisor (`ws_supervisor`) owns Binance stream *shards* via Redis leases plus a Postgres fencing token, so a stalled worker can never write after losing ownership. Closed 1m candles flow through a bounded pipeline into the `raw_1m_candles` hypertable. A REST gap-repair job stages missing history, a merge job promotes it into raw, and TimescaleDB continuous aggregates roll up 5m/15m/1h/4h/1d. Coverage (`sync_ranges`) is only claimed for data proven to be in raw.
2. **Strategy forensics.** Immutable, hashed strategy versions; imported backtest results; live deterministic evaluation of activated strategies; backtest-vs-live divergence comparison; and monitoring that turns divergences into incidents. Immutability is enforced by Postgres triggers.
3. **Delivery.** FastAPI (`X-API-Key`) for assets, candles, sync status, exports and `/overview`; Parquet exports to S3/MinIO; Prometheus/Grafana; and a Next.js dashboard.

### Processes (docker-compose)

| Service | Role |
|---|---|
| `api` | FastAPI. Public: `/health`, `/ready`, `/metrics`. Everything else needs `X-API-Key`. |
| `worker` | Dramatiq consumers (gap repair, merge, CAGG refresh, export, live strategy, comparison, monitoring). |
| `maintenance` | Wakes the workers on an interval; does no work itself. |
| `ws_supervisor` | Owns Binance WebSocket shards. |
| `db` / `redis` / `minio` | TimescaleDB, broker + leases, export storage. |
| `migrate` | One-shot `alembic upgrade head`. |

## 🖥 Dashboard

`frontend/` is a Next.js app: a plain-language explainer plus live status (latest candle age, shard owners, pipeline job states, strategy and incident counts). Its server-side route `/api/overview` calls the API with a key held in the server environment, so the key never reaches the browser. Use a read-only key.

```bash
cd frontend
cp .env.example .env.local   # set QUANTIVE_API_URL and QUANTIVE_API_KEY
npm install && npm run dev   # http://localhost:3000
```

## 🗺 Known gaps

See [docs/GAP_PLAN.md](docs/GAP_PLAN.md) for the tracked list and plan for each gap.

## 📁 Repository Structure

```
QUANTIVE 2.0/
├── backend/
│   ├── alembic/        # migrations (hypertable, CAGGs, leases, immutability triggers)
│   ├── app/
│   │   ├── api/        # routers, auth, middleware
│   │   ├── connectors/ # Binance REST + WebSocket, normalizer, rate limiter
│   │   ├── services/   # ingestion, gap repair, merge, CAGG refresh, exports, strategy services, ws_sharding/
│   │   ├── strategies/ backtests/ live_strategies/ divergence/ monitoring/  # strict contracts
│   │   ├── models/     # SQLAlchemy models
│   │   └── workers/    # Dramatiq actors, maintenance loop, ws supervisor
│   ├── grafana/ prometheus/ runbooks/ tests/
├── frontend/           # Next.js dashboard
├── docs/GAP_PLAN.md
└── README.md
```

## 🚀 Quick Start

```bash
cd backend
# Required (see docker-compose.yml): POSTGRES_PASSWORD, REDIS_URL, REDIS_PASSWORD,
# AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, API_KEY_PEPPER, MINIO_ROOT_USER, MINIO_ROOT_PASSWORD
docker compose up -d        # runs migrations, then API, workers, supervisor
pytest -v                   # tests
```

---

## 🧪 Testing & Validation

The codebase includes comprehensive unit and integration tests covering:
- CAGG Refresh worker concurrency and lease heartbeat liveness.
- Ingestion and historical candle gap backfilling.
- Exchange rate limiting and mock network responses.
- API authentication, rate limiting, and export lifecycles.

```bash
pytest backend/tests/ -v
```

---

## 📄 License
MIT License. Built for high-frequency algorithmic finance.
