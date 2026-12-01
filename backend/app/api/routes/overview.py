"""Read-only, aggregate system overview for the dashboard.

Every section is an independent bounded aggregate query.  A failure in one
section is reported as ``unavailable`` for that section instead of failing the
whole page, so the dashboard stays useful during partial outages.  No row-level
data, lease tokens, or error text is exposed here.
"""

import logging
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Dict

from fastapi import APIRouter, Depends
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.dependencies import get_db
from app.models.asset_registry import AssetRegistry
from app.models.backtest import BacktestResult
from app.models.cagg_refresh_jobs import CaggRefreshJob
from app.models.divergence import StrategyComparisonRun
from app.models.export_jobs import ExportJob
from app.models.gap_repair_jobs import GapRepairJob
from app.models.historical_merge_jobs import HistoricalMergeJob
from app.models.live_strategy import LiveStrategyActivation
from app.models.raw_1m_candles import Raw1mCandle
from app.models.strategy import Strategy, StrategyVersion
from app.models.strategy_monitoring import StrategyIncident
from app.models.ws_shard_persistence_fence import WsShardPersistenceFence

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/overview", tags=["Overview"])


def _label(value: Any) -> str:
    return str(getattr(value, "value", value))


async def _counts_by(db: AsyncSession, column: Any) -> Dict[str, int]:
    rows = (await db.execute(select(column, func.count()).group_by(column))).all()
    return {_label(key): int(count) for key, count in rows}


async def _scalar(db: AsyncSession, statement: Any) -> Any:
    return (await db.execute(statement)).scalar_one()


async def _market_data(db: AsyncSession) -> Dict[str, Any]:
    latest = await _scalar(db, select(func.max(Raw1mCandle.timestamp)))
    now = datetime.now(timezone.utc)
    return {
        "active_assets": await _scalar(
            db, select(func.count()).select_from(AssetRegistry).where(AssetRegistry.is_active.is_(True))
        ),
        "latest_candle_at": latest,
        "latest_candle_age_seconds": None if latest is None else max(0, int((now - latest).total_seconds())),
    }


async def _shards(db: AsyncSession) -> Dict[str, Any]:
    rows = (
        await db.execute(
            select(
                WsShardPersistenceFence.shard_id,
                WsShardPersistenceFence.worker_id,
                WsShardPersistenceFence.registered_at,
            ).order_by(WsShardPersistenceFence.shard_id)
        )
    ).all()
    return {
        "registered": len(rows),
        "shards": [
            {"shard_id": r.shard_id, "worker_id": r.worker_id, "registered_at": r.registered_at}
            for r in rows
        ],
    }


async def _pipelines(db: AsyncSession) -> Dict[str, Any]:
    return {
        "gap_repair": await _counts_by(db, GapRepairJob.status),
        "historical_merge": await _counts_by(db, HistoricalMergeJob.status),
        "cagg_refresh": await _counts_by(db, CaggRefreshJob.status),
        "exports": await _counts_by(db, ExportJob.status),
    }


async def _strategies(db: AsyncSession) -> Dict[str, Any]:
    return {
        "strategies": await _scalar(db, select(func.count()).select_from(Strategy)),
        "versions": await _scalar(db, select(func.count()).select_from(StrategyVersion)),
        "backtest_results": await _scalar(db, select(func.count()).select_from(BacktestResult)),
        "comparison_runs": await _scalar(db, select(func.count()).select_from(StrategyComparisonRun)),
        "live_activations": await _counts_by(db, LiveStrategyActivation.status),
        "incidents_by_status": await _counts_by(db, StrategyIncident.status),
        "open_incidents_by_severity": {
            _label(sev): int(count)
            for sev, count in (
                await db.execute(
                    select(StrategyIncident.severity, func.count())
                    .where(StrategyIncident.status == "open")
                    .group_by(StrategyIncident.severity)
                )
            ).all()
        },
    }


_SECTIONS: Dict[str, Callable[[AsyncSession], Awaitable[Dict[str, Any]]]] = {
    "market_data": _market_data,
    "shards": _shards,
    "pipelines": _pipelines,
    "strategies": _strategies,
}


@router.get("")
async def get_overview(db: AsyncSession = Depends(get_db)) -> Dict[str, Any]:
    """Aggregate platform state; each section degrades independently."""
    result: Dict[str, Any] = {"generated_at": datetime.now(timezone.utc)}
    for name, loader in _SECTIONS.items():
        try:
            result[name] = await loader(db)
        except Exception:
            logger.exception("Overview section %s failed", name)
            await db.rollback()
            result[name] = {"status": "unavailable"}
    return result
