from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from sqlalchemy.orm import Session

from app.core.config import settings
from app.db.models import FileEvent, SyncRun, SyncRunAccountUsage

RETENTION_DAYS = 7


def _tz() -> ZoneInfo:
    try:
        return ZoneInfo(settings.timezone)
    except Exception:  # noqa: BLE001
        return ZoneInfo("Europe/Madrid")


def now_local() -> datetime:
    return datetime.now(_tz())


def retention_cutoff(now: datetime | None = None) -> datetime:
    current = now or datetime.utcnow()
    return current - timedelta(days=RETENTION_DAYS)


def available_day_options(now: datetime | None = None) -> list[str]:
    """Hoy + 6 días anteriores (máximo 7), más reciente primero."""
    current = now or now_local()
    today = current.date()
    return [(today - timedelta(days=offset)).isoformat() for offset in range(RETENTION_DAYS)]


def parse_selected_day(day: str | None, now: datetime | None = None) -> str:
    options = available_day_options(now)
    if day and day in options:
        return day
    return options[0]


def day_bounds_utc(day: str) -> tuple[datetime, datetime]:
    """Convierte un día local (YYYY-MM-DD) a rango UTC naive para filtrar columnas utcnow."""
    start_local = datetime.strptime(day, "%Y-%m-%d").replace(tzinfo=_tz())
    end_local = start_local + timedelta(days=1)
    start_utc = start_local.astimezone(ZoneInfo("UTC")).replace(tzinfo=None)
    end_utc = end_local.astimezone(ZoneInfo("UTC")).replace(tzinfo=None)
    return start_utc, end_utc


def purge_old_history(db: Session) -> dict[str, int]:
    cutoff = retention_cutoff()
    old_run_ids = [
        rid
        for (rid,) in db.query(SyncRun.id).filter(SyncRun.created_at < cutoff).all()
    ]
    usage_deleted = 0
    if old_run_ids:
        usage_deleted = (
            db.query(SyncRunAccountUsage)
            .filter(SyncRunAccountUsage.run_id.in_(old_run_ids))
            .delete(synchronize_session=False)
        )
    events_deleted = (
        db.query(FileEvent)
        .filter(FileEvent.created_at < cutoff)
        .delete(synchronize_session=False)
    )
    runs_deleted = (
        db.query(SyncRun)
        .filter(SyncRun.created_at < cutoff)
        .delete(synchronize_session=False)
    )
    db.commit()
    return {
        "file_events": int(events_deleted or 0),
        "sync_runs": int(runs_deleted or 0),
        "account_usages": int(usage_deleted or 0),
    }
