from sqlalchemy.orm import Session

from app.db.models import SystemSetting, SyncConfig

# Ajustes globales del panel (rclone vive por sync).
DEFAULTS: dict[str, str] = {
    "worker_poll_seconds": "10",
    "scheduler_poll_seconds": "60",
    "ui_theme": "green",
    "telegram_enabled": "false",
    "telegram_token": "",
    "telegram_chat_id": "",
    "sleep_after_429": "900",
}

RCLONE_SYNC_DEFAULTS = {
    "rclone_transfers": 1,
    "rclone_checkers": 1,
    "rclone_retries": 10,
    "rclone_low_level_retries": 10,
    "rclone_timeout": "0",
    "rclone_contimeout": "1m",
    "rclone_buffer_size": "16M",
    "rclone_drive_chunk_size": "32M",
    "rclone_onedrive_chunk_size": "10M",
    "rclone_tpslimit": "2",
    "rclone_tpslimit_burst": "1",
}


def _read(db: Session, key: str, default: str | None = None) -> str:
    row = db.query(SystemSetting).filter(SystemSetting.key == key).first()
    if not row or row.value is None or row.value == "":
        if default is not None:
            return default
        return DEFAULTS.get(key, "")
    return row.value


def _to_int(value: str, fallback: int) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return fallback


def _to_bool(value: str) -> bool:
    return value.strip().lower() in {"1", "true", "yes", "on"}


def tunables_from_sync(sync: SyncConfig) -> dict:
    """Flags rclone tomados de la sync (con defaults seguros)."""
    return {
        "rclone_timeout": (getattr(sync, "rclone_timeout", None) or RCLONE_SYNC_DEFAULTS["rclone_timeout"]),
        "rclone_contimeout": (
            getattr(sync, "rclone_contimeout", None) or RCLONE_SYNC_DEFAULTS["rclone_contimeout"]
        ),
        "rclone_retries": max(
            1, int(getattr(sync, "rclone_retries", None) or RCLONE_SYNC_DEFAULTS["rclone_retries"])
        ),
        "rclone_low_level_retries": max(
            1,
            int(
                getattr(sync, "rclone_low_level_retries", None)
                or RCLONE_SYNC_DEFAULTS["rclone_low_level_retries"]
            ),
        ),
        "rclone_transfers": max(
            1, int(getattr(sync, "rclone_transfers", None) or RCLONE_SYNC_DEFAULTS["rclone_transfers"])
        ),
        "rclone_checkers": max(
            1, int(getattr(sync, "rclone_checkers", None) or RCLONE_SYNC_DEFAULTS["rclone_checkers"])
        ),
        "rclone_buffer_size": (
            getattr(sync, "rclone_buffer_size", None) or RCLONE_SYNC_DEFAULTS["rclone_buffer_size"]
        ),
        "rclone_drive_chunk_size": (
            getattr(sync, "rclone_drive_chunk_size", None)
            or RCLONE_SYNC_DEFAULTS["rclone_drive_chunk_size"]
        ),
        "rclone_onedrive_chunk_size": (
            getattr(sync, "rclone_onedrive_chunk_size", None)
            or RCLONE_SYNC_DEFAULTS["rclone_onedrive_chunk_size"]
        ),
        "rclone_tpslimit": (
            getattr(sync, "rclone_tpslimit", None) or RCLONE_SYNC_DEFAULTS["rclone_tpslimit"]
        ),
        "rclone_tpslimit_burst": (
            getattr(sync, "rclone_tpslimit_burst", None)
            or RCLONE_SYNC_DEFAULTS["rclone_tpslimit_burst"]
        ),
    }


def get_telegram_config(db: Session) -> dict:
    return {
        "telegram_enabled": _to_bool(_read(db, "telegram_enabled")),
        "telegram_token": _read(db, "telegram_token"),
        "telegram_chat_id": _read(db, "telegram_chat_id"),
    }


def get_worker_poll_seconds(db: Session) -> int:
    return _to_int(_read(db, "worker_poll_seconds"), int(DEFAULTS["worker_poll_seconds"]))


def get_scheduler_poll_seconds(db: Session) -> int:
    return _to_int(_read(db, "scheduler_poll_seconds"), int(DEFAULTS["scheduler_poll_seconds"]))


def get_sleep_after_429(db: Session) -> int:
    return _to_int(_read(db, "sleep_after_429"), int(DEFAULTS["sleep_after_429"]))


def get_ui_theme(db: Session) -> str:
    value = _read(db, "ui_theme").strip().lower()
    return value if value in {"green", "neutral"} else "green"


def get_all_panel_settings(db: Session) -> dict:
    telegram = get_telegram_config(db)
    return {
        **telegram,
        "worker_poll_seconds": get_worker_poll_seconds(db),
        "scheduler_poll_seconds": get_scheduler_poll_seconds(db),
        "sleep_after_429": get_sleep_after_429(db),
        "ui_theme": get_ui_theme(db),
    }


def upsert_runtime_settings(db: Session, values: dict[str, str]) -> None:
    for key, value in values.items():
        row = db.query(SystemSetting).filter(SystemSetting.key == key).first()
        if row:
            row.value = value
        else:
            db.add(SystemSetting(key=key, value=value))
    db.commit()


def bootstrap_runtime_settings(db: Session) -> None:
    for key, value in DEFAULTS.items():
        if not db.query(SystemSetting).filter(SystemSetting.key == key).first():
            db.add(SystemSetting(key=key, value=value))
    db.commit()
