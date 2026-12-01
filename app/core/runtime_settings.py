from sqlalchemy.orm import Session

from app.db.models import SystemSetting

# Ajustes globales del panel (las syncs concretas viven en sync_configs).
DEFAULTS: dict[str, str] = {
    "worker_poll_seconds": "10",
    "scheduler_poll_seconds": "60",
    "ui_theme": "green",
    "telegram_enabled": "false",
    "telegram_token": "",
    "telegram_chat_id": "",
    "sleep_after_429": "900",
    "rclone_timeout": "0",
    "rclone_contimeout": "1m",
    "rclone_retries": "10",
    "rclone_low_level_retries": "10",
    "rclone_transfers": "1",
    "rclone_checkers": "1",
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


def get_rclone_tunables(db: Session) -> dict:
    return {
        "rclone_timeout": _read(db, "rclone_timeout"),
        "rclone_contimeout": _read(db, "rclone_contimeout"),
        "rclone_retries": _to_int(_read(db, "rclone_retries"), int(DEFAULTS["rclone_retries"])),
        "rclone_low_level_retries": _to_int(
            _read(db, "rclone_low_level_retries"),
            int(DEFAULTS["rclone_low_level_retries"]),
        ),
        "rclone_transfers": _to_int(_read(db, "rclone_transfers"), int(DEFAULTS["rclone_transfers"])),
        "rclone_checkers": _to_int(_read(db, "rclone_checkers"), int(DEFAULTS["rclone_checkers"])),
        "rclone_buffer_size": _read(db, "rclone_buffer_size"),
        "rclone_drive_chunk_size": _read(db, "rclone_drive_chunk_size"),
        "rclone_onedrive_chunk_size": _read(db, "rclone_onedrive_chunk_size"),
        "rclone_tpslimit": _read(db, "rclone_tpslimit"),
        "rclone_tpslimit_burst": _read(db, "rclone_tpslimit_burst"),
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
    rclone = get_rclone_tunables(db)
    telegram = get_telegram_config(db)
    return {
        **rclone,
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
