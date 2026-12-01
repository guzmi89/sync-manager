import time

from sqlalchemy import text
from sqlalchemy.exc import OperationalError, ProgrammingError, SQLAlchemyError

from app.core.database import Base, engine


def _ensure_sync_config_columns() -> None:
    """Añade columnas nuevas si la tabla ya existía."""
    cols = {
        "rotation_enabled": {
            "sqlite": "ALTER TABLE sync_configs ADD COLUMN rotation_enabled BOOLEAN DEFAULT 0",
            "postgres": "ALTER TABLE sync_configs ADD COLUMN IF NOT EXISTS rotation_enabled BOOLEAN DEFAULT FALSE",
        },
        "dest_folder": {
            "sqlite": "ALTER TABLE sync_configs ADD COLUMN dest_folder TEXT DEFAULT ''",
            "postgres": "ALTER TABLE sync_configs ADD COLUMN IF NOT EXISTS dest_folder TEXT DEFAULT ''",
        },
        "quota_gb": {
            "sqlite": "ALTER TABLE sync_configs ADD COLUMN quota_gb INTEGER DEFAULT 720",
            "postgres": "ALTER TABLE sync_configs ADD COLUMN IF NOT EXISTS quota_gb INTEGER DEFAULT 720",
        },
        "sleep_between_accounts": {
            "sqlite": "ALTER TABLE sync_configs ADD COLUMN sleep_between_accounts INTEGER DEFAULT 120",
            "postgres": "ALTER TABLE sync_configs ADD COLUMN IF NOT EXISTS sleep_between_accounts INTEGER DEFAULT 120",
        },
        "concurrent_copies": {
            "sqlite": "ALTER TABLE sync_configs ADD COLUMN concurrent_copies INTEGER DEFAULT 1",
            "postgres": "ALTER TABLE sync_configs ADD COLUMN IF NOT EXISTS concurrent_copies INTEGER DEFAULT 1",
        },
        "rclone_transfers": {
            "sqlite": "ALTER TABLE sync_configs ADD COLUMN rclone_transfers INTEGER DEFAULT 1",
            "postgres": "ALTER TABLE sync_configs ADD COLUMN IF NOT EXISTS rclone_transfers INTEGER DEFAULT 1",
        },
        "rclone_checkers": {
            "sqlite": "ALTER TABLE sync_configs ADD COLUMN rclone_checkers INTEGER DEFAULT 1",
            "postgres": "ALTER TABLE sync_configs ADD COLUMN IF NOT EXISTS rclone_checkers INTEGER DEFAULT 1",
        },
        "rclone_retries": {
            "sqlite": "ALTER TABLE sync_configs ADD COLUMN rclone_retries INTEGER DEFAULT 10",
            "postgres": "ALTER TABLE sync_configs ADD COLUMN IF NOT EXISTS rclone_retries INTEGER DEFAULT 10",
        },
        "rclone_low_level_retries": {
            "sqlite": "ALTER TABLE sync_configs ADD COLUMN rclone_low_level_retries INTEGER DEFAULT 10",
            "postgres": "ALTER TABLE sync_configs ADD COLUMN IF NOT EXISTS rclone_low_level_retries INTEGER DEFAULT 10",
        },
        "rclone_timeout": {
            "sqlite": "ALTER TABLE sync_configs ADD COLUMN rclone_timeout VARCHAR(40) DEFAULT '0'",
            "postgres": "ALTER TABLE sync_configs ADD COLUMN IF NOT EXISTS rclone_timeout VARCHAR(40) DEFAULT '0'",
        },
        "rclone_contimeout": {
            "sqlite": "ALTER TABLE sync_configs ADD COLUMN rclone_contimeout VARCHAR(40) DEFAULT '1m'",
            "postgres": "ALTER TABLE sync_configs ADD COLUMN IF NOT EXISTS rclone_contimeout VARCHAR(40) DEFAULT '1m'",
        },
        "rclone_buffer_size": {
            "sqlite": "ALTER TABLE sync_configs ADD COLUMN rclone_buffer_size VARCHAR(40) DEFAULT '16M'",
            "postgres": "ALTER TABLE sync_configs ADD COLUMN IF NOT EXISTS rclone_buffer_size VARCHAR(40) DEFAULT '16M'",
        },
        "rclone_drive_chunk_size": {
            "sqlite": "ALTER TABLE sync_configs ADD COLUMN rclone_drive_chunk_size VARCHAR(40) DEFAULT '32M'",
            "postgres": "ALTER TABLE sync_configs ADD COLUMN IF NOT EXISTS rclone_drive_chunk_size VARCHAR(40) DEFAULT '32M'",
        },
        "rclone_onedrive_chunk_size": {
            "sqlite": "ALTER TABLE sync_configs ADD COLUMN rclone_onedrive_chunk_size VARCHAR(40) DEFAULT '10M'",
            "postgres": "ALTER TABLE sync_configs ADD COLUMN IF NOT EXISTS rclone_onedrive_chunk_size VARCHAR(40) DEFAULT '10M'",
        },
        "rclone_tpslimit": {
            "sqlite": "ALTER TABLE sync_configs ADD COLUMN rclone_tpslimit VARCHAR(40) DEFAULT '2'",
            "postgres": "ALTER TABLE sync_configs ADD COLUMN IF NOT EXISTS rclone_tpslimit VARCHAR(40) DEFAULT '2'",
        },
        "rclone_tpslimit_burst": {
            "sqlite": "ALTER TABLE sync_configs ADD COLUMN rclone_tpslimit_burst VARCHAR(40) DEFAULT '1'",
            "postgres": "ALTER TABLE sync_configs ADD COLUMN IF NOT EXISTS rclone_tpslimit_burst VARCHAR(40) DEFAULT '1'",
        },
    }
    dialect = engine.dialect.name
    with engine.begin() as conn:
        if dialect == "sqlite":
            existing = {row[1] for row in conn.execute(text("PRAGMA table_info(sync_configs)")).fetchall()}
            for name, stmts in cols.items():
                if name not in existing:
                    conn.execute(text(stmts["sqlite"]))
        else:
            for stmts in cols.values():
                conn.execute(text(stmts["postgres"]))


def ensure_schema(retries: int = 10, delay_seconds: float = 1.5) -> None:
    """Crea tablas con reintentos para evitar carreras al arrancar varios contenedores."""
    last_error: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            Base.metadata.create_all(bind=engine)
            _ensure_sync_config_columns()
            return
        except (OperationalError, ProgrammingError, SQLAlchemyError) as exc:
            last_error = exc
            if attempt >= retries:
                break
            time.sleep(delay_seconds * attempt)
    raise RuntimeError(f"No se pudo inicializar el schema tras {retries} intentos") from last_error
