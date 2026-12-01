import time

from sqlalchemy import text
from sqlalchemy.exc import OperationalError, ProgrammingError, SQLAlchemyError

from app.core.database import Base, engine


def _ensure_sync_config_columns() -> None:
    """Añade columnas nuevas de rotación si la tabla ya existía."""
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
