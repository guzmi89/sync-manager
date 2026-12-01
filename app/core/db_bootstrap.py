import time

from sqlalchemy.exc import OperationalError, ProgrammingError, SQLAlchemyError

from app.core.database import Base, engine


def ensure_schema(retries: int = 10, delay_seconds: float = 1.5) -> None:
    """Crea tablas con reintentos para evitar carreras al arrancar varios contenedores."""
    last_error: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            Base.metadata.create_all(bind=engine)
            return
        except (OperationalError, ProgrammingError, SQLAlchemyError) as exc:
            last_error = exc
            if attempt >= retries:
                break
            time.sleep(delay_seconds * attempt)
    raise RuntimeError(f"No se pudo inicializar el schema tras {retries} intentos") from last_error
