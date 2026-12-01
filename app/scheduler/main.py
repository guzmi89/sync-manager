import time

import requests
from sqlalchemy.exc import OperationalError, ProgrammingError

from app.core.config import settings
from app.core.database import SessionLocal
from app.core.runtime_settings import get_scheduler_poll_seconds
from app.core.service_wait import wait_for_api


def enqueue_scheduler_runs() -> None:
    try:
        requests.post(
            f"{settings.api_base_url.rstrip('/')}/api/runs/trigger",
            json={"trigger": "scheduler"},
            headers={"x-scheduler-token": settings.scheduler_token},
            timeout=30,
        )
    except requests.RequestException:
        return


def main() -> None:
    wait_for_api()
    while True:
        poll_seconds = 60
        db = SessionLocal()
        try:
            poll_seconds = get_scheduler_poll_seconds(db)
        except (ProgrammingError, OperationalError):
            db.rollback()
            poll_seconds = 5
        finally:
            db.close()
        enqueue_scheduler_runs()
        time.sleep(max(5, poll_seconds))


if __name__ == "__main__":
    main()
