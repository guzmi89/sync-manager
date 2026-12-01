import time

from sqlalchemy.exc import SQLAlchemyError

from app.core.database import SessionLocal
from app.core.retention import purge_old_history
from app.core.runtime_settings import get_worker_poll_seconds
from app.core.service_wait import wait_for_api
from app.core.sync_service import claim_next_run, recover_interrupted_runs, run_sync

_PURGE_EVERY_LOOPS = 30


def main() -> None:
    wait_for_api()
    db = SessionLocal()
    try:
        recover_interrupted_runs(db)
    finally:
        db.close()

    loops = 0
    while True:
        db = SessionLocal()
        poll_seconds = 10
        try:
            run = claim_next_run(db)
            if run:
                run_sync(db, run)
            poll_seconds = get_worker_poll_seconds(db)
            loops += 1
            if loops >= _PURGE_EVERY_LOOPS:
                purge_old_history(db)
                loops = 0
        except SQLAlchemyError:
            db.rollback()
            poll_seconds = 5
        finally:
            db.close()
        time.sleep(poll_seconds)


if __name__ == "__main__":
    main()
