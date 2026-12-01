import time
from datetime import datetime, timedelta

from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.core.notifier import send_telegram
from app.core.rclone_client import (
    RcloneError,
    copyto,
    deletefile,
    is_rate_limited,
    join_remote,
    lsjson,
)
from app.core.runtime_settings import get_rclone_tunables, get_sleep_after_429, get_telegram_config
from app.db.models import FileEvent, SyncConfig, SyncRun


def get_active_run(db: Session, sync_id: int | None = None) -> SyncRun | None:
    q = db.query(SyncRun).filter(SyncRun.status.in_(["queued", "running"]))
    if sync_id is not None:
        q = q.filter(SyncRun.sync_id == sync_id)
    return q.order_by(SyncRun.created_at.asc()).first()


def get_running_run(db: Session) -> SyncRun | None:
    return (
        db.query(SyncRun)
        .filter(SyncRun.status == "running")
        .order_by(SyncRun.started_at.desc())
        .first()
    )


def recover_interrupted_runs(db: Session) -> int:
    orphaned = db.query(SyncRun).filter(SyncRun.status == "running").all()
    if not orphaned:
        return 0
    now = datetime.utcnow()
    for run in orphaned:
        previous = (run.current_file or "").strip()
        suffix = f" Archivo en curso: {previous}." if previous else ""
        run.status = "interrupted"
        run.message = f"Interrumpida por reinicio del worker/contenedor.{suffix}"
        run.current_file = ""
        run.cancel_requested = False
        run.ended_at = now
        db.add(run)
        db.add(
            FileEvent(
                run_id=run.id,
                path=previous or "-",
                status="interrupted",
                detail="Ejecución huérfana recuperada tras reinicio",
                size=0,
            )
        )
    db.commit()
    return len(orphaned)


def request_cancel_run(db: Session, run_id: int) -> SyncRun | None:
    run = db.query(SyncRun).filter(SyncRun.id == run_id).first()
    if not run:
        return None

    if run.status == "queued":
        run.status = "cancelled"
        run.message = "Cancelada antes de iniciar"
        run.current_file = ""
        run.cancel_requested = False
        run.ended_at = datetime.utcnow()
        db.add(run)
        db.commit()
        db.refresh(run)
        return run

    if run.status == "running":
        if run.cancel_requested:
            run.status = "cancelled"
            run.message = "Cancelada de forma forzada (proceso ya no activo o atascado)"
            run.current_file = ""
            run.cancel_requested = False
            run.ended_at = datetime.utcnow()
            db.add(run)
            db.add(
                FileEvent(
                    run_id=run.id,
                    path="-",
                    status="cancelled",
                    detail="Cancelación forzada por el usuario",
                    size=0,
                )
            )
            db.commit()
            db.refresh(run)
            return run

        run.cancel_requested = True
        run.message = "Cancelación solicitada; se detendrá tras el archivo en curso..."
        db.add(run)
        db.commit()
        db.refresh(run)
        return run

    return run


def enqueue_run(db: Session, *, sync_id: int, trigger: str = "manual") -> SyncRun:
    sync = db.query(SyncConfig).filter(SyncConfig.id == sync_id).first()
    if not sync:
        raise ValueError("Sync no encontrada")

    if trigger == "scheduler":
        active = get_active_run(db, sync_id=sync_id)
        if active:
            return active

    run = SyncRun(
        sync_id=sync.id,
        sync_name=sync.name,
        trigger=trigger,
        status="queued",
        message="Pendiente de ejecución",
        current_file="",
        cancel_requested=False,
    )
    db.add(run)
    db.commit()
    db.refresh(run)
    return run


def enqueue_due_scheduled_runs(db: Session) -> list[SyncRun]:
    """Encola syncs habilitadas con schedule cuyo intervalo ya venció."""
    created: list[SyncRun] = []
    now = datetime.utcnow()
    syncs = (
        db.query(SyncConfig)
        .filter(SyncConfig.enabled.is_(True), SyncConfig.schedule_enabled.is_(True))
        .order_by(SyncConfig.id.asc())
        .all()
    )
    for sync in syncs:
        if get_active_run(db, sync_id=sync.id):
            continue
        last = (
            db.query(SyncRun)
            .filter(SyncRun.sync_id == sync.id)
            .order_by(SyncRun.created_at.desc())
            .first()
        )
        interval = max(5, int(sync.schedule_seconds or 3600))
        if last and last.created_at and (now - last.created_at) < timedelta(seconds=interval):
            continue
        created.append(enqueue_run(db, sync_id=sync.id, trigger="scheduler"))
    return created


def claim_next_run(db: Session) -> SyncRun | None:
    running = db.query(SyncRun).filter(SyncRun.status == "running").first()
    if running:
        return None

    run = (
        db.query(SyncRun)
        .filter(SyncRun.status == "queued")
        .order_by(SyncRun.created_at.asc())
        .first()
    )
    if not run:
        return None
    run.status = "running"
    run.started_at = datetime.utcnow()
    run.message = "Sincronización en progreso"
    run.current_file = ""
    run.cancel_requested = False
    db.commit()
    db.refresh(run)
    return run


def _set_run_progress(
    db: Session, run: SyncRun, *, message: str | None = None, current_file: str | None = None
) -> None:
    if message is not None:
        run.message = message
    if current_file is not None:
        run.current_file = current_file
    db.add(run)
    db.commit()
    db.refresh(run)


def _is_cancel_requested(db: Session, run: SyncRun) -> bool:
    db.refresh(run)
    return bool(run.cancel_requested)


def _sleep_with_cancel(db: Session, run: SyncRun, seconds: int) -> bool:
    remaining = max(0, int(seconds))
    while remaining > 0:
        if _is_cancel_requested(db, run):
            return True
        step = 1 if remaining > 1 else remaining
        time.sleep(step)
        remaining -= step
    return _is_cancel_requested(db, run)


def _record_event(
    db: Session, run_id: int, path: str, status: str, detail: str = "", size: int = 0
) -> None:
    db.add(FileEvent(run_id=run_id, path=path, status=status, detail=detail, size=int(size or 0)))
    db.commit()


def _index_by_path_size(items: list[dict]) -> dict[str, int]:
    index: dict[str, int] = {}
    for item in items:
        path = (item.get("Path") or "").strip()
        if not path:
            continue
        try:
            size = int(item.get("Size") or 0)
        except (TypeError, ValueError):
            size = 0
        index[path] = size
    return index


def _copy_one(
    db: Session,
    run: SyncRun,
    *,
    src: str,
    dst: str,
    rel: str,
    size: int,
    max_retries: int,
    sleep_between: int,
    sleep_429: int,
    rclone_cfg: dict,
    telegram_cfg: dict,
    counters: dict,
) -> bool:
    """Copia un archivo. Devuelve False si hay que abortar por cancelación."""
    _set_run_progress(
        db,
        run,
        message=f"Copiando... (ok={counters['copied']}, err={counters['errors']})",
        current_file=rel,
    )

    success = False
    last_output = ""
    for attempt in range(1, max_retries + 1):
        if _is_cancel_requested(db, run):
            return False
        ok, output = copyto(src, dst, rclone_cfg)
        last_output = output
        if ok:
            success = True
            break
        if is_rate_limited(output):
            _set_run_progress(
                db,
                run,
                message=f"Rate limit 429 — esperando {sleep_429}s...",
                current_file=rel,
            )
            send_telegram(
                f"⚠️ 429 en sync <b>{run.sync_name}</b>\nArchivo: {rel}\nEspero {sleep_429}s",
                telegram_cfg,
            )
            if _sleep_with_cancel(db, run, sleep_429):
                return False
            continue
        time.sleep(min(5, max(1, sleep_between)))

    if success:
        counters["copied"] += 1
        _record_event(db, run.id, rel, "copied", f"{src} → {dst}", size=size)
        send_telegram(f'✅ Copiado en <b>{run.sync_name}</b>: "{rel}"', telegram_cfg)
    else:
        counters["errors"] += 1
        _record_event(db, run.id, rel, "error", last_output[-3000:], size=size)
        send_telegram(f'❌ Error copiando en <b>{run.sync_name}</b>: "{rel}"', telegram_cfg)

    if sleep_between > 0 and _sleep_with_cancel(db, run, sleep_between):
        return False
    return True


def _delete_one(
    db: Session,
    run: SyncRun,
    *,
    remote_path: str,
    rel: str,
    size: int,
    max_retries: int,
    sleep_between: int,
    sleep_429: int,
    rclone_cfg: dict,
    telegram_cfg: dict,
    counters: dict,
) -> bool:
    _set_run_progress(
        db,
        run,
        message=f"Eliminando... (del={counters['deleted']}, err={counters['errors']})",
        current_file=rel,
    )

    success = False
    last_output = ""
    for attempt in range(1, max_retries + 1):
        if _is_cancel_requested(db, run):
            return False
        ok, output = deletefile(remote_path, rclone_cfg)
        last_output = output
        if ok:
            success = True
            break
        if is_rate_limited(output):
            if _sleep_with_cancel(db, run, sleep_429):
                return False
            continue
        time.sleep(min(5, max(1, sleep_between)))

    if success:
        counters["deleted"] += 1
        _record_event(db, run.id, rel, "deleted", f"Eliminado {remote_path}", size=size)
    else:
        counters["errors"] += 1
        _record_event(db, run.id, rel, "error", last_output[-3000:], size=size)
        send_telegram(f'❌ Error borrando en <b>{run.sync_name}</b>: "{rel}"', telegram_cfg)

    if sleep_between > 0 and _sleep_with_cancel(db, run, sleep_between):
        return False
    return True


def _run_mirror(
    db: Session,
    run: SyncRun,
    *,
    source_root: str,
    dest_root: str,
    source_index: dict[str, int],
    dest_index: dict[str, int],
    max_retries: int,
    sleep_between: int,
    sleep_429: int,
    rclone_cfg: dict,
    telegram_cfg: dict,
    counters: dict,
) -> bool:
    """Deja destino = origen (nombre+tamaño). True si terminó sin cancelar."""
    # Copiar / actualizar
    for rel, size in sorted(source_index.items()):
        if _is_cancel_requested(db, run):
            return False
        dest_size = dest_index.get(rel)
        if dest_size is not None and dest_size == size:
            counters["skipped"] += 1
            continue
        src = join_remote(source_root, rel)
        dst = join_remote(dest_root, rel)
        if not _copy_one(
            db,
            run,
            src=src,
            dst=dst,
            rel=rel,
            size=size,
            max_retries=max_retries,
            sleep_between=sleep_between,
            sleep_429=sleep_429,
            rclone_cfg=rclone_cfg,
            telegram_cfg=telegram_cfg,
            counters=counters,
        ):
            return False

    # Borrar extras en destino
    for rel, size in sorted(dest_index.items()):
        if _is_cancel_requested(db, run):
            return False
        if rel in source_index and source_index[rel] == size:
            continue
        if rel in source_index:
            # Existe en origen con otro tamaño: ya se re-copió arriba; no borrar
            continue
        remote = join_remote(dest_root, rel)
        if not _delete_one(
            db,
            run,
            remote_path=remote,
            rel=rel,
            size=size,
            max_retries=max_retries,
            sleep_between=sleep_between,
            sleep_429=sleep_429,
            rclone_cfg=rclone_cfg,
            telegram_cfg=telegram_cfg,
            counters=counters,
        ):
            return False
    return True


def _run_merge(
    db: Session,
    run: SyncRun,
    *,
    path_a: str,
    path_b: str,
    index_a: dict[str, int],
    index_b: dict[str, int],
    clean_b: bool,
    max_retries: int,
    sleep_between: int,
    sleep_429: int,
    rclone_cfg: dict,
    telegram_cfg: dict,
    counters: dict,
) -> bool:
    # Copiar a A lo que está en B y no en A
    for rel, size in sorted(index_b.items()):
        if _is_cancel_requested(db, run):
            return False
        if rel in index_a:
            counters["skipped"] += 1
            continue
        src = join_remote(path_b, rel)
        dst = join_remote(path_a, rel)
        if not _copy_one(
            db,
            run,
            src=src,
            dst=dst,
            rel=rel,
            size=size,
            max_retries=max_retries,
            sleep_between=sleep_between,
            sleep_429=sleep_429,
            rclone_cfg=rclone_cfg,
            telegram_cfg=telegram_cfg,
            counters=counters,
        ):
            return False
        index_a[rel] = size

    if not clean_b:
        return True

    _set_run_progress(db, run, message="Limpiando B (coincidencias con A)...", current_file="")
    # Re-listar A tras fusiones para no depender solo del índice en memoria ante fallos parciales
    try:
        fresh_a = _index_by_path_size(lsjson(path_a))
    except RcloneError:
        fresh_a = index_a

    for rel, size_b in sorted(index_b.items()):
        if _is_cancel_requested(db, run):
            return False
        size_a = fresh_a.get(rel)
        if size_a is None or size_a != size_b:
            continue
        remote = join_remote(path_b, rel)
        if not _delete_one(
            db,
            run,
            remote_path=remote,
            rel=rel,
            size=size_b,
            max_retries=max_retries,
            sleep_between=sleep_between,
            sleep_429=sleep_429,
            rclone_cfg=rclone_cfg,
            telegram_cfg=telegram_cfg,
            counters=counters,
        ):
            return False
    return True


def run_sync(db: Session, run: SyncRun) -> SyncRun:
    counters = {"copied": 0, "deleted": 0, "skipped": 0, "errors": 0}
    cancelled = False

    try:
        sync = db.query(SyncConfig).filter(SyncConfig.id == run.sync_id).first()
        if not sync:
            run.status = "error"
            run.message = "SyncConfig no encontrada"
            run.current_file = ""
            run.cancel_requested = False
            return run

        rclone_cfg = get_rclone_tunables(db)
        telegram_cfg = get_telegram_config(db)
        sleep_429 = get_sleep_after_429(db)
        max_retries = max(1, int(sync.max_retries or 3))
        sleep_between = max(0, int(sync.sleep_between_files or 0))

        _set_run_progress(db, run, message="Listando carpeta A...", current_file="")
        if _is_cancel_requested(db, run):
            cancelled = True
        else:
            items_a = lsjson(sync.path_a)
            _set_run_progress(db, run, message="Listando carpeta B...", current_file="")
            if _is_cancel_requested(db, run):
                cancelled = True
            else:
                items_b = lsjson(sync.path_b)
                index_a = _index_by_path_size(items_a)
                index_b = _index_by_path_size(items_b)

                send_telegram(
                    (
                        f"▶️ Sync <b>{sync.name}</b> ({sync.mode})"
                        f"\nA: {sync.path_a}"
                        f"\nB: {sync.path_b}"
                        f"\nArchivos A={len(index_a)} B={len(index_b)}"
                    ),
                    telegram_cfg,
                )

                if sync.mode == "merge":
                    ok = _run_merge(
                        db,
                        run,
                        path_a=sync.path_a,
                        path_b=sync.path_b,
                        index_a=index_a,
                        index_b=index_b,
                        clean_b=bool(sync.clean_b),
                        max_retries=max_retries,
                        sleep_between=sleep_between,
                        sleep_429=sleep_429,
                        rclone_cfg=rclone_cfg,
                        telegram_cfg=telegram_cfg,
                        counters=counters,
                    )
                    cancelled = not ok and _is_cancel_requested(db, run)
                else:
                    # sync espejo
                    if sync.invert:
                        source_root, dest_root = sync.path_b, sync.path_a
                        source_index, dest_index = index_b, index_a
                    else:
                        source_root, dest_root = sync.path_a, sync.path_b
                        source_index, dest_index = index_a, index_b
                    ok = _run_mirror(
                        db,
                        run,
                        source_root=source_root,
                        dest_root=dest_root,
                        source_index=source_index,
                        dest_index=dest_index,
                        max_retries=max_retries,
                        sleep_between=sleep_between,
                        sleep_429=sleep_429,
                        rclone_cfg=rclone_cfg,
                        telegram_cfg=telegram_cfg,
                        counters=counters,
                    )
                    cancelled = not ok and _is_cancel_requested(db, run)

        summary = (
            f"copiados={counters['copied']}, eliminados={counters['deleted']}, "
            f"omitidos={counters['skipped']}, errores={counters['errors']}"
        )
        if cancelled or _is_cancel_requested(db, run):
            run.status = "cancelled"
            run.message = f"Cancelada por el usuario. {summary}"
            _record_event(db, run.id, "-", "cancelled", "Ejecución cancelada")
            send_telegram(f"🛑 Sync <b>{run.sync_name}</b> cancelada\n{summary}", telegram_cfg)
        else:
            run.status = "ok" if counters["errors"] == 0 else "error"
            run.message = summary
            send_telegram(f"🏁 Sync <b>{run.sync_name}</b> finalizada\n{summary}", telegram_cfg)
        run.current_file = ""
        run.cancel_requested = False
    except RcloneError as exc:
        db.rollback()
        run.status = "error"
        run.message = f"Error de rclone: {exc}"
        run.current_file = ""
        run.cancel_requested = False
    except Exception as exc:  # noqa: BLE001
        db.rollback()
        run.status = "error"
        run.message = f"Error inesperado: {exc}"
        run.current_file = ""
        run.cancel_requested = False
    finally:
        try:
            run.ended_at = datetime.utcnow()
            run.current_file = ""
            db.add(run)
            db.commit()
            db.refresh(run)
        except SQLAlchemyError:
            db.rollback()
            try:
                db.add(run)
                db.commit()
            except SQLAlchemyError:
                db.rollback()

    return run
