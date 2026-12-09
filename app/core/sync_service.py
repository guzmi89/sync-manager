from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from threading import Lock as ThreadLock

from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.core.notifier import send_telegram
from app.core.rclone_client import (
    RcloneError,
    copyto,
    deletefile,
    is_quota_exceeded,
    is_rate_limited,
    join_remote,
    lsjson,
    remote_file_size,
)
from app.core.rotation import DestRotator, resolve_roots
from app.core.runtime_settings import get_sleep_after_429, get_telegram_config, tunables_from_sync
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

    active = get_active_run(db, sync_id=sync_id)
    if active:
        if trigger == "scheduler":
            return active
        raise ValueError("Ya hay una ejecución en cola o en curso")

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
    dest_root: str,
    rel: str,
    size: int,
    max_retries: int,
    sleep_between: int,
    sleep_429: int,
    rclone_cfg: dict,
    telegram_cfg: dict,
    counters: dict,
    rotator: DestRotator | None = None,
    db_lock: ThreadLock | None = None,
) -> bool:
    """Copia un archivo. Devuelve False si hay que abortar (cancel o sin cuentas)."""
    lock = db_lock or threading.Lock()
    previous_acc = rotator.current if rotator and rotator.enabled else None

    while True:
        with lock:
            if _is_cancel_requested(db, run):
                return False

        acc = None
        if rotator and rotator.enabled:
            acc = rotator.pick_for_size(size)
            if not acc:
                with lock:
                    counters["errors"] += 1
                    _record_event(
                        db,
                        run.id,
                        rel,
                        "error",
                        "Todas las cuentas destino están al tope de cuota",
                        size=size,
                    )
                send_telegram(
                    f"❌ Sync <b>{run.sync_name}</b>: sin cuentas disponibles para '{rel}'",
                    telegram_cfg,
                )
                return False
            if rotator.switched(previous_acc, acc):
                with lock:
                    _set_run_progress(
                        db,
                        run,
                        message=f"Cambio de cuenta → {acc.remote_name}",
                        current_file=rel,
                    )
                send_telegram(
                    (
                        f"🔄 Rotación en <b>{run.sync_name}</b>\n"
                        f"Nueva cuenta: {acc.remote_name}\n"
                        f"Usado: {acc.bytes_uploaded / (1024**3):.2f} GiB / "
                        f"{rotator.quota_bytes / (1024**3):.0f} GiB"
                    ),
                    telegram_cfg,
                )
                if rotator.sleep_between_accounts > 0:
                    with lock:
                        cancelled = _sleep_with_cancel(db, run, rotator.sleep_between_accounts)
                    if cancelled:
                        return False
            rotator.current = acc
            previous_acc = acc
            rotator.note_account_start(acc)
            dest_root_eff = rotator.root_for_account(acc)
        else:
            dest_root_eff = dest_root

        dst = join_remote(dest_root_eff, rel)
        account_label = acc.remote_name if acc else dest_root_eff

        base_msg = (
            f"Copiando via {account_label}... "
            f"(ok={counters['copied']}, err={counters['errors']})"
        )
        with lock:
            _set_run_progress(db, run, message=base_msg, current_file=rel)

        success = False
        last_output = ""
        last_speed: str | None = None
        quota_hit = False
        for _attempt in range(1, max_retries + 1):
            with lock:
                if _is_cancel_requested(db, run):
                    return False

            def _on_progress(speed: str, _label=account_label, _base=base_msg) -> None:
                with lock:
                    _set_run_progress(
                        db,
                        run,
                        message=f"{_base} · {speed}",
                        current_file=rel,
                    )

            def _should_cancel() -> bool:
                with lock:
                    return _is_cancel_requested(db, run)

            ok, output, speed = copyto(
                src,
                dst,
                rclone_cfg,
                on_progress=_on_progress,
                should_cancel=_should_cancel,
                size_hint=size,
            )
            last_output = output
            last_speed = speed
            if _should_cancel():
                return False
            if ok:
                success = True
                break
            if is_quota_exceeded(output):
                quota_hit = True
                break
            if is_rate_limited(output):
                with lock:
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
                with lock:
                    cancelled = _sleep_with_cancel(db, run, sleep_429)
                if cancelled:
                    return False
                continue
            time.sleep(min(5, max(1, sleep_between)))

        if success:
            if rotator and rotator.enabled and acc is not None:
                rotator.record_upload(acc, size)
            speed_part = f" · {last_speed}" if last_speed else ""
            with lock:
                counters["copied"] += 1
                _record_event(
                    db,
                    run.id,
                    rel,
                    "copied",
                    f"{src} → {dst}{speed_part}",
                    size=size,
                )
            send_telegram(
                (
                    f'✅ Copiado en <b>{run.sync_name}</b> [{account_label}]: "{rel}"'
                    + (f"\n{last_speed}" if last_speed else "")
                ),
                telegram_cfg,
            )
            if sleep_between > 0:
                with lock:
                    cancelled = _sleep_with_cancel(db, run, sleep_between)
                if cancelled:
                    return False
            return True

        if quota_hit and rotator and rotator.enabled and acc is not None:
            rotator.mark_exhausted(acc)
            with lock:
                _record_event(
                    db,
                    run.id,
                    rel,
                    "quota",
                    f"Cuota en {acc.remote_name}; rotando. {last_output[-500:]}",
                    size=size,
                )
            send_telegram(
                f"⚠️ Cuota en <b>{acc.remote_name}</b> — salto a siguiente cuenta",
                telegram_cfg,
            )
            continue

        with lock:
            counters["errors"] += 1
            _record_event(db, run.id, rel, "error", last_output[-3000:], size=size)
        send_telegram(f'❌ Error copiando en <b>{run.sync_name}</b>: "{rel}"', telegram_cfg)
        if sleep_between > 0:
            with lock:
                cancelled = _sleep_with_cancel(db, run, sleep_between)
            if cancelled:
                return False
        return True


def _copy_pending(
    db: Session,
    run: SyncRun,
    *,
    pending: list[tuple[str, int]],
    source_root: str,
    dest_root: str,
    max_retries: int,
    sleep_between: int,
    sleep_429: int,
    rclone_cfg: dict,
    telegram_cfg: dict,
    counters: dict,
    rotator: DestRotator | None,
    concurrent: int,
) -> bool:
    """Copia la lista pendiente, en paralelo si concurrent > 1."""
    if not pending:
        return True
    workers = max(1, min(16, int(concurrent or 1)))

    if workers == 1:
        for rel, size in pending:
            src = join_remote(source_root, rel)
            if not _copy_one(
                db,
                run,
                src=src,
                dest_root=dest_root,
                rel=rel,
                size=size,
                max_retries=max_retries,
                sleep_between=sleep_between,
                sleep_429=sleep_429,
                rclone_cfg=rclone_cfg,
                telegram_cfg=telegram_cfg,
                counters=counters,
                rotator=rotator,
            ):
                return False
        return True

    db_lock = threading.Lock()
    stop = threading.Event()

    def job(rel: str, size: int) -> bool:
        if stop.is_set():
            return False
        src = join_remote(source_root, rel)
        ok = _copy_one(
            db,
            run,
            src=src,
            dest_root=dest_root,
            rel=rel,
            size=size,
            max_retries=max_retries,
            sleep_between=sleep_between,
            sleep_429=sleep_429,
            rclone_cfg=rclone_cfg,
            telegram_cfg=telegram_cfg,
            counters=counters,
            rotator=rotator,
            db_lock=db_lock,
        )
        if not ok:
            stop.set()
        return ok

    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(job, rel, size) for rel, size in pending]
        results = [f.result() for f in as_completed(futures)]
    return all(results) and not stop.is_set()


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
    for _attempt in range(1, max_retries + 1):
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
    rotator: DestRotator | None = None,
    concurrent: int = 1,
) -> bool:
    pending: list[tuple[str, int]] = []
    for rel, size in sorted(source_index.items()):
        dest_size = dest_index.get(rel)
        if dest_size is not None and dest_size == size:
            counters["skipped"] += 1
            continue
        pending.append((rel, size))

    if not _copy_pending(
        db,
        run,
        pending=pending,
        source_root=source_root,
        dest_root=dest_root,
        max_retries=max_retries,
        sleep_between=sleep_between,
        sleep_429=sleep_429,
        rclone_cfg=rclone_cfg,
        telegram_cfg=telegram_cfg,
        counters=counters,
        rotator=rotator,
        concurrent=concurrent,
    ):
        return False

    # Deletes sobre carpeta compartida (cualquier cuenta canónica vale)
    for rel, size in sorted(dest_index.items()):
        if _is_cancel_requested(db, run):
            return False
        if rel in source_index and source_index[rel] == size:
            continue
        if rel in source_index:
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
    rotator: DestRotator | None = None,
    concurrent: int = 1,
) -> bool:
    pending: list[tuple[str, int]] = []
    for rel, size in sorted(index_b.items()):
        if rel in index_a:
            counters["skipped"] += 1
            continue
        pending.append((rel, size))

    if not _copy_pending(
        db,
        run,
        pending=pending,
        source_root=path_b,
        dest_root=path_a,
        max_retries=max_retries,
        sleep_between=sleep_between,
        sleep_429=sleep_429,
        rclone_cfg=rclone_cfg,
        telegram_cfg=telegram_cfg,
        counters=counters,
        rotator=rotator,
        concurrent=concurrent,
    ):
        return False
    for rel, size in pending:
        index_a[rel] = size

    if not clean_b:
        return True

    _set_run_progress(db, run, message="Verificando A antes de limpiar B...", current_file="")
    # Nunca confiar en el log de copia: hace falta un listado fresco de A.
    try:
        fresh_a: dict[str, int] = {}
        if rotator and rotator.enabled:
            for acc in rotator.accounts:
                root = rotator.root_for_account(acc)
                for path, size in _index_by_path_size(lsjson(root)).items():
                    fresh_a[path] = size
        else:
            fresh_a = _index_by_path_size(lsjson(path_a))
    except RcloneError as exc:
        detail = f"Limpieza B abortada: no se pudo listar A para verificar ({exc})"
        _set_run_progress(db, run, message=detail, current_file="")
        _record_event(db, run.id, "", "error", detail)
        counters["errors"] += 1
        return False

    _set_run_progress(db, run, message="Limpiando B (solo tras verificar path+tamaño en A)...", current_file="")
    for rel, size_b in sorted(index_b.items()):
        if _is_cancel_requested(db, run):
            return False
        size_listed = fresh_a.get(rel)
        if size_listed is None or size_listed != size_b:
            continue

        # Comprobación en vivo justo antes de borrar: mismo path relativo y mismo tamaño.
        live_size = _live_size_on_a(rel, path_a=path_a, rotator=rotator)
        if live_size is None or live_size != size_b:
            _record_event(
                db,
                run.id,
                rel,
                "skipped",
                "No se borra en B: verificación en vivo en A falló o el tamaño no coincide",
                size=size_b,
            )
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


def _live_size_on_a(
    rel: str,
    *,
    path_a: str,
    rotator: DestRotator | None,
) -> int | None:
    """Tamaño actual en A (o en cualquier cuenta del pool de rotación)."""
    if rotator and rotator.enabled:
        for acc in rotator.accounts:
            size = remote_file_size(join_remote(rotator.root_for_account(acc), rel))
            if size is not None:
                return size
        return None
    return remote_file_size(join_remote(path_a, rel))


def run_sync(db: Session, run: SyncRun) -> SyncRun:
    counters = {"copied": 0, "deleted": 0, "skipped": 0, "errors": 0}
    cancelled = False
    telegram_cfg: dict = {}

    try:
        sync = db.query(SyncConfig).filter(SyncConfig.id == run.sync_id).first()
        if not sync:
            run.status = "error"
            run.message = "SyncConfig no encontrada"
            run.current_file = ""
            run.cancel_requested = False
            return run

        # Cargar cuentas de rotación
        _ = sync.dest_accounts

        rclone_cfg = tunables_from_sync(sync)
        telegram_cfg = get_telegram_config(db)
        sleep_429 = get_sleep_after_429(db)
        max_retries = max(1, int(sync.max_retries or 3))
        sleep_between = max(0, int(sync.sleep_between_files or 0))
        concurrent = 1  # un solo proceso rclone por sync/tarea
        rotator = DestRotator(db, sync, run_id=run.id)

        if sync.rotation_enabled and not rotator.accounts:
            run.status = "error"
            run.message = "Rotación activada pero no hay cuentas destino configuradas"
            run.current_file = ""
            run.cancel_requested = False
            return run

        source_root, dest_root = resolve_roots(sync)

        _set_run_progress(db, run, message="Listando origen...", current_file="")
        if _is_cancel_requested(db, run):
            cancelled = True
        elif sync.mode == "merge":
            items_b = lsjson(sync.path_b)
            _set_run_progress(db, run, message="Listando destino A...", current_file="")
            if _is_cancel_requested(db, run):
                cancelled = True
            else:
                items_a = lsjson(dest_root)
                index_a = _index_by_path_size(items_a)
                index_b = _index_by_path_size(items_b)
                send_telegram(
                    (
                        f"▶️ Sync <b>{sync.name}</b> (merge)"
                        f"\nB→A | Destino: {dest_root}"
                        f"\nRotación: {'sí (' + str(len(rotator.accounts)) + ')' if rotator.enabled else 'no'}"
                    ),
                    telegram_cfg,
                )
                ok = _run_merge(
                    db,
                    run,
                    path_a=dest_root,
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
                    rotator=rotator if rotator.enabled else None,
                    concurrent=concurrent,
                )
                cancelled = not ok and _is_cancel_requested(db, run)
        else:
            items_src = lsjson(source_root)
            _set_run_progress(db, run, message="Listando destino...", current_file="")
            if _is_cancel_requested(db, run):
                cancelled = True
            else:
                items_dst = lsjson(dest_root)
                source_index = _index_by_path_size(items_src)
                dest_index = _index_by_path_size(items_dst)
                send_telegram(
                    (
                        f"▶️ Sync <b>{sync.name}</b> (sync)"
                        f"\n{source_root} → {dest_root}"
                        f"\nRotación: {'sí (' + str(len(rotator.accounts)) + ')' if rotator.enabled else 'no'}"
                        f"\nParalelo: {concurrent}"
                    ),
                    telegram_cfg,
                )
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
                    rotator=rotator if rotator.enabled else None,
                    concurrent=concurrent,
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
