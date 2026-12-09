from datetime import datetime
from pathlib import Path

from fastapi import Depends, FastAPI, Form, Header, HTTPException, Query, Request
from fastapi.responses import FileResponse, HTMLResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from sqlalchemy import func
from sqlalchemy.orm import Session, joinedload
from starlette.middleware.sessions import SessionMiddleware

from app.core.config import settings
from app.core.database import SessionLocal, get_db
from app.core.db_bootstrap import ensure_schema
from app.core.notifier import send_telegram
from app.core.cloud_icons import icon_for_remote
from app.core.rclone_client import list_remote_types, list_remotes, remote_root, split_remote_path, test_remote
from app.core.retention import available_day_options, day_bounds_utc, parse_selected_day, purge_old_history
from app.core.rotation import parse_remote_list, replace_dest_accounts, reset_quota_counters
from app.core.runtime_settings import (
    bootstrap_runtime_settings,
    get_all_panel_settings,
    get_ui_theme,
    upsert_runtime_settings,
)
from app.core.sync_service import (
    enqueue_due_scheduled_runs,
    enqueue_run,
    get_running_run,
    recover_interrupted_runs,
    request_cancel_run,
)
from app.db.models import FileEvent, SyncConfig, SyncRun, SyncRunAccountUsage
from app.db.schemas import RunCreate, RunOut, SyncConfigCreate, SyncConfigOut, SyncConfigUpdate

STATIC_DIR = Path(__file__).resolve().parent.parent / "ui" / "static"
FAVICON_PATH = STATIC_DIR / "favicon.svg"
_GIB = 1024**3


def _sum_copied_bytes(db: Session, run_id: int) -> int:
    total = (
        db.query(func.coalesce(func.sum(FileEvent.size), 0))
        .filter(FileEvent.run_id == run_id, FileEvent.status == "copied")
        .scalar()
    )
    return int(total or 0)


def _format_gb(num_bytes: int) -> str:
    return f"{(int(num_bytes or 0) / _GIB):.2f} GB"


def _format_dt(value: datetime | None) -> str:
    if not value:
        return "—"
    return value.strftime("%Y-%m-%d %H:%M") + " UTC"


def _event_history_rows(events: list[FileEvent]) -> list[dict]:
    rows: list[dict] = []
    for e in events:
        run = e.run
        rows.append(
            {
                "event": e,
                "created_label": _format_dt(e.created_at),
                "sync_name": (run.sync_name if run and run.sync_name else "—"),
                "run_id": e.run_id,
            }
        )
    return rows


app = FastAPI(title=settings.app_name)
app.add_middleware(
    SessionMiddleware,
    secret_key=settings.session_secret_key,
    session_cookie="sync_manager_session",
    same_site="lax",
    https_only=False,
)
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")
templates = Jinja2Templates(directory="app/ui/templates")


@app.get("/favicon.ico", include_in_schema=False)
def favicon() -> FileResponse:
    return FileResponse(FAVICON_PATH, media_type="image/svg+xml")


@app.on_event("startup")
def startup() -> None:
    ensure_schema()
    db = SessionLocal()
    try:
        bootstrap_runtime_settings(db)
        recover_interrupted_runs(db)
        purge_old_history(db)
    finally:
        db.close()


def _require_auth(request: Request) -> None:
    if request.session.get("is_admin"):
        return
    raise HTTPException(status_code=401, detail="Not authenticated")


def _require_auth_ui(request: Request) -> bool:
    return bool(request.session.get("is_admin"))


def _base_ui_context(request: Request, db: Session | None = None) -> dict:
    ui_theme = "green"
    if db is not None:
        ui_theme = get_ui_theme(db)
    return {
        "admin_username": request.session.get("admin_username", "admin"),
        "ui_theme": ui_theme,
        "theme_is_green": ui_theme == "green",
        "app_name": settings.app_name,
    }


def _parse_sync_form(
    *,
    name: str,
    path_a: str,
    path_b: str,
    mode: str,
    invert: str | None,
    clean_b: str | None,
    enabled: str | None,
    schedule_enabled: str | None,
    schedule_seconds: int,
    rotation_enabled: str | None = None,
    dest_folder: str = "",
    quota_gb: int = 720,
    sleep_between_accounts: int = 120,
    dest_remotes: str = "",
    rclone_transfers: int = 1,
    rclone_checkers: int = 1,
    rclone_retries: int = 10,
    rclone_low_level_retries: int = 10,
    rclone_timeout: str = "0",
    rclone_contimeout: str = "1m",
    rclone_buffer_size: str = "16M",
    rclone_drive_chunk_size: str = "32M",
    rclone_onedrive_chunk_size: str = "10M",
    rclone_tpslimit: str = "2",
    rclone_tpslimit_burst: str = "1",
) -> dict:
    cleaned_mode = (mode or "sync").strip().lower()
    if cleaned_mode not in {"sync", "merge"}:
        cleaned_mode = "sync"
    rotation = rotation_enabled == "on"
    remotes = parse_remote_list(dest_remotes) if rotation else []
    return {
        "name": name.strip(),
        "path_a": path_a.strip(),
        "path_b": path_b.strip(),
        "mode": cleaned_mode,
        "invert": invert == "on" and cleaned_mode == "sync",
        "clean_b": clean_b == "on" and cleaned_mode == "merge",
        "enabled": enabled == "on",
        "schedule_enabled": schedule_enabled == "on",
        "schedule_seconds": max(5, int(schedule_seconds)),
        # Un solo proceso rclone por fichero; ritmo fijo (sin UI).
        "sleep_between_files": 8,
        "max_retries": 3,
        "concurrent_copies": 1,
        "rotation_enabled": rotation,
        "dest_folder": dest_folder.strip().lstrip("/"),
        "quota_gb": max(1, int(quota_gb or 720)),
        "sleep_between_accounts": max(0, int(sleep_between_accounts or 0)),
        "dest_remotes": remotes,
        "rclone_transfers": max(1, int(rclone_transfers or 1)),
        "rclone_checkers": max(1, int(rclone_checkers or 1)),
        "rclone_retries": max(1, int(rclone_retries or 10)),
        "rclone_low_level_retries": max(1, int(rclone_low_level_retries or 10)),
        "rclone_timeout": (rclone_timeout or "0").strip() or "0",
        "rclone_contimeout": (rclone_contimeout or "1m").strip() or "1m",
        "rclone_buffer_size": (rclone_buffer_size or "16M").strip() or "16M",
        "rclone_drive_chunk_size": (rclone_drive_chunk_size or "32M").strip() or "32M",
        "rclone_onedrive_chunk_size": (rclone_onedrive_chunk_size or "10M").strip() or "10M",
        "rclone_tpslimit": (rclone_tpslimit or "2").strip() or "2",
        "rclone_tpslimit_burst": (rclone_tpslimit_burst or "1").strip() or "1",
    }


def _validate_sync_data(data: dict) -> str | None:
    if not data["name"]:
        return "El nombre es obligatorio."
    if data["rotation_enabled"]:
        if not data["dest_remotes"]:
            return "Con rotación debes indicar al menos un remote destino (ej. cuenta01)."
        side = "a" if (data["mode"] == "merge" or data["invert"]) else "b"
        if side == "b" and not data["path_a"]:
            return "Indica la carpeta origen (A)."
        if side == "a" and not data["path_b"]:
            return "Indica la carpeta origen de lectura (B)."
    else:
        if not data["path_a"] or not data["path_b"]:
            return "Nombre, A y B son obligatorios."
    return None


def _apply_sync_data(db: Session, sync: SyncConfig, data: dict) -> None:
    remotes = data.pop("dest_remotes", [])
    for key, value in data.items():
        setattr(sync, key, value)
    if data.get("rotation_enabled"):
        replace_dest_accounts(db, sync, remotes)
    else:
        sync.dest_accounts.clear()
        sync.dest_folder = ""


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}


@app.get("/api/status")
def api_status(request: Request, db: Session = Depends(get_db)) -> dict:
    _require_auth(request)
    return {
        "app_name": settings.app_name,
        "syncs_total": db.query(SyncConfig).count(),
        "syncs_enabled": db.query(SyncConfig).filter(SyncConfig.enabled.is_(True)).count(),
        "runs_total": db.query(SyncRun).count(),
        "runs_queued": db.query(SyncRun).filter(SyncRun.status == "queued").count(),
        "runs_running": db.query(SyncRun).filter(SyncRun.status == "running").count(),
        "ui_theme": get_ui_theme(db),
    }


@app.get("/api/syncs", response_model=list[SyncConfigOut])
def api_list_syncs(request: Request, db: Session = Depends(get_db)) -> list[SyncConfig]:
    _require_auth(request)
    return db.query(SyncConfig).order_by(SyncConfig.name.asc()).all()


@app.post("/api/syncs", response_model=SyncConfigOut)
def api_create_sync(
    payload: SyncConfigCreate, request: Request, db: Session = Depends(get_db)
) -> SyncConfig:
    _require_auth(request)
    if db.query(SyncConfig).filter(SyncConfig.name == payload.name.strip()).first():
        raise HTTPException(status_code=409, detail="Ya existe una sync con ese nombre")
    data = payload.model_dump()
    remotes = data.pop("dest_remotes", []) or []
    sync = SyncConfig(**{k: v for k, v in data.items()})
    sync.name = sync.name.strip()
    sync.path_a = (sync.path_a or "").strip()
    sync.path_b = (sync.path_b or "").strip()
    if sync.rotation_enabled:
        replace_dest_accounts(db, sync, remotes)
    db.add(sync)
    db.commit()
    db.refresh(sync)
    return sync


@app.put("/api/syncs/{sync_id}", response_model=SyncConfigOut)
def api_update_sync(
    sync_id: int, payload: SyncConfigUpdate, request: Request, db: Session = Depends(get_db)
) -> SyncConfig:
    _require_auth(request)
    sync = db.query(SyncConfig).filter(SyncConfig.id == sync_id).first()
    if not sync:
        raise HTTPException(status_code=404, detail="Sync no encontrada")
    dup = (
        db.query(SyncConfig)
        .filter(SyncConfig.name == payload.name.strip(), SyncConfig.id != sync_id)
        .first()
    )
    if dup:
        raise HTTPException(status_code=409, detail="Ya existe una sync con ese nombre")
    data = payload.model_dump()
    remotes = data.pop("dest_remotes", []) or []
    prev_bytes = {a.remote_name: a.bytes_uploaded for a in sync.dest_accounts}
    for key, value in data.items():
        setattr(sync, key, value.strip() if isinstance(value, str) else value)
    if sync.rotation_enabled:
        replace_dest_accounts(db, sync, remotes)
        for acc in sync.dest_accounts:
            if acc.remote_name in prev_bytes:
                acc.bytes_uploaded = prev_bytes[acc.remote_name]
    else:
        sync.dest_accounts.clear()
        sync.dest_folder = ""
    db.commit()
    db.refresh(sync)
    return sync


@app.delete("/api/syncs/{sync_id}")
def api_delete_sync(sync_id: int, request: Request, db: Session = Depends(get_db)) -> dict:
    _require_auth(request)
    sync = db.query(SyncConfig).filter(SyncConfig.id == sync_id).first()
    if not sync:
        raise HTTPException(status_code=404, detail="Sync no encontrada")
    running = get_running_run(db)
    if running and running.sync_id == sync_id:
        raise HTTPException(status_code=409, detail="No se puede borrar una sync en ejecución")
    db.delete(sync)
    db.commit()
    return {"deleted": True}


@app.post("/api/runs/trigger", response_model=list[RunOut])
def trigger_run(
    payload: RunCreate,
    request: Request,
    db: Session = Depends(get_db),
    x_scheduler_token: str | None = Header(default=None),
) -> list[SyncRun]:
    if payload.trigger == "scheduler":
        if x_scheduler_token != settings.scheduler_token:
            raise HTTPException(status_code=401, detail="Invalid scheduler token")
        return enqueue_due_scheduled_runs(db)

    _require_auth(request)
    if not payload.sync_id:
        raise HTTPException(status_code=400, detail="sync_id requerido")
    try:
        return [enqueue_run(db, sync_id=payload.sync_id, trigger=payload.trigger or "manual")]
    except ValueError as exc:
        detail = str(exc)
        code = 404 if "no encontrada" in detail.lower() else 409
        raise HTTPException(status_code=code, detail=detail) from exc


@app.get("/api/runs", response_model=list[RunOut])
def list_runs(
    request: Request,
    day: str | None = Query(default=None),
    db: Session = Depends(get_db),
) -> list[SyncRun]:
    _require_auth(request)
    selected_day = parse_selected_day(day)
    start, end = day_bounds_utc(selected_day)
    return (
        db.query(SyncRun)
        .filter(SyncRun.created_at >= start, SyncRun.created_at < end)
        .order_by(SyncRun.created_at.desc())
        .all()
    )


@app.get("/api/runs/{run_id}/events")
def run_events(run_id: int, request: Request, db: Session = Depends(get_db)) -> list[dict]:
    _require_auth(request)
    events = db.query(FileEvent).filter(FileEvent.run_id == run_id).order_by(FileEvent.created_at.asc()).all()
    return [
        {
            "path": e.path,
            "status": e.status,
            "detail": e.detail,
            "size": e.size,
            "created_at": e.created_at.isoformat(),
        }
        for e in events
    ]


@app.get("/api/runs/live")
def runs_live(request: Request, db: Session = Depends(get_db)) -> dict:
    _require_auth(request)
    run = get_running_run(db)
    if not run:
        return {"active": False, "run": None, "events": [], "counts": {}}

    events = (
        db.query(FileEvent)
        .filter(FileEvent.run_id == run.id)
        .order_by(FileEvent.created_at.desc())
        .limit(50)
        .all()
    )
    bytes_copied = _sum_copied_bytes(db, run.id)
    counts = {
        "copied": db.query(FileEvent).filter(FileEvent.run_id == run.id, FileEvent.status == "copied").count(),
        "deleted": db.query(FileEvent).filter(FileEvent.run_id == run.id, FileEvent.status == "deleted").count(),
        "skipped": db.query(FileEvent).filter(FileEvent.run_id == run.id, FileEvent.status == "skipped").count(),
        "error": db.query(FileEvent).filter(FileEvent.run_id == run.id, FileEvent.status == "error").count(),
        "bytes_copied": bytes_copied,
        "gb_copied": _format_gb(bytes_copied),
    }
    return {
        "active": True,
        "run": {
            "id": run.id,
            "sync_id": run.sync_id,
            "sync_name": run.sync_name,
            "trigger": run.trigger,
            "status": run.status,
            "message": run.message,
            "current_file": run.current_file or "",
            "cancel_requested": bool(run.cancel_requested),
            "started_at": run.started_at.isoformat() if run.started_at else None,
            "started_at_label": _format_dt(run.started_at),
            "created_at": run.created_at.isoformat(),
        },
        "events": [
            {
                "path": e.path,
                "status": e.status,
                "detail": e.detail,
                "size": e.size,
                "created_at": e.created_at.isoformat(),
            }
            for e in events
        ],
        "counts": counts,
    }


@app.post("/api/runs/{run_id}/cancel", response_model=RunOut)
def api_cancel_run(run_id: int, request: Request, db: Session = Depends(get_db)) -> SyncRun:
    _require_auth(request)
    existing = db.query(SyncRun).filter(SyncRun.id == run_id).first()
    if not existing:
        raise HTTPException(status_code=404, detail="Run not found")
    if existing.status not in {"queued", "running"}:
        raise HTTPException(status_code=409, detail="Run is not cancellable")
    cancelled = request_cancel_run(db, run_id)
    if not cancelled:
        raise HTTPException(status_code=404, detail="Run not found")
    return cancelled


@app.get("/login", response_class=HTMLResponse)
def login_page(request: Request) -> HTMLResponse:
    if request.session.get("is_admin"):
        return RedirectResponse(url="/", status_code=303)
    db = SessionLocal()
    try:
        return templates.TemplateResponse(request, "login.html", {"error": "", **_base_ui_context(request, db)})
    finally:
        db.close()


@app.post("/login", response_class=HTMLResponse)
def login_submit(request: Request, username: str = Form(...), password: str = Form(...)) -> HTMLResponse:
    if username == settings.admin_username and password == settings.admin_password:
        request.session["is_admin"] = True
        request.session["admin_username"] = username
        return RedirectResponse(url="/", status_code=303)
    db = SessionLocal()
    try:
        return templates.TemplateResponse(
            request,
            "login.html",
            {"error": "Usuario o contraseña inválidos", **_base_ui_context(request, db)},
        )
    finally:
        db.close()


@app.post("/logout")
def logout(request: Request) -> RedirectResponse:
    request.session.clear()
    return RedirectResponse(url="/login", status_code=303)


@app.get("/", response_class=HTMLResponse)
def dashboard(request: Request, db: Session = Depends(get_db)) -> HTMLResponse:
    if not _require_auth_ui(request):
        return RedirectResponse(url="/login", status_code=303)

    syncs = db.query(SyncConfig).order_by(SyncConfig.name.asc()).all()
    latest_by_sync: dict[int, SyncRun] = {}
    remote_types = list_remote_types()
    sync_icons: dict[int, dict[str, dict[str, str]]] = {}
    for sync in syncs:
        last = (
            db.query(SyncRun)
            .filter(SyncRun.sync_id == sync.id)
            .order_by(SyncRun.created_at.desc())
            .first()
        )
        if last:
            latest_by_sync[sync.id] = last
        sync_icons[sync.id] = {
            "a": icon_for_remote(sync.path_a or "", remote_types),
            "b": icon_for_remote(sync.path_b or "", remote_types),
        }

    status = api_status(request, db)
    flash = request.session.pop("flash", None)
    flash_ok = request.session.pop("flash_ok", None)
    return templates.TemplateResponse(
        request,
        "index.html",
        {
            "syncs": syncs,
            "latest_by_sync": latest_by_sync,
            "sync_icons": sync_icons,
            "status": status,
            "flash": flash,
            "flash_ok": flash_ok,
            **_base_ui_context(request, db),
        },
    )


def _sync_form_context(request: Request, db: Session, *, sync: SyncConfig | None, form_mode: str) -> dict:
    draft = request.session.pop("sync_form_draft", None)
    verify_flash = request.session.pop("verify_flash", None)
    verify_flash_ok = request.session.pop("verify_flash_ok", None)
    verify_target = request.session.pop("verify_target", None)
    form_sync = sync
    if draft:
        # Objeto simple para rellenar el template tras Verificar
        form_sync = type("SyncDraft", (), {**{
            "id": getattr(sync, "id", None),
            "name": "",
            "path_a": "",
            "path_b": "",
            "mode": "sync",
            "invert": False,
            "clean_b": False,
            "enabled": True,
            "schedule_enabled": False,
            "schedule_seconds": 3600,
            "sleep_between_files": 8,
            "max_retries": 3,
            "concurrent_copies": 1,
            "rotation_enabled": False,
            "dest_folder": "",
            "quota_gb": 720,
            "sleep_between_accounts": 120,
            "dest_remotes_text": "",
            "dest_accounts": [],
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
        }, **draft})()
    dest_remotes_text = ""
    selected_dest: list[str] = []
    if form_sync is not None:
        if getattr(form_sync, "dest_remotes_text", None):
            dest_remotes_text = form_sync.dest_remotes_text
            selected_dest = parse_remote_list(dest_remotes_text)
        elif getattr(form_sync, "dest_accounts", None):
            selected_dest = [a.remote_name for a in form_sync.dest_accounts]
            dest_remotes_text = "\n".join(selected_dest)

    path_a = getattr(form_sync, "path_a", "") if form_sync else ""
    path_b = getattr(form_sync, "path_b", "") if form_sync else ""
    remote_a, folder_a = split_remote_path(path_a)
    remote_b, folder_b = split_remote_path(path_b)

    remotes, remotes_error = list_remotes()
    # Si el path guardado usa un remote que ya no sale en listremotes, incluirlo igual.
    for extra in (remote_a, remote_b, *selected_dest):
        if extra and extra not in remotes:
            remotes.append(extra)

    return {
        "sync": form_sync,
        "form_mode": form_mode,
        "verify_flash": verify_flash,
        "verify_flash_ok": verify_flash_ok,
        "verify_target": verify_target,
        "dest_remotes_text": dest_remotes_text,
        "selected_dest_remotes": selected_dest,
        "rclone_remotes": remotes,
        "rclone_remotes_error": remotes_error,
        "path_a_remote": remote_a,
        "path_a_folder": folder_a,
        "path_b_remote": remote_b,
        "path_b_folder": folder_b,
        **_base_ui_context(request, db),
    }


@app.get("/syncs/new", response_class=HTMLResponse)
def sync_new_page(request: Request, db: Session = Depends(get_db)) -> HTMLResponse:
    if not _require_auth_ui(request):
        return RedirectResponse(url="/login", status_code=303)
    return templates.TemplateResponse(
        request,
        "sync_form.html",
        _sync_form_context(request, db, sync=None, form_mode="create"),
    )


@app.post("/syncs/new")
def sync_create(
    request: Request,
    name: str = Form(...),
    path_a: str = Form(""),
    path_b: str = Form(""),
    mode: str = Form("sync"),
    invert: str | None = Form(default=None),
    clean_b: str | None = Form(default=None),
    enabled: str | None = Form(default=None),
    schedule_enabled: str | None = Form(default=None),
    schedule_seconds: int = Form(3600),
    rotation_enabled: str | None = Form(default=None),
    dest_folder: str = Form(""),
    quota_gb: int = Form(720),
    sleep_between_accounts: int = Form(120),
    dest_remotes: str = Form(""),
    rclone_transfers: int = Form(1),
    rclone_checkers: int = Form(1),
    rclone_retries: int = Form(10),
    rclone_low_level_retries: int = Form(10),
    rclone_timeout: str = Form("0"),
    rclone_contimeout: str = Form("1m"),
    rclone_buffer_size: str = Form("16M"),
    rclone_drive_chunk_size: str = Form("32M"),
    rclone_onedrive_chunk_size: str = Form("10M"),
    rclone_tpslimit: str = Form("2"),
    rclone_tpslimit_burst: str = Form("1"),
    db: Session = Depends(get_db),
) -> RedirectResponse:
    if not _require_auth_ui(request):
        return RedirectResponse(url="/login", status_code=303)

    data = _parse_sync_form(
        name=name,
        path_a=path_a,
        path_b=path_b,
        mode=mode,
        invert=invert,
        clean_b=clean_b,
        enabled=enabled,
        schedule_enabled=schedule_enabled,
        schedule_seconds=schedule_seconds,
        rotation_enabled=rotation_enabled,
        dest_folder=dest_folder,
        quota_gb=quota_gb,
        sleep_between_accounts=sleep_between_accounts,
        dest_remotes=dest_remotes,
        rclone_transfers=rclone_transfers,
        rclone_checkers=rclone_checkers,
        rclone_retries=rclone_retries,
        rclone_low_level_retries=rclone_low_level_retries,
        rclone_timeout=rclone_timeout,
        rclone_contimeout=rclone_contimeout,
        rclone_buffer_size=rclone_buffer_size,
        rclone_drive_chunk_size=rclone_drive_chunk_size,
        rclone_onedrive_chunk_size=rclone_onedrive_chunk_size,
        rclone_tpslimit=rclone_tpslimit,
        rclone_tpslimit_burst=rclone_tpslimit_burst,
    )
    err = _validate_sync_data(data)
    if err:
        request.session["flash"] = err
        request.session["flash_ok"] = False
        return RedirectResponse(url="/syncs/new", status_code=303)
    if db.query(SyncConfig).filter(SyncConfig.name == data["name"]).first():
        request.session["flash"] = "Ya existe una sincronización con ese nombre."
        request.session["flash_ok"] = False
        return RedirectResponse(url="/syncs/new", status_code=303)

    sync = SyncConfig()
    _apply_sync_data(db, sync, data)
    db.add(sync)
    db.commit()
    request.session["flash"] = "Sincronización creada."
    request.session["flash_ok"] = True
    return RedirectResponse(url="/", status_code=303)


@app.get("/syncs/{sync_id}/edit", response_class=HTMLResponse)
def sync_edit_page(sync_id: int, request: Request, db: Session = Depends(get_db)) -> HTMLResponse:
    if not _require_auth_ui(request):
        return RedirectResponse(url="/login", status_code=303)
    sync = db.query(SyncConfig).filter(SyncConfig.id == sync_id).first()
    if not sync:
        return RedirectResponse(url="/", status_code=303)
    return templates.TemplateResponse(
        request,
        "sync_form.html",
        _sync_form_context(request, db, sync=sync, form_mode="edit"),
    )


@app.post("/syncs/{sync_id}/edit")
def sync_update(
    sync_id: int,
    request: Request,
    name: str = Form(...),
    path_a: str = Form(""),
    path_b: str = Form(""),
    mode: str = Form("sync"),
    invert: str | None = Form(default=None),
    clean_b: str | None = Form(default=None),
    enabled: str | None = Form(default=None),
    schedule_enabled: str | None = Form(default=None),
    schedule_seconds: int = Form(3600),
    rotation_enabled: str | None = Form(default=None),
    dest_folder: str = Form(""),
    quota_gb: int = Form(720),
    sleep_between_accounts: int = Form(120),
    dest_remotes: str = Form(""),
    rclone_transfers: int = Form(1),
    rclone_checkers: int = Form(1),
    rclone_retries: int = Form(10),
    rclone_low_level_retries: int = Form(10),
    rclone_timeout: str = Form("0"),
    rclone_contimeout: str = Form("1m"),
    rclone_buffer_size: str = Form("16M"),
    rclone_drive_chunk_size: str = Form("32M"),
    rclone_onedrive_chunk_size: str = Form("10M"),
    rclone_tpslimit: str = Form("2"),
    rclone_tpslimit_burst: str = Form("1"),
    db: Session = Depends(get_db),
) -> RedirectResponse:
    if not _require_auth_ui(request):
        return RedirectResponse(url="/login", status_code=303)
    sync = db.query(SyncConfig).filter(SyncConfig.id == sync_id).first()
    if not sync:
        return RedirectResponse(url="/", status_code=303)

    data = _parse_sync_form(
        name=name,
        path_a=path_a,
        path_b=path_b,
        mode=mode,
        invert=invert,
        clean_b=clean_b,
        enabled=enabled,
        schedule_enabled=schedule_enabled,
        schedule_seconds=schedule_seconds,
        rotation_enabled=rotation_enabled,
        dest_folder=dest_folder,
        quota_gb=quota_gb,
        sleep_between_accounts=sleep_between_accounts,
        dest_remotes=dest_remotes,
        rclone_transfers=rclone_transfers,
        rclone_checkers=rclone_checkers,
        rclone_retries=rclone_retries,
        rclone_low_level_retries=rclone_low_level_retries,
        rclone_timeout=rclone_timeout,
        rclone_contimeout=rclone_contimeout,
        rclone_buffer_size=rclone_buffer_size,
        rclone_drive_chunk_size=rclone_drive_chunk_size,
        rclone_onedrive_chunk_size=rclone_onedrive_chunk_size,
        rclone_tpslimit=rclone_tpslimit,
        rclone_tpslimit_burst=rclone_tpslimit_burst,
    )
    err = _validate_sync_data(data)
    if err:
        request.session["flash"] = err
        request.session["flash_ok"] = False
        return RedirectResponse(url=f"/syncs/{sync_id}/edit", status_code=303)
    dup = (
        db.query(SyncConfig)
        .filter(SyncConfig.name == data["name"], SyncConfig.id != sync_id)
        .first()
    )
    if dup:
        request.session["flash"] = "Ya existe una sincronización con ese nombre."
        request.session["flash_ok"] = False
        return RedirectResponse(url=f"/syncs/{sync_id}/edit", status_code=303)

    # Preservar bytes_uploaded al reordenar mismas cuentas
    prev_bytes = {a.remote_name: a.bytes_uploaded for a in sync.dest_accounts}
    _apply_sync_data(db, sync, data)
    if sync.rotation_enabled:
        for acc in sync.dest_accounts:
            if acc.remote_name in prev_bytes:
                acc.bytes_uploaded = prev_bytes[acc.remote_name]
    db.commit()
    request.session["flash"] = "Sincronización actualizada."
    request.session["flash_ok"] = True
    return RedirectResponse(url="/", status_code=303)


@app.post("/syncs/{sync_id}/reset-quota")
def sync_reset_quota(sync_id: int, request: Request, db: Session = Depends(get_db)) -> RedirectResponse:
    if not _require_auth_ui(request):
        return RedirectResponse(url="/login", status_code=303)
    sync = db.query(SyncConfig).filter(SyncConfig.id == sync_id).first()
    if sync:
        n = reset_quota_counters(db, sync)
        request.session["flash"] = f"Contadores de cuota reiniciados ({n} cuentas)."
        request.session["flash_ok"] = True
    return RedirectResponse(url="/", status_code=303)


@app.post("/syncs/{sync_id}/delete")
def sync_delete(sync_id: int, request: Request, db: Session = Depends(get_db)) -> RedirectResponse:
    if not _require_auth_ui(request):
        return RedirectResponse(url="/login", status_code=303)
    sync = db.query(SyncConfig).filter(SyncConfig.id == sync_id).first()
    if sync:
        db.delete(sync)
        db.commit()
        request.session["flash"] = "Sincronización eliminada."
        request.session["flash_ok"] = True
    return RedirectResponse(url="/", status_code=303)


@app.post("/syncs/{sync_id}/run")
def sync_run_now(sync_id: int, request: Request, db: Session = Depends(get_db)) -> RedirectResponse:
    if not _require_auth_ui(request):
        return RedirectResponse(url="/login", status_code=303)
    try:
        enqueue_run(db, sync_id=sync_id, trigger="manual")
        request.session["flash"] = "Ejecución encolada."
        request.session["flash_ok"] = True
    except ValueError as exc:
        detail = str(exc) or "No se pudo encolar."
        if "no encontrada" in detail.lower():
            detail = "No se pudo encolar: sync no encontrada."
        request.session["flash"] = detail
        request.session["flash_ok"] = False
    return RedirectResponse(url="/", status_code=303)


@app.post("/syncs/verify-path")
def sync_verify_path(
    request: Request,
    verify_target: str = Form(...),
    name: str = Form(""),
    path_a: str = Form(""),
    path_b: str = Form(""),
    mode: str = Form("sync"),
    invert: str | None = Form(default=None),
    clean_b: str | None = Form(default=None),
    enabled: str | None = Form(default=None),
    schedule_enabled: str | None = Form(default=None),
    schedule_seconds: int = Form(3600),
    rotation_enabled: str | None = Form(default=None),
    dest_folder: str = Form(""),
    quota_gb: int = Form(720),
    sleep_between_accounts: int = Form(120),
    dest_remotes: str = Form(""),
    rclone_transfers: int = Form(1),
    rclone_checkers: int = Form(1),
    rclone_retries: int = Form(10),
    rclone_low_level_retries: int = Form(10),
    rclone_timeout: str = Form("0"),
    rclone_contimeout: str = Form("1m"),
    rclone_buffer_size: str = Form("16M"),
    rclone_drive_chunk_size: str = Form("32M"),
    rclone_onedrive_chunk_size: str = Form("10M"),
    rclone_tpslimit: str = Form("2"),
    rclone_tpslimit_burst: str = Form("1"),
    sync_id: str = Form(""),
) -> RedirectResponse:
    """Verifica A/B/pool con la cookie de sesión del formulario."""
    if not _require_auth_ui(request):
        return RedirectResponse(url="/login", status_code=303)

    which = (verify_target or "").strip().lower()
    remotes = parse_remote_list(dest_remotes)
    folder = dest_folder.strip().lstrip("/")

    if which == "a":
        remote, label = path_a.strip(), "A"
    elif which == "b":
        remote, label = path_b.strip(), "B"
    elif which == "dest":
        if not remotes:
            remote, label = "", "Destino (pool)"
        else:
            remote = remote_root(remotes[0], folder)  # folder vacío = raíz del remote
            label = f"Destino ({remotes[0]}{':' + folder if folder else ' — raíz'})"
    else:
        remote, label = "", "?"

    if not remote:
        ok, detail = False, "Ruta vacía"
    else:
        ok, detail = test_remote(remote)

    request.session["verify_flash"] = (
        f"{label} OK ({remote}): {detail}" if ok else f"{label} falló ({remote or '—'}): {detail}"
    )
    request.session["verify_flash_ok"] = ok
    request.session["verify_target"] = which
    request.session["sync_form_draft"] = {
        "name": name.strip(),
        "path_a": path_a.strip(),
        "path_b": path_b.strip(),
        "mode": (mode or "sync").strip().lower() if (mode or "").strip().lower() in {"sync", "merge"} else "sync",
        "invert": invert == "on",
        "clean_b": clean_b == "on",
        "enabled": enabled == "on",
        "schedule_enabled": schedule_enabled == "on",
        "schedule_seconds": max(5, int(schedule_seconds or 3600)),
        "sleep_between_files": 8,
        "max_retries": 3,
        "concurrent_copies": 1,
        "rotation_enabled": rotation_enabled == "on",
        "dest_folder": folder,
        "quota_gb": max(1, int(quota_gb or 720)),
        "sleep_between_accounts": max(0, int(sleep_between_accounts or 0)),
        "dest_remotes_text": dest_remotes,
        "rclone_transfers": max(1, int(rclone_transfers or 1)),
        "rclone_checkers": max(1, int(rclone_checkers or 1)),
        "rclone_retries": max(1, int(rclone_retries or 10)),
        "rclone_low_level_retries": max(1, int(rclone_low_level_retries or 10)),
        "rclone_timeout": (rclone_timeout or "0").strip() or "0",
        "rclone_contimeout": (rclone_contimeout or "1m").strip() or "1m",
        "rclone_buffer_size": (rclone_buffer_size or "16M").strip() or "16M",
        "rclone_drive_chunk_size": (rclone_drive_chunk_size or "32M").strip() or "32M",
        "rclone_onedrive_chunk_size": (rclone_onedrive_chunk_size or "10M").strip() or "10M",
        "rclone_tpslimit": (rclone_tpslimit or "2").strip() or "2",
        "rclone_tpslimit_burst": (rclone_tpslimit_burst or "1").strip() or "1",
    }

    sid = (sync_id or "").strip()
    if sid.isdigit():
        return RedirectResponse(url=f"/syncs/{sid}/edit", status_code=303)
    return RedirectResponse(url="/syncs/new", status_code=303)


@app.post("/syncs/{sync_id}/test")
def sync_test_paths(
    sync_id: int,
    request: Request,
    target: str = Form(...),
    db: Session = Depends(get_db),
) -> RedirectResponse:
    if not _require_auth_ui(request):
        return RedirectResponse(url="/login", status_code=303)
    sync = db.query(SyncConfig).filter(SyncConfig.id == sync_id).first()
    if not sync:
        return RedirectResponse(url="/", status_code=303)
    which = (target or "").strip().lower()
    remote = sync.path_a if which == "a" else sync.path_b if which == "b" else ""
    label = "A" if which == "a" else "B" if which == "b" else "?"
    ok, detail = test_remote(remote)
    request.session["flash"] = (
        f"Carpeta {label} OK ({remote}): {detail}" if ok else f"Carpeta {label} falló ({remote}): {detail}"
    )
    request.session["flash_ok"] = ok
    return RedirectResponse(url="/", status_code=303)


@app.get("/runs", response_class=HTMLResponse)
def runs_page(
    request: Request,
    day: str | None = Query(default=None),
    db: Session = Depends(get_db),
) -> HTMLResponse:
    if not _require_auth_ui(request):
        return RedirectResponse(url="/login", status_code=303)

    day_options = available_day_options()
    selected_day = parse_selected_day(day)
    start, end = day_bounds_utc(selected_day)
    runs = (
        db.query(SyncRun)
        .filter(SyncRun.created_at >= start, SyncRun.created_at < end)
        .order_by(SyncRun.created_at.desc())
        .all()
    )
    run_ids = [r.id for r in runs]
    bytes_by_run: dict[int, int] = {}
    accounts_by_run: dict[int, int] = {}
    if run_ids:
        rows = (
            db.query(FileEvent.run_id, func.coalesce(func.sum(FileEvent.size), 0))
            .filter(FileEvent.run_id.in_(run_ids), FileEvent.status == "copied")
            .group_by(FileEvent.run_id)
            .all()
        )
        bytes_by_run = {int(rid): int(total or 0) for rid, total in rows}
        acc_rows = (
            db.query(SyncRunAccountUsage.run_id, func.count(SyncRunAccountUsage.id))
            .filter(SyncRunAccountUsage.run_id.in_(run_ids))
            .group_by(SyncRunAccountUsage.run_id)
            .all()
        )
        accounts_by_run = {int(rid): int(n or 0) for rid, n in acc_rows}
    runs_view = [
        {
            "run": r,
            "started_label": _format_dt(r.started_at),
            "ended_label": _format_dt(r.ended_at),
            "gb_copied": _format_gb(bytes_by_run.get(r.id, 0)),
            "accounts_used": accounts_by_run.get(r.id, 0),
        }
        for r in runs
    ]
    return templates.TemplateResponse(
        request,
        "runs.html",
        {
            "runs_view": runs_view,
            "selected_day": selected_day,
            "day_options": day_options,
            **_base_ui_context(request, db),
        },
    )


@app.get("/runs/{run_id}", response_class=HTMLResponse)
def run_detail_page(run_id: int, request: Request, db: Session = Depends(get_db)) -> HTMLResponse:
    if not _require_auth_ui(request):
        return RedirectResponse(url="/login", status_code=303)
    run = db.query(SyncRun).filter(SyncRun.id == run_id).first()
    if not run:
        return RedirectResponse(url="/runs", status_code=303)
    events = (
        db.query(FileEvent)
        .filter(FileEvent.run_id == run.id)
        .order_by(FileEvent.created_at.asc())
        .all()
    )
    usages = (
        db.query(SyncRunAccountUsage)
        .filter(SyncRunAccountUsage.run_id == run.id)
        .order_by(SyncRunAccountUsage.started_at.asc(), SyncRunAccountUsage.id.asc())
        .all()
    )
    account_usages = [
        {
            "remote_name": u.remote_name,
            "gb": _format_gb(u.bytes_uploaded),
            "files": int(u.files_copied or 0),
            "started_label": _format_dt(u.started_at),
            "ended_label": _format_dt(u.ended_at),
            "exhausted": bool(u.exhausted),
        }
        for u in usages
    ]
    return templates.TemplateResponse(
        request,
        "run_detail.html",
        {
            "run": run,
            "events": events,
            "started_label": _format_dt(run.started_at),
            "ended_label": _format_dt(run.ended_at),
            "gb_copied": _format_gb(_sum_copied_bytes(db, run.id)),
            "account_usages": account_usages,
            **_base_ui_context(request, db),
        },
    )


@app.get("/files-history", response_class=HTMLResponse)
def files_history_page(
    request: Request,
    day: str | None = Query(default=None),
    db: Session = Depends(get_db),
) -> HTMLResponse:
    if not _require_auth_ui(request):
        return RedirectResponse(url="/login", status_code=303)

    day_options = available_day_options()
    selected_day = parse_selected_day(day)
    start, end = day_bounds_utc(selected_day)

    copied_events = (
        db.query(FileEvent)
        .options(joinedload(FileEvent.run))
        .filter(
            FileEvent.status.in_(["copied", "deleted"]),
            FileEvent.created_at >= start,
            FileEvent.created_at < end,
        )
        .order_by(FileEvent.created_at.desc())
        .all()
    )
    other_events = (
        db.query(FileEvent)
        .options(joinedload(FileEvent.run))
        .filter(
            FileEvent.status.in_(["error", "skipped", "cancelled", "interrupted"]),
            FileEvent.created_at >= start,
            FileEvent.created_at < end,
        )
        .order_by(FileEvent.created_at.desc())
        .limit(500)
        .all()
    )
    copied_rows = _event_history_rows(copied_events)
    discarded_rows = _event_history_rows(other_events)

    return templates.TemplateResponse(
        request,
        "files_history.html",
        {
            "selected_day": selected_day,
            "day_options": day_options,
            "copied": copied_rows,
            "discarded": discarded_rows,
            "copied_count": len(copied_rows),
            "discarded_count": len(discarded_rows),
            **_base_ui_context(request, db),
        },
    )


@app.post("/runs/{run_id}/cancel", response_class=HTMLResponse)
def runs_cancel(run_id: int, request: Request, db: Session = Depends(get_db)) -> RedirectResponse:
    if not _require_auth_ui(request):
        return RedirectResponse(url="/login", status_code=303)
    request_cancel_run(db, run_id)
    return RedirectResponse(url="/", status_code=303)


@app.get("/settings", response_class=HTMLResponse)
def settings_page(request: Request, db: Session = Depends(get_db)) -> HTMLResponse:
    if not _require_auth_ui(request):
        return RedirectResponse(url="/login", status_code=303)
    panel = get_all_panel_settings(db)
    flash = request.session.pop("settings_flash", None)
    flash_ok = request.session.pop("settings_flash_ok", None)
    return templates.TemplateResponse(
        request,
        "settings.html",
        {
            **panel,
            **_base_ui_context(request, db),
            "flash": flash,
            "flash_ok": flash_ok,
        },
    )


@app.post("/settings")
def settings_update(
    request: Request,
    worker_poll_seconds: int = Form(...),
    scheduler_poll_seconds: int = Form(...),
    sleep_after_429: int = Form(...),
    ui_theme: str = Form(default="green"),
    telegram_enabled: str | None = Form(default=None),
    telegram_token: str = Form(default=""),
    telegram_chat_id: str = Form(default=""),
    db: Session = Depends(get_db),
) -> RedirectResponse:
    if not _require_auth_ui(request):
        return RedirectResponse(url="/login", status_code=303)

    upsert_runtime_settings(
        db,
        {
            "worker_poll_seconds": str(max(1, worker_poll_seconds)),
            "scheduler_poll_seconds": str(max(5, scheduler_poll_seconds)),
            "sleep_after_429": str(max(30, sleep_after_429)),
            "ui_theme": "neutral" if ui_theme == "neutral" else "green",
            "telegram_enabled": "true" if telegram_enabled == "on" else "false",
            "telegram_token": telegram_token.strip(),
            "telegram_chat_id": telegram_chat_id.strip(),
        },
    )
    return RedirectResponse(url="/settings", status_code=303)


@app.post("/settings/telegram-test")
def settings_telegram_test(
    request: Request,
    telegram_token: str = Form(default=""),
    telegram_chat_id: str = Form(default=""),
) -> RedirectResponse:
    if not _require_auth_ui(request):
        return RedirectResponse(url="/login", status_code=303)

    ok, detail = send_telegram(
        "Mensaje de prueba desde Sync-Manager",
        {
            "telegram_enabled": True,
            "telegram_token": telegram_token.strip(),
            "telegram_chat_id": telegram_chat_id.strip(),
        },
        require_enabled=False,
    )
    request.session["settings_flash"] = (
        "Mensaje de prueba enviado correctamente." if ok else f"No se pudo enviar el test: {detail}"
    )
    request.session["settings_flash_ok"] = ok
    return RedirectResponse(url="/settings", status_code=303)
