from __future__ import annotations

import json
import queue
import re
import subprocess
import threading
import time
from collections.abc import Callable


class RcloneError(RuntimeError):
    pass


_RATE_LIMIT_RE = re.compile(r"activityLimitReached|429\s+Too\s+Many\s+Requests", re.IGNORECASE)
_QUOTA_RE = re.compile(
    r"storageQuotaExceeded|quotaExceeded|uploadLimitExceeded|dailyLimitExceeded|"
    r"userRateLimitExceeded|exceeded.{0,40}quota|quota.{0,40}exceeded",
    re.IGNORECASE,
)
# Ej.: "Transferred: 1.234 GiB / 1.234 GiB, 100%, 15.678 MiB/s, ETA 0s"
_SPEED_RE = re.compile(
    r"Transferred:.*?,\s*([\d.]+)\s*([KMGT]?i?B)/s",
    re.IGNORECASE | re.DOTALL,
)


def _run_rclone(args: list[str], timeout: int | None = None) -> subprocess.CompletedProcess[str]:
    cmd = ["rclone", *args]
    return subprocess.run(cmd, capture_output=True, text=True, check=False, timeout=timeout)


def join_remote(base: str, relative: str) -> str:
    """Une remote:ruta con un path relativo de lsjson."""
    root = (base or "").rstrip("/")
    rel = (relative or "").lstrip("/")
    if not rel:
        return root
    if root.endswith(":"):
        return f"{root}{rel}"
    return f"{root}/{rel}"


def is_rate_limited(output: str) -> bool:
    return bool(_RATE_LIMIT_RE.search(output or ""))


def is_quota_exceeded(output: str) -> bool:
    return bool(_QUOTA_RE.search(output or ""))


def parse_rclone_transfer_speed(text: str) -> str | None:
    """Extrae la última velocidad reportada por rclone (ej. '15.7 MiB/s')."""
    if not text:
        return None
    matches = list(_SPEED_RE.finditer(text))
    if not matches:
        return None
    value, unit = matches[-1].group(1), matches[-1].group(2)
    try:
        num = float(value)
    except ValueError:
        return None
    if num <= 0:
        return None
    return f"{num:g} {unit}/s"


def format_speed_from_elapsed(size_bytes: int, elapsed_s: float) -> str | None:
    """Fallback: media por tiempo de pared (MiB/s)."""
    if elapsed_s <= 0.05 or size_bytes <= 0:
        return None
    mib_s = (size_bytes / (1024 * 1024)) / elapsed_s
    if mib_s <= 0:
        return None
    return f"{mib_s:.2f} MiB/s"


def remote_root(remote_name: str, folder: str) -> str:
    """Construye remote:carpeta a partir del nombre de remote y carpeta compartida."""
    name = (remote_name or "").strip().rstrip(":")
    folder_clean = (folder or "").strip().lstrip("/")
    if not name:
        return ""
    if not folder_clean:
        return f"{name}:"
    return f"{name}:{folder_clean}"


def split_remote_path(path: str) -> tuple[str, str]:
    """Separa 'remote:carpeta/opcional' en (remote, carpeta)."""
    raw = (path or "").strip()
    if not raw:
        return "", ""
    if ":" not in raw:
        return raw.rstrip(":"), ""
    name, folder = raw.split(":", 1)
    return name.strip().rstrip(":"), folder.strip().lstrip("/")


def list_remotes() -> tuple[list[str], str | None]:
    """
    Nombres de remotes de rclone.conf (sin ':').
    Devuelve (lista, error_opcional).
    """
    try:
        result = _run_rclone(["listremotes"], timeout=20)
    except subprocess.TimeoutExpired:
        return [], "Timeout al ejecutar rclone listremotes"
    except OSError as exc:
        return [], f"No se pudo ejecutar rclone: {exc}"

    if result.returncode != 0:
        detail = (result.stderr or result.stdout or "rclone listremotes falló").strip()
        return [], detail[-500:]

    names: list[str] = []
    seen: set[str] = set()
    for line in (result.stdout or "").splitlines():
        name = line.strip().rstrip(":")
        if not name or name in seen:
            continue
        seen.add(name)
        names.append(name)
    return names, None


def list_remote_types() -> dict[str, str]:
    """
    Mapa nombre_remote → tipo de icono (drive, dropbox, onedrive, sharepoint, …).
    Usa `rclone config dump`. Ante fallo devuelve {}.
    """
    try:
        result = _run_rclone(["config", "dump"], timeout=20)
    except (subprocess.TimeoutExpired, OSError):
        return {}

    if result.returncode != 0:
        return {}

    try:
        data = json.loads(result.stdout or "{}")
    except json.JSONDecodeError:
        return {}

    if not isinstance(data, dict):
        return {}

    out: dict[str, str] = {}
    for name, cfg in data.items():
        if not isinstance(name, str) or not isinstance(cfg, dict):
            continue
        remote_name = name.strip().rstrip(":")
        if not remote_name:
            continue
        backend = str(cfg.get("type") or "").strip().lower()
        if not backend:
            continue
        # OneDrive y SharePoint comparten backend rclone "onedrive".
        if backend == "onedrive":
            drive_type = str(cfg.get("drive_type") or "").strip().lower()
            if drive_type in {"documentlibrary", "document_library", "library"}:
                out[remote_name] = "sharepoint"
            else:
                out[remote_name] = "onedrive"
        else:
            out[remote_name] = backend
    return out


def lsjson(remote: str) -> list[dict]:
    result = _run_rclone(["lsjson", remote, "--files-only", "-R"])
    if result.returncode != 0:
        raise RcloneError(result.stderr.strip() or "rclone lsjson failed")
    try:
        data = json.loads(result.stdout or "[]")
    except json.JSONDecodeError as exc:
        raise RcloneError(f"Invalid lsjson output: {exc}") from exc
    if not isinstance(data, list):
        raise RcloneError("Unexpected lsjson payload")
    return data


def remote_file_size(remote_path: str) -> int | None:
    """Tamaño en bytes de un fichero remoto, o None si no existe / no se puede leer."""
    target = (remote_path or "").strip()
    if not target:
        return None
    result = _run_rclone(["lsjson", target, "--files-only", "--max-depth", "1"])
    if result.returncode != 0:
        return None
    try:
        data = json.loads(result.stdout or "[]")
    except json.JSONDecodeError:
        return None
    if not isinstance(data, list) or not data:
        return None
    entry = data[0]
    if not isinstance(entry, dict):
        return None
    try:
        return int(entry.get("Size") or 0)
    except (TypeError, ValueError):
        return None


def test_remote(remote: str) -> tuple[bool, str]:
    target = (remote or "").strip()
    if not target:
        return False, "Ruta vacía"

    try:
        result = _run_rclone(["lsjson", target, "--max-depth", "1"], timeout=45)
    except subprocess.TimeoutExpired:
        return False, "Timeout (45s): rclone no respondió a tiempo"

    if result.returncode != 0:
        detail = (result.stderr or result.stdout or "rclone falló").strip()
        return False, detail[-500:]

    try:
        entries = json.loads(result.stdout or "[]")
    except json.JSONDecodeError:
        return False, "rclone respondió, pero el JSON no es válido"

    if not isinstance(entries, list):
        return False, "Respuesta inesperada de rclone"

    return True, f"OK: accesible ({len(entries)} entradas en el primer nivel)"


def _base_flags(tunables: dict | None) -> list[str]:
    cfg = tunables or {}
    return [
        "-v",
        "--size-only",
        "--transfers",
        str(cfg.get("rclone_transfers", 1)),
        "--checkers",
        str(cfg.get("rclone_checkers", 1)),
        "--buffer-size",
        str(cfg.get("rclone_buffer_size", "16M")),
        "--drive-chunk-size",
        str(cfg.get("rclone_drive_chunk_size", "32M")),
        "--onedrive-chunk-size",
        str(cfg.get("rclone_onedrive_chunk_size", "10M")),
        "--disable-http2",
        "--tpslimit",
        str(cfg.get("rclone_tpslimit", "2")),
        "--tpslimit-burst",
        str(cfg.get("rclone_tpslimit_burst", "1")),
        "--retries",
        str(cfg.get("rclone_retries", 10)),
        "--low-level-retries",
        str(cfg.get("rclone_low_level_retries", 10)),
        "--timeout",
        str(cfg.get("rclone_timeout", "0")),
        "--contimeout",
        str(cfg.get("rclone_contimeout", "1m")),
    ]


def copyto(
    source_path: str,
    destination_path: str,
    tunables: dict | None = None,
    *,
    on_progress: Callable[[str], None] | None = None,
    should_cancel: Callable[[], bool] | None = None,
    size_hint: int = 0,
) -> tuple[bool, str, str | None]:
    """
    Copia un fichero con stats en streaming.
    Devuelve (ok, log_completo, velocidad_final_o_None).
    """
    args = [
        "copyto",
        *_base_flags(tunables),
        "--stats",
        "1m",
        "--stats-one-line",
        source_path,
        destination_path,
    ]
    cmd = ["rclone", *args]
    t0 = time.monotonic()
    log_chunks: list[str] = []
    last_speed: str | None = None
    cancelled = False

    try:
        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
        )
    except OSError as exc:
        return False, str(exc), None

    assert proc.stdout is not None
    line_q: queue.Queue[str | None] = queue.Queue()

    def _reader() -> None:
        try:
            for line in proc.stdout:
                line_q.put(line)
        finally:
            line_q.put(None)

    threading.Thread(target=_reader, daemon=True).start()

    while True:
        if should_cancel and should_cancel():
            cancelled = True
            try:
                proc.terminate()
            except OSError:
                pass
            try:
                proc.wait(timeout=8)
            except subprocess.TimeoutExpired:
                try:
                    proc.kill()
                except OSError:
                    pass
            break
        try:
            line = line_q.get(timeout=0.5)
        except queue.Empty:
            if proc.poll() is not None:
                # Drenar restos
                while True:
                    try:
                        rest = line_q.get_nowait()
                    except queue.Empty:
                        break
                    if rest is None:
                        break
                    log_chunks.append(rest)
                    speed = parse_rclone_transfer_speed(rest)
                    if speed:
                        last_speed = speed
                        if on_progress:
                            on_progress(speed)
                break
            continue

        if line is None:
            break
        log_chunks.append(line)
        speed = parse_rclone_transfer_speed(line)
        if speed:
            last_speed = speed
            if on_progress:
                on_progress(speed)

    if proc.poll() is None:
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            try:
                proc.kill()
            except OSError:
                pass
            proc.wait(timeout=5)

    combined = "".join(log_chunks).strip()
    elapsed = time.monotonic() - t0
    if cancelled:
        if combined:
            combined = f"{combined}\n[cancelled]"
        else:
            combined = "[cancelled]"
        return False, combined, last_speed

    ok = proc.returncode == 0
    if not last_speed:
        last_speed = parse_rclone_transfer_speed(combined)
    if not last_speed:
        last_speed = format_speed_from_elapsed(int(size_hint or 0), elapsed)
    return ok, combined, last_speed


def deletefile(remote_path: str, tunables: dict | None = None) -> tuple[bool, str]:
    cfg = tunables or {}
    args = [
        "deletefile",
        "-v",
        "--retries",
        str(cfg.get("rclone_retries", 10)),
        "--low-level-retries",
        str(cfg.get("rclone_low_level_retries", 10)),
        "--timeout",
        str(cfg.get("rclone_timeout", "0")),
        remote_path,
    ]
    result = _run_rclone(args)
    combined = (result.stdout + "\n" + result.stderr).strip()
    return result.returncode == 0, combined
