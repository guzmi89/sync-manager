import json
import re
import subprocess


class RcloneError(RuntimeError):
    pass


_RATE_LIMIT_RE = re.compile(r"activityLimitReached|429\s+Too\s+Many\s+Requests", re.IGNORECASE)
_QUOTA_RE = re.compile(
    r"storageQuotaExceeded|quotaExceeded|uploadLimitExceeded|dailyLimitExceeded|"
    r"userRateLimitExceeded|exceeded.{0,40}quota|quota.{0,40}exceeded",
    re.IGNORECASE,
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
    # Si apunta a un fichero, rclone suele devolver 1 entrada (a veces con Path relativo).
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


def copyto(source_path: str, destination_path: str, tunables: dict | None = None) -> tuple[bool, str]:
    args = ["copyto", *_base_flags(tunables), source_path, destination_path]
    result = _run_rclone(args)
    combined = (result.stdout + "\n" + result.stderr).strip()
    return result.returncode == 0, combined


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
