"""Mapeo de tipos rclone → icono SVG estático para la UI."""

from __future__ import annotations

from app.core.rclone_client import split_remote_path

# rclone type / etiqueta refinada → slug de asset
_TYPE_TO_SLUG: dict[str, str] = {
    "drive": "drive",
    "dropbox": "dropbox",
    "onedrive": "onedrive",
    "sharepoint": "sharepoint",
    "box": "box",
    "s3": "s3",
    "b2": "s3",
    "azureblob": "s3",
    "mega": "mega",
    "local": "local",
}

_LABELS: dict[str, str] = {
    "drive": "Google Drive",
    "dropbox": "Dropbox",
    "onedrive": "OneDrive",
    "sharepoint": "SharePoint",
    "box": "Box",
    "s3": "Object storage",
    "mega": "MEGA",
    "local": "Local",
    "cloud": "Cloud",
}


def icon_for_type(remote_type: str | None) -> dict[str, str]:
    """Devuelve slug, label y src para un tipo rclone (o genérico)."""
    raw = (remote_type or "").strip().lower()
    slug = _TYPE_TO_SLUG.get(raw, "cloud" if raw else "local")
    if not raw:
        slug = "local"
    return {
        "slug": slug,
        "label": _LABELS.get(slug, "Cloud"),
        "src": f"/static/cloud/{slug}.svg",
    }


def icon_for_remote(remote_or_path: str, type_map: dict[str, str] | None) -> dict[str, str]:
    """
    Resuelve icono a partir de un path `remote:carpeta` o solo el nombre del remote.
    Si no hay remote (path vacío / local), usa icono local.
    """
    raw = (remote_or_path or "").strip()
    if not raw:
        return icon_for_type("local")

    name, _folder = split_remote_path(raw)
    # Path sin ":" tratado como remote huérfano o local relativo
    if ":" not in raw and ("/" in raw or "\\" in raw):
        return icon_for_type("local")

    remote_name = (name or "").strip().rstrip(":")
    if not remote_name:
        return icon_for_type("local")

    mapped = (type_map or {}).get(remote_name)
    if mapped:
        return icon_for_type(mapped)
    return icon_for_type("cloud")
