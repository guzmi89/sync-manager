"""Rotación de cuentas rclone en el destino de escritura."""

from __future__ import annotations

import threading
from datetime import datetime

from sqlalchemy.orm import Session

from app.core.rclone_client import remote_root
from app.db.models import SyncConfig, SyncDestAccount, SyncRunAccountUsage


def gb_to_bytes(gb: int) -> int:
    return max(0, int(gb)) * 1024 * 1024 * 1024


def parse_remote_list(text: str) -> list[str]:
    """Acepta remotes separados por coma, espacio o salto de línea."""
    raw = (text or "").replace(",", "\n").replace(";", "\n")
    names: list[str] = []
    seen: set[str] = set()
    for part in raw.splitlines():
        for token in part.split():
            name = token.strip().rstrip(":")
            if not name or name in seen:
                continue
            seen.add(name)
            names.append(name)
    return names


def write_side(sync: SyncConfig) -> str:
    """'a' o 'b': lado que recibe las copias nuevas."""
    if sync.mode == "merge":
        return "a"
    if sync.invert:
        return "a"
    return "b"


def resolve_roots(sync: SyncConfig) -> tuple[str, str]:
    """
    Devuelve (source_root, dest_list_root).
    Con rotación, dest_list_root es la primera cuenta del pool + dest_folder.
    """
    if sync.mode == "merge":
        source = sync.path_b
        if sync.rotation_enabled and sync.dest_accounts:
            first = next((a for a in sync.dest_accounts if a.enabled), None)
            dest = remote_root(first.remote_name, sync.dest_folder) if first else sync.path_a
        else:
            dest = sync.path_a
        return source, dest

    if sync.invert:
        source = sync.path_b
        if sync.rotation_enabled and sync.dest_accounts:
            first = next((a for a in sync.dest_accounts if a.enabled), None)
            dest = remote_root(first.remote_name, sync.dest_folder) if first else sync.path_a
        else:
            dest = sync.path_a
        return source, dest

    source = sync.path_a
    if sync.rotation_enabled and sync.dest_accounts:
        first = next((a for a in sync.dest_accounts if a.enabled), None)
        dest = remote_root(first.remote_name, sync.dest_folder) if first else sync.path_b
    else:
        dest = sync.path_b
    return source, dest


def replace_dest_accounts(db: Session, sync: SyncConfig, remote_names: list[str]) -> None:
    sync.dest_accounts.clear()
    db.flush()
    for idx, name in enumerate(remote_names):
        sync.dest_accounts.append(
            SyncDestAccount(remote_name=name, sort_order=idx, enabled=True, bytes_uploaded=0)
        )
    # Mantener path del lado escritura alineado con la 1ª cuenta (listados / UI)
    if sync.rotation_enabled and remote_names:
        canonical = remote_root(remote_names[0], sync.dest_folder)
        side = write_side(sync)
        if side == "a":
            sync.path_a = canonical
        else:
            sync.path_b = canonical


def reset_quota_counters(db: Session, sync: SyncConfig) -> int:
    n = 0
    for acc in sync.dest_accounts:
        if acc.bytes_uploaded:
            n += 1
        acc.bytes_uploaded = 0
    db.commit()
    return n


class DestRotator:
    """Elige remote de escritura respetando tope GB y cuentas agotadas en la run."""

    def __init__(self, db: Session, sync: SyncConfig, run_id: int | None = None):
        self.db = db
        self.sync = sync
        self.run_id = run_id
        self.quota_bytes = gb_to_bytes(sync.quota_gb or 720)
        self.sleep_between_accounts = max(0, int(sync.sleep_between_accounts or 0))
        self.accounts = [a for a in sync.dest_accounts if a.enabled]
        self.exhausted_ids: set[int] = set()
        self.current: SyncDestAccount | None = None
        self._lock = threading.Lock()

    @property
    def enabled(self) -> bool:
        return bool(self.sync.rotation_enabled and self.accounts)

    def canonical_root(self) -> str:
        if not self.accounts:
            side = write_side(self.sync)
            return self.sync.path_a if side == "a" else self.sync.path_b
        return remote_root(self.accounts[0].remote_name, self.sync.dest_folder)

    def pick_for_size(self, size: int) -> SyncDestAccount | None:
        need = max(0, int(size or 0))
        with self._lock:
            for acc in self.accounts:
                if acc.id in self.exhausted_ids:
                    continue
                if acc.bytes_uploaded + need > self.quota_bytes and need > 0:
                    # Si el archivo solo ya supera el tope, igual intentamos en una cuenta "vacía"
                    if acc.bytes_uploaded > 0:
                        continue
                return acc
            # Archivo enorme: probar primera no agotada aunque pase el tope
            for acc in self.accounts:
                if acc.id not in self.exhausted_ids:
                    return acc
            return None

    def root_for_account(self, acc: SyncDestAccount) -> str:
        return remote_root(acc.remote_name, self.sync.dest_folder)

    def mark_exhausted(self, acc: SyncDestAccount) -> None:
        with self._lock:
            self.exhausted_ids.add(acc.id)
            self._touch_run_usage(acc.remote_name, size=0, files=0, exhausted=True)
            self.db.commit()

    def record_upload(self, acc: SyncDestAccount, size: int) -> None:
        with self._lock:
            acc.bytes_uploaded = int(acc.bytes_uploaded or 0) + max(0, int(size or 0))
            acc.last_used_at = datetime.utcnow()
            self.db.add(acc)
            self._touch_run_usage(acc.remote_name, size=size, files=1, exhausted=False)
            self.db.commit()
            self.db.refresh(acc)

    def note_account_start(self, acc: SyncDestAccount) -> None:
        """Marca inicio de uso de la cuenta en esta run (antes del primer copy)."""
        with self._lock:
            self._touch_run_usage(acc.remote_name, size=0, files=0, exhausted=False)
            self.db.commit()

    def _touch_run_usage(
        self,
        remote_name: str,
        *,
        size: int,
        files: int,
        exhausted: bool,
    ) -> None:
        if not self.run_id:
            return
        name = (remote_name or "").strip().rstrip(":")
        if not name:
            return
        now = datetime.utcnow()
        row = (
            self.db.query(SyncRunAccountUsage)
            .filter(
                SyncRunAccountUsage.run_id == self.run_id,
                SyncRunAccountUsage.remote_name == name,
            )
            .first()
        )
        if not row:
            row = SyncRunAccountUsage(
                run_id=self.run_id,
                remote_name=name,
                bytes_uploaded=0,
                files_copied=0,
                started_at=now,
                ended_at=now,
                exhausted=False,
            )
            self.db.add(row)
        if row.started_at is None:
            row.started_at = now
        row.ended_at = now
        row.bytes_uploaded = int(row.bytes_uploaded or 0) + max(0, int(size or 0))
        row.files_copied = int(row.files_copied or 0) + max(0, int(files or 0))
        if exhausted:
            row.exhausted = True
        self.db.add(row)

    def switched(self, previous: SyncDestAccount | None, nxt: SyncDestAccount) -> bool:
        return previous is not None and previous.id != nxt.id
