from datetime import datetime

from sqlalchemy import BigInteger, Boolean, DateTime, ForeignKey, Integer, String, Text, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.core.database import Base


class SyncConfig(Base):
    __tablename__ = "sync_configs"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, index=True)
    name: Mapped[str] = mapped_column(String(120), unique=True, index=True)
    path_a: Mapped[str] = mapped_column(Text, default="")
    path_b: Mapped[str] = mapped_column(Text, default="")
    # sync = espejo; merge = fusionar B → A
    mode: Mapped[str] = mapped_column(String(20), default="sync", index=True)
    # Solo sync: si True, A se iguala a B (origen=B, destino=A)
    invert: Mapped[bool] = mapped_column(Boolean, default=False)
    # Solo merge: tras fusionar, borrar en B lo que exista en A (nombre+tamaño)
    clean_b: Mapped[bool] = mapped_column(Boolean, default=False)
    enabled: Mapped[bool] = mapped_column(Boolean, default=True, index=True)
    schedule_enabled: Mapped[bool] = mapped_column(Boolean, default=False)
    schedule_seconds: Mapped[int] = mapped_column(Integer, default=3600)
    sleep_between_files: Mapped[int] = mapped_column(Integer, default=8)
    max_retries: Mapped[int] = mapped_column(Integer, default=3)
    # Archivos copiados a la vez (1 = secuencial)
    concurrent_copies: Mapped[int] = mapped_column(Integer, default=1)

    # Rotación de cuentas en el destino de escritura
    rotation_enabled: Mapped[bool] = mapped_column(Boolean, default=False)
    dest_folder: Mapped[str] = mapped_column(Text, default="")
    quota_gb: Mapped[int] = mapped_column(Integer, default=720)
    sleep_between_accounts: Mapped[int] = mapped_column(Integer, default=120)

    # Tunables rclone por sync (según nube)
    rclone_transfers: Mapped[int] = mapped_column(Integer, default=1)
    rclone_checkers: Mapped[int] = mapped_column(Integer, default=1)
    rclone_retries: Mapped[int] = mapped_column(Integer, default=10)
    rclone_low_level_retries: Mapped[int] = mapped_column(Integer, default=10)
    rclone_timeout: Mapped[str] = mapped_column(String(40), default="0")
    rclone_contimeout: Mapped[str] = mapped_column(String(40), default="1m")
    rclone_buffer_size: Mapped[str] = mapped_column(String(40), default="16M")
    rclone_drive_chunk_size: Mapped[str] = mapped_column(String(40), default="32M")
    rclone_onedrive_chunk_size: Mapped[str] = mapped_column(String(40), default="10M")
    rclone_tpslimit: Mapped[str] = mapped_column(String(40), default="2")
    rclone_tpslimit_burst: Mapped[str] = mapped_column(String(40), default="1")

    created_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime, default=datetime.utcnow, onupdate=datetime.utcnow
    )

    runs: Mapped[list["SyncRun"]] = relationship(back_populates="sync")
    dest_accounts: Mapped[list["SyncDestAccount"]] = relationship(
        back_populates="sync",
        cascade="all, delete-orphan",
        order_by="SyncDestAccount.sort_order",
    )


class SyncDestAccount(Base):
    __tablename__ = "sync_dest_accounts"
    __table_args__ = (UniqueConstraint("sync_id", "remote_name", name="uq_sync_remote"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, index=True)
    sync_id: Mapped[int] = mapped_column(ForeignKey("sync_configs.id"), index=True)
    remote_name: Mapped[str] = mapped_column(String(120))  # sin ":" final, ej. usuario05
    sort_order: Mapped[int] = mapped_column(Integer, default=0)
    enabled: Mapped[bool] = mapped_column(Boolean, default=True)
    bytes_uploaded: Mapped[int] = mapped_column(BigInteger, default=0)
    last_used_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow)

    sync: Mapped["SyncConfig"] = relationship(back_populates="dest_accounts")


class SyncRun(Base):
    __tablename__ = "sync_runs"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, index=True)
    sync_id: Mapped[int | None] = mapped_column(ForeignKey("sync_configs.id"), index=True, nullable=True)
    sync_name: Mapped[str] = mapped_column(String(120), default="")
    trigger: Mapped[str] = mapped_column(String(50), default="manual")
    status: Mapped[str] = mapped_column(String(30), default="queued", index=True)
    message: Mapped[str] = mapped_column(Text, default="")
    current_file: Mapped[str] = mapped_column(Text, default="")
    cancel_requested: Mapped[bool] = mapped_column(Boolean, default=False)
    started_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    ended_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow, index=True)

    sync: Mapped[SyncConfig | None] = relationship(back_populates="runs")
    events: Mapped[list["FileEvent"]] = relationship(back_populates="run")
    account_usages: Mapped[list["SyncRunAccountUsage"]] = relationship(
        back_populates="run",
        cascade="all, delete-orphan",
        order_by="SyncRunAccountUsage.started_at",
    )


class SyncRunAccountUsage(Base):
    """Uso real de cada cuenta destino dentro de una ejecución."""

    __tablename__ = "sync_run_account_usage"
    __table_args__ = (UniqueConstraint("run_id", "remote_name", name="uq_run_remote_usage"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, index=True)
    run_id: Mapped[int] = mapped_column(ForeignKey("sync_runs.id"), index=True)
    remote_name: Mapped[str] = mapped_column(String(120))
    bytes_uploaded: Mapped[int] = mapped_column(BigInteger, default=0)
    files_copied: Mapped[int] = mapped_column(Integer, default=0)
    started_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    ended_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
    exhausted: Mapped[bool] = mapped_column(Boolean, default=False)

    run: Mapped["SyncRun"] = relationship(back_populates="account_usages")


class FileEvent(Base):
    __tablename__ = "file_events"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, index=True)
    run_id: Mapped[int] = mapped_column(ForeignKey("sync_runs.id"), index=True)
    path: Mapped[str] = mapped_column(Text)
    status: Mapped[str] = mapped_column(String(30), index=True)
    detail: Mapped[str] = mapped_column(Text, default="")
    size: Mapped[int] = mapped_column(BigInteger, default=0)
    created_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow, index=True)

    run: Mapped["SyncRun"] = relationship(back_populates="events")


class SystemSetting(Base):
    __tablename__ = "system_settings"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, index=True)
    key: Mapped[str] = mapped_column(String(100), unique=True, index=True)
    value: Mapped[str] = mapped_column(Text, default="")
    updated_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
