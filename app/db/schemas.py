from datetime import datetime

from pydantic import BaseModel


class SyncConfigCreate(BaseModel):
    name: str
    path_a: str = ""
    path_b: str = ""
    mode: str = "sync"
    invert: bool = False
    clean_b: bool = False
    enabled: bool = True
    schedule_enabled: bool = False
    schedule_seconds: int = 3600
    sleep_between_files: int = 8
    max_retries: int = 3
    concurrent_copies: int = 1
    rotation_enabled: bool = False
    dest_folder: str = ""
    quota_gb: int = 720
    sleep_between_accounts: int = 120
    dest_remotes: list[str] = []
    rclone_transfers: int = 1
    rclone_checkers: int = 1
    rclone_retries: int = 10
    rclone_low_level_retries: int = 10
    rclone_timeout: str = "0"
    rclone_contimeout: str = "1m"
    rclone_buffer_size: str = "16M"
    rclone_drive_chunk_size: str = "32M"
    rclone_onedrive_chunk_size: str = "10M"
    rclone_tpslimit: str = "2"
    rclone_tpslimit_burst: str = "1"


class SyncConfigUpdate(SyncConfigCreate):
    pass


class DestAccountOut(BaseModel):
    id: int
    remote_name: str
    sort_order: int
    enabled: bool
    bytes_uploaded: int
    last_used_at: datetime | None = None

    class Config:
        from_attributes = True


class SyncConfigOut(BaseModel):
    id: int
    name: str
    path_a: str
    path_b: str
    mode: str
    invert: bool
    clean_b: bool
    enabled: bool
    schedule_enabled: bool
    schedule_seconds: int
    sleep_between_files: int
    max_retries: int
    concurrent_copies: int
    rotation_enabled: bool
    dest_folder: str
    quota_gb: int
    sleep_between_accounts: int
    rclone_transfers: int
    rclone_checkers: int
    rclone_retries: int
    rclone_low_level_retries: int
    rclone_timeout: str
    rclone_contimeout: str
    rclone_buffer_size: str
    rclone_drive_chunk_size: str
    rclone_onedrive_chunk_size: str
    rclone_tpslimit: str
    rclone_tpslimit_burst: str
    dest_accounts: list[DestAccountOut] = []
    created_at: datetime
    updated_at: datetime

    class Config:
        from_attributes = True


class RunCreate(BaseModel):
    trigger: str = "manual"
    sync_id: int | None = None


class RunOut(BaseModel):
    id: int
    sync_id: int | None = None
    sync_name: str = ""
    trigger: str
    status: str
    message: str
    current_file: str = ""
    cancel_requested: bool = False
    started_at: datetime | None
    ended_at: datetime | None
    created_at: datetime

    class Config:
        from_attributes = True


class FileEventOut(BaseModel):
    path: str
    status: str
    detail: str = ""
    size: int = 0
    created_at: datetime

    class Config:
        from_attributes = True
