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
