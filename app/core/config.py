from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore", case_sensitive=False)

    app_name: str = "Sync-Manager"
    app_env: str = "dev"

    database_url: str = "postgresql+psycopg2://syncmanager:syncmanager@db:5432/syncmanager"
    timezone: str = "Europe/Madrid"

    api_base_url: str = "http://api:8000"
    scheduler_token: str = "change-me"
    session_secret_key: str = "change-me-super-secret"
    admin_username: str = "admin"
    admin_password: str = "admin123"


settings = Settings()
