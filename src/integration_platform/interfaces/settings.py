from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: SecretStr
    fernet_key: SecretStr
    api_key: SecretStr = Field(min_length=16)
    lease_seconds: float = Field(default=300, gt=0)
    retention_days: int = Field(default=30, ge=1)
    webhook_max_bytes: int = Field(default=1_048_576, ge=1)
    log_level: str = "INFO"
