"""
Application configuration loaded from environment variables.

Uses pydantic-settings to validate and provide typed access to all
configuration values required by the AI Calling Platform backend.
"""

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Central configuration for the AI Calling Platform backend.

    All values can be overridden via environment variables or a ``.env`` file
    placed alongside the application entry-point.
    """

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
    )

    # ── Asterisk ARI ─────────────────────────────────────────────────────
    ARI_BASE_URL: str = "http://asterisk:8088/ari"
    ARI_WS_URL: str = (
        "ws://asterisk:8088/ari/events?app=ai-calls&subscribeAll=true"
    )
    ARI_USERNAME: str = "astrike"
    ARI_PASSWORD: str = "astrike_secret"

    # ── Database ─────────────────────────────────────────────────────────
    DATABASE_URL: str = "postgresql://astrike:astrike_pass@postgres:5432/astrike_db"

    # ── Redis ────────────────────────────────────────────────────────────
    REDIS_URL: str = "redis://redis:6379/0"

    # ── Audiosocket ──────────────────────────────────────────────────────
    AUDIOSOCKET_HOST: str = "0.0.0.0"
    AUDIOSOCKET_PORT: int = 9092

    # ── Recordings ───────────────────────────────────────────────────────
    RECORDINGS_DIR: str = "/app/recordings/"

    # ── Stasis application name ──────────────────────────────────────────
    APP_NAME: str = "ai-calls"


settings = Settings()
