"""config.py — product-service settings"""
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    # Azure PostgreSQL Flexible Server
    # Format: postgresql+asyncpg://user:pass@host/db
    DATABASE_URL: str = "postgresql+asyncpg://cloudcart:password@localhost/products"

    # Azure Cache for Redis
    REDIS_URL: str    = "redis://localhost:6379/0"
    CACHE_TTL_SECS: int = 300   # 5 min default TTL

    # Azure Key Vault
    KEY_VAULT_URL: str = ""

    # Internal auth — set by api-gateway on every forwarded request
    INTERNAL_API_KEY: str = "dev-internal-key"

    class Config:
        env_file = ".env"
