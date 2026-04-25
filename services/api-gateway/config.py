"""config.py — settings loaded from env / Azure Key Vault"""
from pydantic_settings import BaseSettings
from typing import List


class Settings(BaseSettings):
    # Downstream service URLs (K8s internal DNS in cluster)
    PRODUCT_SERVICE_URL: str = "http://product-service:8001"
    ORDER_SERVICE_URL: str   = "http://order-service:8002"

    # Azure AD — used for token validation
    AZURE_TENANT_ID: str     = ""
    AZURE_CLIENT_ID: str     = ""   # api-gateway app registration client ID

    # Azure Key Vault
    KEY_VAULT_URL: str        = ""  # e.g. https://cloudcart-kv.vault.azure.net/

    # Fallback (dev only — never use in prod)
    INTERNAL_API_KEY: str    = "dev-internal-key"

    ALLOWED_ORIGINS: List[str] = ["*"]

    class Config:
        env_file = ".env"
