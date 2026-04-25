"""config.py — order-service settings"""
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    # Azure Cosmos DB (NoSQL API)
    COSMOS_ENDPOINT: str    = "https://cloudcart.documents.azure.com:443/"
    COSMOS_DATABASE: str    = "cloudcart"
    COSMOS_CONTAINER: str   = "orders"

    # Azure Service Bus
    SERVICEBUS_NAMESPACE: str = ""     # e.g. cloudcart-sb.servicebus.windows.net
    SERVICEBUS_QUEUE: str     = "orders"

    # Azure Key Vault
    KEY_VAULT_URL: str = ""

    # Internal auth
    INTERNAL_API_KEY: str = "dev-internal-key"

    class Config:
        env_file = ".env"
