"""auth.py — Azure AD JWT validation via MSAL JWKS"""
import httpx
from fastapi import HTTPException, Security
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from jose import jwt, JWTError
from config import Settings
import logging

logger = logging.getLogger("api-gateway.auth")
settings = Settings()
bearer = HTTPBearer(auto_error=False)

_jwks_cache: dict = {}


async def _get_jwks() -> dict:
    """Fetch and cache Azure AD public keys."""
    if _jwks_cache:
        return _jwks_cache
    url = (
        f"https://login.microsoftonline.com/{settings.AZURE_TENANT_ID}"
        f"/discovery/v2.0/keys"
    )
    async with httpx.AsyncClient() as client:
        r = await client.get(url)
        r.raise_for_status()
        _jwks_cache.update(r.json())
    return _jwks_cache


async def verify_azure_ad_token(
    credentials: HTTPAuthorizationCredentials = Security(bearer),
):
    """
    Validates the Bearer token against Azure AD.
    In dev mode (no TENANT_ID set), skips validation and returns a mock user.
    """
    if not settings.AZURE_TENANT_ID:
        # Dev mode — no validation
        return {"sub": "dev-user", "name": "Dev User"}

    if not credentials:
        raise HTTPException(status_code=401, detail="Missing Authorization header")

    token = credentials.credentials
    try:
        jwks = await _get_jwks()
        claims = jwt.decode(
            token,
            jwks,
            algorithms=["RS256"],
            audience=settings.AZURE_CLIENT_ID,
            options={"verify_exp": True},
        )
        return claims
    except JWTError as e:
        logger.warning(f"Token validation failed: {e}")
        raise HTTPException(status_code=401, detail="Invalid or expired token")
