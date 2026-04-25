"""
CloudCart — api-gateway
Routes all inbound traffic, validates Azure AD tokens, applies rate limiting.
Forwards requests to product-service and order-service via internal K8s DNS.
"""

import os
import httpx
from contextlib import asynccontextmanager
from fastapi import FastAPI, Request, HTTPException, Depends
from fastapi.responses import JSONResponse
from fastapi.middleware.cors import CORSMiddleware
from slowapi import Limiter, _rate_limit_exceeded_handler
from slowapi.util import get_remote_address
from slowapi.errors import RateLimitExceeded
from prometheus_fastapi_instrumentator import Instrumentator
from azure.identity import DefaultAzureCredential
from azure.keyvault.secrets import SecretClient
import logging

from config import Settings
from auth import verify_azure_ad_token

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("api-gateway")

settings = Settings()
limiter = Limiter(key_func=get_remote_address)

# HTTP client pool — reused across requests
http_client: httpx.AsyncClient = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global http_client
    logger.info("Starting api-gateway — connecting to downstream services")
    http_client = httpx.AsyncClient(timeout=10.0)

    # Load secrets from Azure Key Vault on startup
    if settings.KEY_VAULT_URL:
        try:
            credential = DefaultAzureCredential()
            kv_client = SecretClient(vault_url=settings.KEY_VAULT_URL, credential=credential)
            secret = kv_client.get_secret("gateway-api-key")
            app.state.internal_api_key = secret.value
            logger.info("Loaded secrets from Azure Key Vault")
        except Exception as e:
            logger.warning(f"Key Vault unavailable — using env fallback: {e}")
            app.state.internal_api_key = settings.INTERNAL_API_KEY
    else:
        app.state.internal_api_key = settings.INTERNAL_API_KEY

    yield

    logger.info("Shutting down api-gateway")
    await http_client.aclose()


app = FastAPI(
    title="CloudCart API Gateway",
    version="1.0.0",
    lifespan=lifespan,
)

# Rate limiting
app.state.limiter = limiter
app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)

# CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.ALLOWED_ORIGINS,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Prometheus metrics — exposed at /metrics for Azure Monitor scraping
Instrumentator().instrument(app).expose(app)


# ── Health ────────────────────────────────────────────────────────────────────

@app.get("/health", tags=["health"])
async def health():
    return {"status": "ok", "service": "api-gateway"}


@app.get("/ready", tags=["health"])
async def readiness():
    """Readiness probe — checks downstream connectivity."""
    checks = {}
    try:
        r = await http_client.get(f"{settings.PRODUCT_SERVICE_URL}/health")
        checks["product-service"] = "ok" if r.status_code == 200 else "degraded"
    except Exception:
        checks["product-service"] = "unreachable"
    try:
        r = await http_client.get(f"{settings.ORDER_SERVICE_URL}/health")
        checks["order-service"] = "ok" if r.status_code == 200 else "degraded"
    except Exception:
        checks["order-service"] = "unreachable"

    all_ok = all(v == "ok" for v in checks.values())
    return JSONResponse(
        status_code=200 if all_ok else 503,
        content={"status": "ready" if all_ok else "degraded", "checks": checks},
    )


# ── Product routes ────────────────────────────────────────────────────────────

@app.get("/api/v1/products", tags=["products"])
@limiter.limit("60/minute")
async def list_products(request: Request, user=Depends(verify_azure_ad_token)):
    return await _proxy(request, settings.PRODUCT_SERVICE_URL, "/products")


@app.get("/api/v1/products/{product_id}", tags=["products"])
@limiter.limit("120/minute")
async def get_product(product_id: str, request: Request, user=Depends(verify_azure_ad_token)):
    return await _proxy(request, settings.PRODUCT_SERVICE_URL, f"/products/{product_id}")


@app.post("/api/v1/products", tags=["products"])
@limiter.limit("30/minute")
async def create_product(request: Request, user=Depends(verify_azure_ad_token)):
    return await _proxy(request, settings.PRODUCT_SERVICE_URL, "/products", method="POST")


@app.put("/api/v1/products/{product_id}", tags=["products"])
@limiter.limit("30/minute")
async def update_product(product_id: str, request: Request, user=Depends(verify_azure_ad_token)):
    return await _proxy(request, settings.PRODUCT_SERVICE_URL, f"/products/{product_id}", method="PUT")


@app.delete("/api/v1/products/{product_id}", tags=["products"])
@limiter.limit("20/minute")
async def delete_product(product_id: str, request: Request, user=Depends(verify_azure_ad_token)):
    return await _proxy(request, settings.PRODUCT_SERVICE_URL, f"/products/{product_id}", method="DELETE")


# ── Order routes ──────────────────────────────────────────────────────────────

@app.get("/api/v1/orders", tags=["orders"])
@limiter.limit("60/minute")
async def list_orders(request: Request, user=Depends(verify_azure_ad_token)):
    return await _proxy(request, settings.ORDER_SERVICE_URL, "/orders")


@app.get("/api/v1/orders/{order_id}", tags=["orders"])
@limiter.limit("120/minute")
async def get_order(order_id: str, request: Request, user=Depends(verify_azure_ad_token)):
    return await _proxy(request, settings.ORDER_SERVICE_URL, f"/orders/{order_id}")


@app.post("/api/v1/orders", tags=["orders"])
@limiter.limit("30/minute")
async def create_order(request: Request, user=Depends(verify_azure_ad_token)):
    return await _proxy(request, settings.ORDER_SERVICE_URL, "/orders", method="POST")


@app.patch("/api/v1/orders/{order_id}/cancel", tags=["orders"])
@limiter.limit("20/minute")
async def cancel_order(order_id: str, request: Request, user=Depends(verify_azure_ad_token)):
    return await _proxy(request, settings.ORDER_SERVICE_URL, f"/orders/{order_id}/cancel", method="PATCH")


# ── Proxy helper ──────────────────────────────────────────────────────────────

async def _proxy(request: Request, base_url: str, path: str, method: str = None) -> JSONResponse:
    method = method or request.method
    url = f"{base_url}{path}"
    headers = {
        "X-Internal-Key": request.app.state.internal_api_key,
        "X-Request-ID": request.headers.get("X-Request-ID", ""),
        "X-Forwarded-For": request.client.host,
    }
    try:
        body = await request.body()
        response = await http_client.request(
            method=method,
            url=url,
            content=body,
            headers=headers,
            params=dict(request.query_params),
        )
        return JSONResponse(
            status_code=response.status_code,
            content=response.json(),
        )
    except httpx.TimeoutException:
        logger.error(f"Timeout proxying to {url}")
        raise HTTPException(status_code=504, detail="Upstream service timeout")
    except httpx.ConnectError:
        logger.error(f"Connection error proxying to {url}")
        raise HTTPException(status_code=503, detail="Upstream service unavailable")
    except Exception as e:
        logger.error(f"Proxy error: {e}")
        raise HTTPException(status_code=502, detail="Bad gateway")
