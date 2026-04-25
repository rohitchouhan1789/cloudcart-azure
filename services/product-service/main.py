"""
CloudCart — product-service
Manages product catalogue with PostgreSQL persistence and Redis caching.
All secrets loaded from Azure Key Vault via Workload Identity at startup.
"""

import json
import logging
from contextlib import asynccontextmanager
from typing import Optional, List

from fastapi import FastAPI, HTTPException, Header, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from prometheus_fastapi_instrumentator import Instrumentator
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker
from sqlalchemy import select, delete
import redis.asyncio as aioredis
from azure.identity import DefaultAzureCredential
from azure.keyvault.secrets import SecretClient

from config import Settings
from models import Base, Product

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("product-service")
settings = Settings()

engine = None
async_session = None
redis_client = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global engine, async_session, redis_client

    db_url   = settings.DATABASE_URL
    redis_url = settings.REDIS_URL

    # Load secrets from Azure Key Vault (Workload Identity in AKS)
    if settings.KEY_VAULT_URL:
        try:
            credential = DefaultAzureCredential()
            kv = SecretClient(vault_url=settings.KEY_VAULT_URL, credential=credential)
            db_url    = kv.get_secret("product-db-url").value
            redis_url = kv.get_secret("redis-url").value
            logger.info("Secrets loaded from Azure Key Vault")
        except Exception as e:
            logger.warning(f"Key Vault unavailable — using env vars: {e}")

    # Async PostgreSQL engine (Azure PostgreSQL Flexible Server)
    engine = create_async_engine(db_url, pool_size=10, max_overflow=20, echo=False)
    async_session = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

    # Run migrations on startup
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    logger.info("Database tables verified / created")

    # Azure Cache for Redis
    redis_client = aioredis.from_url(redis_url, decode_responses=True)
    await redis_client.ping()
    logger.info("Redis connection established")

    yield

    await engine.dispose()
    await redis_client.close()
    logger.info("product-service shutdown complete")


app = FastAPI(title="CloudCart Product Service", version="1.0.0", lifespan=lifespan)
Instrumentator().instrument(app).expose(app)


# ── Pydantic schemas ──────────────────────────────────────────────────────────

class ProductCreate(BaseModel):
    name: str        = Field(..., min_length=1, max_length=255)
    description: Optional[str] = None
    price: float     = Field(..., gt=0)
    stock: int       = Field(default=0, ge=0)
    category: Optional[str] = None
    sku: Optional[str] = None


class ProductUpdate(BaseModel):
    name: Optional[str]        = None
    description: Optional[str] = None
    price: Optional[float]     = Field(default=None, gt=0)
    stock: Optional[int]       = Field(default=None, ge=0)
    category: Optional[str]    = None


class ProductResponse(BaseModel):
    id: str
    name: str
    description: Optional[str]
    price: float
    stock: int
    category: Optional[str]
    sku: Optional[str]

    class Config:
        from_attributes = True


# ── Auth guard ────────────────────────────────────────────────────────────────

def _check_internal_key(x_internal_key: str = Header(default="")):
    if x_internal_key != settings.INTERNAL_API_KEY:
        raise HTTPException(status_code=403, detail="Forbidden — internal only")


# ── Health ────────────────────────────────────────────────────────────────────

@app.get("/health", tags=["health"])
async def health():
    return {"status": "ok", "service": "product-service"}


@app.get("/ready", tags=["health"])
async def readiness():
    checks = {}
    try:
        async with async_session() as session:
            await session.execute(select(1))
        checks["postgres"] = "ok"
    except Exception:
        checks["postgres"] = "unreachable"
    try:
        await redis_client.ping()
        checks["redis"] = "ok"
    except Exception:
        checks["redis"] = "unreachable"

    all_ok = all(v == "ok" for v in checks.values())
    return JSONResponse(
        status_code=200 if all_ok else 503,
        content={"status": "ready" if all_ok else "degraded", "checks": checks},
    )


# ── Product CRUD ──────────────────────────────────────────────────────────────

@app.get("/products", response_model=List[ProductResponse], tags=["products"])
async def list_products(
    category: Optional[str] = Query(None),
    limit: int = Query(20, le=100),
    offset: int = Query(0, ge=0),
    x_internal_key: str = Header(default=""),
):
    _check_internal_key(x_internal_key)
    cache_key = f"products:list:{category}:{limit}:{offset}"
    cached = await redis_client.get(cache_key)
    if cached:
        logger.info(f"Cache HIT — {cache_key}")
        return JSONResponse(content=json.loads(cached))

    async with async_session() as session:
        query = select(Product)
        if category:
            query = query.where(Product.category == category)
        query = query.limit(limit).offset(offset)
        result = await session.execute(query)
        products = result.scalars().all()

    data = [ProductResponse.model_validate(p).model_dump() for p in products]
    await redis_client.setex(cache_key, settings.CACHE_TTL_SECS, json.dumps(data))
    return data


@app.get("/products/{product_id}", response_model=ProductResponse, tags=["products"])
async def get_product(product_id: str, x_internal_key: str = Header(default="")):
    _check_internal_key(x_internal_key)
    cache_key = f"products:{product_id}"
    cached = await redis_client.get(cache_key)
    if cached:
        return JSONResponse(content=json.loads(cached))

    async with async_session() as session:
        product = await session.get(Product, product_id)
    if not product:
        raise HTTPException(status_code=404, detail="Product not found")

    data = ProductResponse.model_validate(product).model_dump()
    await redis_client.setex(cache_key, settings.CACHE_TTL_SECS, json.dumps(data))
    return data


@app.post("/products", response_model=ProductResponse, status_code=201, tags=["products"])
async def create_product(body: ProductCreate, x_internal_key: str = Header(default="")):
    _check_internal_key(x_internal_key)
    product = Product(**body.model_dump())
    async with async_session() as session:
        session.add(product)
        await session.commit()
        await session.refresh(product)
    # Bust list cache
    await _bust_list_cache()
    logger.info(f"Product created: {product.id} — {product.name}")
    return ProductResponse.model_validate(product)


@app.put("/products/{product_id}", response_model=ProductResponse, tags=["products"])
async def update_product(
    product_id: str,
    body: ProductUpdate,
    x_internal_key: str = Header(default=""),
):
    _check_internal_key(x_internal_key)
    async with async_session() as session:
        product = await session.get(Product, product_id)
        if not product:
            raise HTTPException(status_code=404, detail="Product not found")
        for field, value in body.model_dump(exclude_none=True).items():
            setattr(product, field, value)
        await session.commit()
        await session.refresh(product)
    # Invalidate individual + list cache
    await redis_client.delete(f"products:{product_id}")
    await _bust_list_cache()
    return ProductResponse.model_validate(product)


@app.delete("/products/{product_id}", status_code=204, tags=["products"])
async def delete_product(product_id: str, x_internal_key: str = Header(default="")):
    _check_internal_key(x_internal_key)
    async with async_session() as session:
        result = await session.execute(
            delete(Product).where(Product.id == product_id)
        )
        await session.commit()
    if result.rowcount == 0:
        raise HTTPException(status_code=404, detail="Product not found")
    await redis_client.delete(f"products:{product_id}")
    await _bust_list_cache()
    logger.info(f"Product deleted: {product_id}")


async def _bust_list_cache():
    """Remove all list-level cache keys."""
    keys = await redis_client.keys("products:list:*")
    if keys:
        await redis_client.delete(*keys)
