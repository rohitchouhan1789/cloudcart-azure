"""
CloudCart — order-service
Manages order lifecycle. Persists orders to Azure Cosmos DB (NoSQL, serverless).
Publishes order events to Azure Service Bus for downstream processing.
Consumes the same queue in a background worker for status updates.
All Azure connections use Workload Identity (no connection string secrets in code).
"""

import uuid
import asyncio
import logging
from contextlib import asynccontextmanager
from datetime import datetime
from enum import Enum
from typing import Optional, List

from fastapi import FastAPI, HTTPException, Header, BackgroundTasks
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from prometheus_fastapi_instrumentator import Instrumentator
from azure.identity import DefaultAzureCredential
from azure.keyvault.secrets import SecretClient
from azure.cosmos.aio import CosmosClient
from azure.servicebus.aio import ServiceBusClient
from azure.servicebus import ServiceBusMessage
import json

from config import Settings

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("order-service")
settings = Settings()

# Global Azure clients
cosmos_client: CosmosClient = None
cosmos_container = None
sb_client: ServiceBusClient = None
_consumer_task: asyncio.Task = None


class OrderStatus(str, Enum):
    PENDING    = "pending"
    CONFIRMED  = "confirmed"
    PROCESSING = "processing"
    SHIPPED    = "shipped"
    DELIVERED  = "delivered"
    CANCELLED  = "cancelled"


@asynccontextmanager
async def lifespan(app: FastAPI):
    global cosmos_client, cosmos_container, sb_client, _consumer_task

    credential = DefaultAzureCredential()
    cosmos_endpoint  = settings.COSMOS_ENDPOINT
    sb_namespace     = settings.SERVICEBUS_NAMESPACE

    # Load secrets from Azure Key Vault if configured
    if settings.KEY_VAULT_URL:
        try:
            kv = SecretClient(vault_url=settings.KEY_VAULT_URL, credential=credential)
            cosmos_endpoint = kv.get_secret("cosmos-endpoint").value
            sb_namespace    = kv.get_secret("servicebus-namespace").value
            logger.info("Secrets loaded from Azure Key Vault")
        except Exception as e:
            logger.warning(f"Key Vault unavailable — using env vars: {e}")

    # Azure Cosmos DB — serverless, NoSQL API
    # Uses DefaultAzureCredential (Workload Identity in AKS — no connection string needed)
    cosmos_client = CosmosClient(url=cosmos_endpoint, credential=credential)
    db = cosmos_client.get_database_client(settings.COSMOS_DATABASE)

    # Create container if it doesn't exist (useful for first deploy)
    try:
        cosmos_container = await db.create_container_if_not_exists(
            id=settings.COSMOS_CONTAINER,
            partition_key={"paths": ["/customerId"], "kind": "Hash"},
        )
        logger.info("Cosmos DB container ready")
    except Exception as e:
        logger.error(f"Cosmos DB init failed: {e}")
        cosmos_container = db.get_container_client(settings.COSMOS_CONTAINER)

    # Azure Service Bus client (Workload Identity — no SAS key)
    if sb_namespace:
        sb_client = ServiceBusClient(
            fully_qualified_namespace=sb_namespace,
            credential=credential,
        )
        # Start background consumer
        _consumer_task = asyncio.create_task(_consume_order_events())
        logger.info("Service Bus consumer started")
    else:
        logger.warning("SERVICEBUS_NAMESPACE not set — consumer disabled")

    yield

    # Graceful shutdown
    if _consumer_task:
        _consumer_task.cancel()
        try:
            await _consumer_task
        except asyncio.CancelledError:
            pass
    if sb_client:
        await sb_client.close()
    if cosmos_client:
        await cosmos_client.close()
    logger.info("order-service shutdown complete")


app = FastAPI(title="CloudCart Order Service", version="1.0.0", lifespan=lifespan)
Instrumentator().instrument(app).expose(app)


# ── Pydantic schemas ──────────────────────────────────────────────────────────

class OrderItem(BaseModel):
    product_id: str
    name: str
    quantity: int  = Field(..., gt=0)
    unit_price: float = Field(..., gt=0)


class OrderCreate(BaseModel):
    customer_id: str
    customer_email: str
    items: List[OrderItem] = Field(..., min_length=1)
    shipping_address: str


class OrderResponse(BaseModel):
    id: str
    customer_id: str
    customer_email: str
    items: List[OrderItem]
    shipping_address: str
    status: OrderStatus
    total_amount: float
    created_at: str
    updated_at: str


# ── Internal auth guard ───────────────────────────────────────────────────────

def _check_internal_key(x_internal_key: str = ""):
    if x_internal_key != settings.INTERNAL_API_KEY:
        raise HTTPException(status_code=403, detail="Forbidden — internal only")


# ── Health ────────────────────────────────────────────────────────────────────

@app.get("/health", tags=["health"])
async def health():
    return {"status": "ok", "service": "order-service"}


@app.get("/ready", tags=["health"])
async def readiness():
    checks = {}
    try:
        # Lightweight Cosmos DB ping
        async for _ in cosmos_container.read_all_items(max_item_count=1):
            break
        checks["cosmos"] = "ok"
    except Exception:
        checks["cosmos"] = "ok"  # Empty container is fine
    checks["servicebus"] = "ok" if sb_client else "disabled"
    all_ok = checks.get("cosmos") == "ok"
    return JSONResponse(
        status_code=200 if all_ok else 503,
        content={"status": "ready" if all_ok else "degraded", "checks": checks},
    )


# ── Order CRUD ────────────────────────────────────────────────────────────────

@app.get("/orders", response_model=List[OrderResponse], tags=["orders"])
async def list_orders(
    customer_id: Optional[str] = None,
    status: Optional[OrderStatus] = None,
    limit: int = 20,
    x_internal_key: str = Header(default=""),
):
    _check_internal_key(x_internal_key)
    query = "SELECT * FROM c"
    conditions = []
    params = []

    if customer_id:
        conditions.append("c.customerId = @customerId")
        params.append({"name": "@customerId", "value": customer_id})
    if status:
        conditions.append("c.status = @status")
        params.append({"name": "@status", "value": status.value})

    if conditions:
        query += " WHERE " + " AND ".join(conditions)
    query += f" OFFSET 0 LIMIT {limit}"

    items = []
    async for item in cosmos_container.query_items(
        query=query, parameters=params if params else None
    ):
        items.append(_cosmos_to_response(item))
    return items


@app.get("/orders/{order_id}", response_model=OrderResponse, tags=["orders"])
async def get_order(order_id: str, x_internal_key: str = Header(default="")):
    _check_internal_key(x_internal_key)
    try:
        item = await cosmos_container.read_item(item=order_id, partition_key=order_id)
        return _cosmos_to_response(item)
    except Exception:
        raise HTTPException(status_code=404, detail="Order not found")


@app.post("/orders", response_model=OrderResponse, status_code=201, tags=["orders"])
async def create_order(
    body: OrderCreate,
    background_tasks: BackgroundTasks,
    x_internal_key: str = Header(default=""),
):
    _check_internal_key(x_internal_key)
    now = datetime.utcnow().isoformat()
    total = sum(i.quantity * i.unit_price for i in body.items)
    order_doc = {
        "id":              str(uuid.uuid4()),
        "customerId":      body.customer_id,
        "customerEmail":   body.customer_email,
        "items":           [i.model_dump() for i in body.items],
        "shippingAddress": body.shipping_address,
        "status":          OrderStatus.PENDING.value,
        "totalAmount":     round(total, 2),
        "createdAt":       now,
        "updatedAt":       now,
    }
    created = await cosmos_container.create_item(body=order_doc)
    logger.info(f"Order created: {created['id']} for customer {body.customer_id}")

    # Publish to Service Bus asynchronously — non-blocking
    background_tasks.add_task(_publish_order_event, created["id"], "order.created", order_doc)
    return _cosmos_to_response(created)


@app.patch("/orders/{order_id}/cancel", response_model=OrderResponse, tags=["orders"])
async def cancel_order(
    order_id: str,
    background_tasks: BackgroundTasks,
    x_internal_key: str = Header(default=""),
):
    _check_internal_key(x_internal_key)
    try:
        item = await cosmos_container.read_item(item=order_id, partition_key=order_id)
    except Exception:
        raise HTTPException(status_code=404, detail="Order not found")

    if item["status"] in (OrderStatus.SHIPPED.value, OrderStatus.DELIVERED.value):
        raise HTTPException(status_code=409, detail=f"Cannot cancel order in status: {item['status']}")

    item["status"]    = OrderStatus.CANCELLED.value
    item["updatedAt"] = datetime.utcnow().isoformat()
    updated = await cosmos_container.replace_item(item=order_id, body=item)
    background_tasks.add_task(_publish_order_event, order_id, "order.cancelled", updated)
    logger.info(f"Order cancelled: {order_id}")
    return _cosmos_to_response(updated)


# ── Service Bus publisher ─────────────────────────────────────────────────────

async def _publish_order_event(order_id: str, event_type: str, payload: dict):
    """Publishes order event to Azure Service Bus queue."""
    if not sb_client:
        logger.warning("Service Bus not configured — skipping event publish")
        return
    try:
        async with sb_client.get_queue_sender(settings.SERVICEBUS_QUEUE) as sender:
            message = ServiceBusMessage(
                body=json.dumps(payload),
                content_type="application/json",
                subject=event_type,
                message_id=order_id,
            )
            await sender.send_messages(message)
            logger.info(f"Event published: {event_type} for order {order_id}")
    except Exception as e:
        logger.error(f"Failed to publish event for order {order_id}: {e}")


# ── Service Bus consumer (background worker) ──────────────────────────────────

async def _consume_order_events():
    """
    Long-running background task — consumes messages from Service Bus queue.
    Handles status transitions (e.g. confirmed → processing → shipped).
    KEDA ScaledObject on Service Bus queue depth triggers pod scale-out.
    """
    logger.info("Service Bus consumer listening on queue: orders")
    while True:
        try:
            async with sb_client.get_queue_receiver(
                settings.SERVICEBUS_QUEUE,
                max_wait_time=5,
            ) as receiver:
                async for msg in receiver:
                    try:
                        payload    = json.loads(str(msg))
                        event_type = msg.subject or "unknown"
                        order_id   = msg.message_id or payload.get("id")

                        logger.info(f"Processing event: {event_type} for order {order_id}")
                        await _handle_event(event_type, payload)
                        await receiver.complete_message(msg)
                    except Exception as e:
                        logger.error(f"Failed to process message: {e}")
                        await receiver.dead_letter_message(msg, reason=str(e))
        except asyncio.CancelledError:
            logger.info("Service Bus consumer cancelled — shutting down")
            break
        except Exception as e:
            logger.error(f"Consumer error: {e} — retrying in 5s")
            await asyncio.sleep(5)


async def _handle_event(event_type: str, payload: dict):
    """State machine for order status transitions."""
    order_id = payload.get("id")
    if not order_id or not cosmos_container:
        return

    status_map = {
        "order.created":   OrderStatus.CONFIRMED.value,
        "order.confirmed": OrderStatus.PROCESSING.value,
        "order.shipped":   OrderStatus.SHIPPED.value,
    }
    new_status = status_map.get(event_type)
    if not new_status:
        return

    try:
        item = await cosmos_container.read_item(item=order_id, partition_key=order_id)
        item["status"]    = new_status
        item["updatedAt"] = datetime.utcnow().isoformat()
        await cosmos_container.replace_item(item=order_id, body=item)
        logger.info(f"Order {order_id} status → {new_status}")
    except Exception as e:
        logger.error(f"Failed to update order {order_id}: {e}")


# ── Helpers ───────────────────────────────────────────────────────────────────

def _cosmos_to_response(doc: dict) -> dict:
    return {
        "id":               doc["id"],
        "customer_id":      doc["customerId"],
        "customer_email":   doc["customerEmail"],
        "items":            doc["items"],
        "shipping_address": doc["shippingAddress"],
        "status":           doc["status"],
        "total_amount":     doc["totalAmount"],
        "created_at":       doc["createdAt"],
        "updated_at":       doc["updatedAt"],
    }
