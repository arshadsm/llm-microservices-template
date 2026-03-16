"""
LLM Inference Microservice
Stateless FastAPI service for LLM completions with multi-provider support,
async Kafka event publishing, JWT auth, and Redis response caching.
"""

import hashlib
import json
import logging
from typing import AsyncGenerator, Optional

from fastapi import FastAPI, HTTPException, Depends
from fastapi.responses import StreamingResponse
import redis.asyncio as redis

from app.core.auth import verify_jwt_token, TokenPayload
from app.core.config import settings
from app.core.kafka_producer import KafkaEventProducer
from app.llm.router import LLMRouter
from app.models.schemas import (
    CompletionRequest,
    CompletionResponse,
    StreamChunk,
)

logger = logging.getLogger(__name__)

app = FastAPI(title="LLM Inference Service", version="1.0.0")

# Global clients (initialized on startup)
llm_router: Optional[LLMRouter] = None
cache: Optional[redis.Redis] = None
kafka_producer: Optional[KafkaEventProducer] = None


@app.on_event("startup")
async def startup():
    global llm_router, cache, kafka_producer
    llm_router = LLMRouter()
    cache = redis.from_url(settings.REDIS_URL, decode_responses=True)
    kafka_producer = KafkaEventProducer(bootstrap_servers=settings.KAFKA_BROKERS)
    await kafka_producer.start()
    logger.info("LLM Inference Service started")


@app.on_event("shutdown")
async def shutdown():
    if kafka_producer:
        await kafka_producer.stop()
    if cache:
        await cache.aclose()


@app.post("/v1/completions", response_model=CompletionResponse)
async def complete(
    request: CompletionRequest,
    token: TokenPayload = Depends(verify_jwt_token),
):
    """
    LLM completion endpoint with Redis caching and Kafka event publishing.

    Flow:
    1. Check Redis cache (cache key = hash of model + messages)
    2. If miss → route to appropriate LLM provider
    3. Publish inference event to Kafka for async processing/logging
    4. Cache response with TTL
    5. Return structured response
    """
    cache_key = _build_cache_key(request)

    # Check cache first
    if settings.CACHE_ENABLED and not request.stream:
        cached = await cache.get(cache_key)
        if cached:
            logger.debug(f"Cache hit for key: {cache_key[:16]}...")
            return CompletionResponse(**json.loads(cached))

    # Route to LLM provider
    try:
        response = await llm_router.complete(request)
    except Exception as e:
        logger.error(f"LLM inference failed: {e}", exc_info=True)
        raise HTTPException(status_code=502, detail=f"LLM provider error: {str(e)}")

    # Publish to Kafka for async audit/monitoring
    await kafka_producer.publish(
        topic=settings.KAFKA_INFERENCE_TOPIC,
        event={
            "event_type": "llm_completion",
            "user_id": token.sub,
            "model": response.model,
            "prompt_tokens": response.usage.prompt_tokens,
            "completion_tokens": response.usage.completion_tokens,
            "latency_ms": response.latency_ms,
        },
    )

    # Cache response
    if settings.CACHE_ENABLED and not request.stream:
        await cache.setex(
            cache_key,
            settings.CACHE_TTL_SECONDS,
            response.model_dump_json(),
        )

    return response


@app.post("/v1/completions/stream")
async def complete_stream(
    request: CompletionRequest,
    token: TokenPayload = Depends(verify_jwt_token),
):
    """Streaming completion endpoint using Server-Sent Events."""
    request.stream = True

    async def event_generator() -> AsyncGenerator[str, None]:
        async for chunk in llm_router.stream(request):
            yield f"data: {chunk.model_dump_json()}\n\n"
        yield "data: [DONE]\n\n"

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={"X-Accel-Buffering": "no"},
    )


def _build_cache_key(request: CompletionRequest) -> str:
    """Build deterministic cache key from request parameters."""
    key_data = json.dumps(
        {
            "model": request.model,
            "messages": [m.dict() for m in request.messages],
            "temperature": request.temperature,
            "max_tokens": request.max_tokens,
        },
        sort_keys=True,
    )
    return f"llm:cache:{hashlib.sha256(key_data.encode()).hexdigest()}"
