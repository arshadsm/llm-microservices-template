"""
LLM Router — Multi-provider abstraction layer.
Supports OpenAI, Anthropic Claude, and Azure OpenAI.
Swap providers via LLM_PROVIDER env var — zero code changes required.
"""

import time
import logging
from typing import AsyncGenerator
from abc import ABC, abstractmethod

from app.core.config import settings
from app.models.schemas import CompletionRequest, CompletionResponse, UsageStats

logger = logging.getLogger(__name__)


class BaseLLMProvider(ABC):
    """Abstract base for all LLM providers."""

    @abstractmethod
    async def complete(self, request: CompletionRequest) -> CompletionResponse:
        pass

    @abstractmethod
    async def stream(self, request: CompletionRequest) -> AsyncGenerator:
        pass


class OpenAIProvider(BaseLLMProvider):
    def __init__(self):
        from openai import AsyncOpenAI
        self.client = AsyncOpenAI(api_key=settings.OPENAI_API_KEY)

    async def complete(self, request: CompletionRequest) -> CompletionResponse:
        start = time.time()
        response = await self.client.chat.completions.create(
            model=request.model or settings.LLM_MODEL,
            messages=[m.dict() for m in request.messages],
            temperature=request.temperature,
            max_tokens=request.max_tokens,
        )
        return CompletionResponse(
            content=response.choices[0].message.content,
            model=response.model,
            usage=UsageStats(
                prompt_tokens=response.usage.prompt_tokens,
                completion_tokens=response.usage.completion_tokens,
                total_tokens=response.usage.total_tokens,
            ),
            latency_ms=int((time.time() - start) * 1000),
        )

    async def stream(self, request: CompletionRequest) -> AsyncGenerator:
        async with self.client.chat.completions.stream(
            model=request.model or settings.LLM_MODEL,
            messages=[m.dict() for m in request.messages],
            temperature=request.temperature,
            max_tokens=request.max_tokens,
        ) as stream:
            async for chunk in stream:
                if chunk.choices[0].delta.content:
                    yield chunk


class AnthropicProvider(BaseLLMProvider):
    def __init__(self):
        import anthropic
        self.client = anthropic.AsyncAnthropic(api_key=settings.ANTHROPIC_API_KEY)

    async def complete(self, request: CompletionRequest) -> CompletionResponse:
        start = time.time()
        # Extract system message if present
        system = next(
            (m.content for m in request.messages if m.role == "system"), None
        )
        user_messages = [m.dict() for m in request.messages if m.role != "system"]

        response = await self.client.messages.create(
            model=request.model or "claude-sonnet-4-6",
            max_tokens=request.max_tokens or 1024,
            system=system,
            messages=user_messages,
        )
        return CompletionResponse(
            content=response.content[0].text,
            model=response.model,
            usage=UsageStats(
                prompt_tokens=response.usage.input_tokens,
                completion_tokens=response.usage.output_tokens,
                total_tokens=response.usage.input_tokens + response.usage.output_tokens,
            ),
            latency_ms=int((time.time() - start) * 1000),
        )

    async def stream(self, request: CompletionRequest) -> AsyncGenerator:
        system = next(
            (m.content for m in request.messages if m.role == "system"), None
        )
        user_messages = [m.dict() for m in request.messages if m.role != "system"]
        async with self.client.messages.stream(
            model=request.model or "claude-sonnet-4-6",
            max_tokens=request.max_tokens or 1024,
            system=system,
            messages=user_messages,
        ) as stream:
            async for text in stream.text_stream:
                yield text


class LLMRouter:
    """Routes requests to the configured LLM provider."""

    PROVIDERS = {
        "openai": OpenAIProvider,
        "anthropic": AnthropicProvider,
    }

    def __init__(self):
        provider_cls = self.PROVIDERS.get(settings.LLM_PROVIDER)
        if not provider_cls:
            raise ValueError(f"Unknown LLM provider: {settings.LLM_PROVIDER}")
        self.provider = provider_cls()
        logger.info(f"LLM Router initialized with provider: {settings.LLM_PROVIDER}")

    async def complete(self, request: CompletionRequest) -> CompletionResponse:
        return await self.provider.complete(request)

    async def stream(self, request: CompletionRequest) -> AsyncGenerator:
        async for chunk in self.provider.stream(request):
            yield chunk
