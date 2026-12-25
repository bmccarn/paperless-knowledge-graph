"""Shared retry utilities with exponential backoff for transient errors."""

import asyncio
import functools
import logging
import random
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

import httpx
from openai import (APIConnectionError, APITimeoutError, DefaultAsyncHttpxClient, RateLimitError,
                    APIStatusError, Timeout)

from app.config import settings

logger = logging.getLogger(__name__)


class _DeadlineClient(DefaultAsyncHttpxClient):
    """httpx times each network wait, not the request, so a response that trickles in can outlast the
    setting. This caps the whole request (non-streaming: body included)."""

    def __init__(self, deadline: float, **kwargs):
        super().__init__(**kwargs)
        self._deadline = deadline

    async def send(self, request, **kwargs):
        try:
            async with asyncio.timeout(self._deadline):
                return await super().send(request, **kwargs)
        except TimeoutError:
            raise httpx.ReadTimeout("model call deadline", request=request) from None


def model_client_options() -> dict:
    """Options for every model client: one deadline per call, and no SDK retries.

    Retries belong to the caller (`retry_with_backoff`), so an operation never multiplies the two.
    """
    deadline = settings.model_call_timeout_seconds
    return {"timeout": Timeout(deadline, connect=5.0), "max_retries": 0, "http_client": _DeadlineClient(deadline)}


# Short waits between attempts, for callers that a reader is waiting on.
QUICK_BACKOFF = {"base_delay": 0.5, "max_delay": 4.0}


class QuestionDeadlineExceeded(APITimeoutError):
    """The budget of a whole question ended; a single request timing out is a plain APITimeoutError."""


def one_model_deadline(method):
    """Give an async method one deadline for everything it does, so the stages inside it share one budget:
    each attempt, the waits between attempts and any fallback call. Expiry raises APITimeoutError, as a
    single stalled request does, and so does a result that arrives after the deadline because a busy event
    loop could not fire the timer first. Each call starts its own budget; concurrent calls do not share one."""
    @functools.wraps(method)
    async def wrapper(*args, **kwargs):
        loop = asyncio.get_running_loop()
        deadline = loop.time() + settings.model_call_timeout_seconds
        scope = asyncio.timeout_at(deadline)
        expired = lambda: QuestionDeadlineExceeded(request=httpx.Request("POST", settings.litellm_url))
        try:
            async with scope:
                result = await method(*args, **kwargs)
        except Exception as exc:
            # An error raised while the deadline cancelled the work, or after it passed, is the deadline's failure.
            if scope.expired() or loop.time() >= deadline:
                raise expired() from exc
            raise
        if loop.time() >= deadline:
            raise expired()
        return result
    return wrapper

# Transient HTTP status codes worth retrying
_TRANSIENT_STATUS_CODES = {429, 500, 502, 503, 504}


def is_transient_provider_error(exc: Exception) -> bool:
    """Classify typed provider failures without inspecting private exception text."""
    if isinstance(exc, (APIConnectionError, APITimeoutError, RateLimitError)):
        return True
    return isinstance(exc, APIStatusError) and exc.status_code in _TRANSIENT_STATUS_CODES


def _is_transient(exc: Exception) -> bool:
    """Check if an exception is transient and worth retrying."""
    if is_transient_provider_error(exc):
        return True
    if isinstance(exc, APIStatusError):
        # A typed HTTP status decides, not its message text. 408, 409 and any 5xx are the statuses the SDK retried.
        return exc.status_code in (408, 409) or exc.status_code >= 500
    if isinstance(exc, (ConnectionError, TimeoutError, OSError)):
        return True
    # asyncpg / neo4j transient connection errors
    exc_name = type(exc).__name__
    if any(keyword in exc_name for keyword in (
        "ConnectionRefused", "ConnectionReset", "InterfaceError",
        "ConnectionDoesNotExist", "ServiceUnavailable", "SessionExpired",
    )):
        return True
    exc_str = str(exc).lower()
    # The database rolls back the transaction it picks as a deadlock victim.
    if any(kw in exc_str for kw in ("connection", "timeout", "unavailable", "reset", "refused", "deadlock")):
        return True
    return False


async def retry_with_backoff(
    fn,
    max_retries: int = 3,
    base_delay: float = 2.0,
    max_delay: float = 30.0,
    operation: str = "",
    redact: bool = False,
):
    """Retry an async callable with exponential backoff + jitter.
    
    Only retries transient errors; non-transient errors are raised immediately.
    `redact` keeps the error text out of the log: only the exception type and HTTP status.
    """
    for attempt in range(max_retries + 1):
        try:
            return await fn()
        except Exception as e:
            if not _is_transient(e):
                raise
            if attempt == max_retries:
                raise
            delay = min(base_delay * (2 ** attempt) + random.uniform(0, 1), max_delay)
            # The provider's own wait, as the SDK honored it (up to 60 s); a caller's deadline still bounds it.
            try:
                header = e.response.headers["retry-after"]
                try:
                    asked = float(header)
                except ValueError:  # an HTTP date; the asctime form carries no zone and means UTC
                    when = parsedate_to_datetime(header)
                    asked = (when.replace(tzinfo=when.tzinfo or timezone.utc) - datetime.now(timezone.utc)).total_seconds()
            except (AttributeError, KeyError, TypeError, ValueError):
                asked = 0
            if 0 < asked <= 60:
                delay = asked
            op_str = f" [{operation}]" if operation else ""
            reason = f"{type(e).__name__} {getattr(e, 'status_code', '')}".strip() if redact else e
            logger.warning(
                f"Attempt {attempt + 1}/{max_retries + 1}{op_str} failed: {reason}. "
                f"Retrying in {delay:.1f}s..."
            )
            await asyncio.sleep(delay)


async def retry_db(fn, operation: str = ""):
    """Retry a DB operation with shorter backoff (2 attempts, 1s base delay)."""
    return await retry_with_backoff(
        fn, max_retries=2, base_delay=1.0, max_delay=5.0, operation=operation
    )
