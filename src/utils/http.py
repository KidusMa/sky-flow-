"""HTTP helpers: a shared session with retries, polite rate limiting and Retry-After handling."""

from __future__ import annotations

import time
from collections.abc import Callable
from typing import Any

import requests
from skyflow.utils.config import load_settings
from skyflow.utils.logging import get_logger

log = get_logger(__name__)

RETRYABLE_STATUS = {429, 500, 502, 503, 504}


class RateLimitExceeded(RuntimeError):
    """Raised when a source asks us to wait longer than we are willing to (e.g. daily credits gone)."""

    def __init__(self, message: str, retry_after: float | None = None):
        super().__init__(message)
        self.retry_after = retry_after


class RateLimiter:
    """Enforces a minimum interval between calls (simple, deterministic, process-local)."""

    def __init__(
        self,
        min_interval: float,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ):
        self.min_interval = float(min_interval)
        self._clock, self._sleep = clock, sleep
        self._last: float | None = None

    @classmethod
    def per_minute(cls, calls: int, **kw: Any) -> RateLimiter:
        return cls(60.0 / max(calls, 1), **kw)

    def wait(self) -> None:
        now = self._clock()
        if self._last is not None:
            remaining = self.min_interval - (now - self._last)
            if remaining > 0:
                self._sleep(remaining)
                now = self._clock()
        self._last = now


def build_session(settings: dict[str, Any] | None = None) -> requests.Session:
    settings = settings or load_settings()
    s = requests.Session()
    s.headers["User-Agent"] = settings["http"]["user_agent"]
    return s


def retry_after_seconds(resp: requests.Response) -> float | None:
    for header in ("X-Rate-Limit-Retry-After-Seconds", "Retry-After"):
        value = resp.headers.get(header)
        if value:
            try:
                return float(value)
            except ValueError:
                continue
    return None


def request_with_retry(
    session: requests.Session,
    method: str,
    url: str,
    *,
    max_retries: int = 5,
    backoff_factor: float = 2.0,
    max_wait: float = 900.0,
    timeout: float = 60.0,
    limiter: RateLimiter | None = None,
    sleep: Callable[[float], None] = time.sleep,
    ok_status: tuple[int, ...] = (200,),
    **kwargs: Any,
) -> requests.Response:
    """Perform a request, retrying transient failures with exponential backoff.

    429s honour ``X-Rate-Limit-Retry-After-Seconds`` / ``Retry-After``. If the server asks for a
    wait longer than ``max_wait`` we raise :class:`RateLimitExceeded` instead of blocking a worker.
    Statuses in ``ok_status`` are returned to the caller (e.g. OpenSky's 404 = "no flights").
    """
    attempt = 0
    while True:
        if limiter:
            limiter.wait()
        try:
            resp = session.request(method, url, timeout=timeout, **kwargs)
        except (requests.ConnectionError, requests.Timeout) as exc:
            if attempt >= max_retries:
                raise
            wait = backoff_factor**attempt
            log.warning("%s %s failed (%s); retry %d in %.1fs", method, url, exc, attempt + 1, wait)
            sleep(wait)
            attempt += 1
            continue

        if resp.status_code in ok_status:
            return resp
        if resp.status_code in RETRYABLE_STATUS and attempt < max_retries:
            wait = retry_after_seconds(resp) if resp.status_code == 429 else None
            wait = wait if wait is not None else backoff_factor**attempt
            if wait > max_wait:
                raise RateLimitExceeded(
                    f"{url} rate limited; server asks to wait {wait:.0f}s (> {max_wait:.0f}s budget)",
                    retry_after=wait,
                )
            log.warning("%s %s -> %s; retry %d in %.1fs", method, url, resp.status_code, attempt + 1, wait)
            sleep(wait)
            attempt += 1
            continue
        resp.raise_for_status()
        return resp  # non-error status outside ok_status (e.g. 204)
