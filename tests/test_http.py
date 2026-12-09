import pytest
import requests
import responses
from skyflow.utils.http import RateLimiter, RateLimitExceeded, request_with_retry


class FakeClock:
    def __init__(self):
        self.now = 0.0
        self.sleeps = []

    def time(self):
        return self.now

    def sleep(self, s):
        self.sleeps.append(s)
        self.now += s


def test_rate_limiter_spaces_calls():
    c = FakeClock()
    rl = RateLimiter(10, clock=c.time, sleep=c.sleep)
    rl.wait()
    c.now += 3
    rl.wait()
    rl.wait()
    assert c.sleeps == [7, 10]


def test_per_minute():
    assert RateLimiter.per_minute(60).min_interval == 1.0


@responses.activate
def test_429_honours_opensky_retry_after_header():
    url = "https://api.example/x"
    responses.get(url, status=429, headers={"X-Rate-Limit-Retry-After-Seconds": "42"})
    responses.get(url, json={"ok": True})
    sleeps = []
    resp = request_with_retry(requests.Session(), "GET", url, sleep=sleeps.append)
    assert resp.json() == {"ok": True}
    assert sleeps == [42.0]


@responses.activate
def test_429_with_long_wait_raises_instead_of_blocking():
    url = "https://api.example/x"
    responses.get(url, status=429, headers={"X-Rate-Limit-Retry-After-Seconds": "86000"})
    with pytest.raises(RateLimitExceeded) as exc:
        request_with_retry(requests.Session(), "GET", url, sleep=lambda s: None, max_wait=900)
    assert exc.value.retry_after == 86000


@responses.activate
def test_5xx_backoff_then_give_up():
    url = "https://api.example/x"
    for _ in range(3):
        responses.get(url, status=503)
    sleeps = []
    with pytest.raises(requests.HTTPError):
        request_with_retry(
            requests.Session(), "GET", url, max_retries=2, backoff_factor=2, sleep=sleeps.append
        )
    assert sleeps == [1, 2]


@responses.activate
def test_ok_status_passthrough():
    url = "https://api.example/x"
    responses.get(url, status=404)
    assert request_with_retry(requests.Session(), "GET", url, ok_status=(200, 404)).status_code == 404


@responses.activate
def test_connection_error_retries():
    url = "https://api.example/x"
    responses.get(url, body=requests.ConnectionError("boom"))
    responses.get(url, json=[1])
    assert request_with_retry(requests.Session(), "GET", url, sleep=lambda s: None).json() == [1]
