"""HTTP helpers with browser-like headers and retries with exponential backoff.

NSE rejects plain scripted requests, so every NSE call goes through a session
that sends browser headers and first visits the home page to pick up cookies.
"""

from __future__ import annotations

import logging
import time

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from extractors.common.config import get_settings

log = logging.getLogger(__name__)

BROWSER_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/131.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-IN,en;q=0.9",
    "Accept-Encoding": "gzip, deflate",
    "Connection": "keep-alive",
    "Referer": "https://www.nseindia.com/",
}

NSE_HOME = "https://www.nseindia.com"


class SourceNotPublished(Exception):
    """The source returned 404: the file does not exist (yet) for that date."""


def build_session(max_retries: int | None = None) -> requests.Session:
    """A session that retries 429/5xx and connection errors with exponential backoff."""
    settings = get_settings()
    retries = Retry(
        total=max_retries if max_retries is not None else settings.http_max_retries,
        backoff_factor=2,  # 0, 2, 4, 8, 16 ... seconds
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset({"GET", "HEAD"}),
        respect_retry_after_header=True,
        raise_on_status=False,
    )
    session = requests.Session()
    session.headers.update(BROWSER_HEADERS)
    adapter = HTTPAdapter(max_retries=retries)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def polite_session(user_agent: str = "MarketPulseIndia/0.1 (learning project)") -> requests.Session:
    """Plain session with an honest User-Agent and the same retry policy, for sources that
    publish data for programs (RBI, MoSPI, RSS). Never used to get around a block."""
    session = build_session()
    session.headers.clear()
    session.headers.update({"User-Agent": user_agent, "Accept": "*/*"})
    return session


def nse_session() -> requests.Session:
    """Session primed with NSE cookies. Cookie warm-up failures are logged, not fatal."""
    session = build_session()
    try:
        session.get(NSE_HOME, timeout=get_settings().http_timeout)
        time.sleep(1)  # be polite between the warm-up and the real request
    except requests.RequestException as exc:  # pragma: no cover - network dependent
        log.warning("NSE cookie warm-up failed: %s", exc)
    return session


def download_bytes(session: requests.Session, url: str) -> bytes:
    """GET a URL and return the body. Raises SourceNotPublished on 404."""
    resp = session.get(url, timeout=get_settings().http_timeout)
    if resp.status_code == 404:
        raise SourceNotPublished(url)
    resp.raise_for_status()
    return resp.content
