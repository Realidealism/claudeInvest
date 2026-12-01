import time
import random
import requests
from functools import wraps
from urllib3.util.ssl_ import create_urllib3_context

# Shared session for connection reuse
_session = None

DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/120.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json, text/html, */*",
    "Accept-Language": "zh-TW,zh;q=0.9,en-US;q=0.8,en;q=0.7",
}

# Track last request time per domain to enforce minimum interval
_last_request_time: dict[str, float] = {}

# Minimum interval between requests to the same domain (seconds)
MIN_INTERVAL = 5.0
# Random jitter added on top of minimum interval (seconds)
MAX_JITTER = 2.0
# Max retries on failure
MAX_RETRIES = 3
# Base wait time for exponential backoff (seconds)
BACKOFF_BASE = 5.0


def _get_domain(url: str) -> str:
    """Extract domain from URL for per-domain rate limiting."""
    from urllib.parse import urlparse
    return urlparse(url).netloc


def _wait_for_rate_limit(domain: str):
    """Enforce minimum interval between requests to the same domain."""
    now = time.time()
    last = _last_request_time.get(domain, 0)
    elapsed = now - last

    required = MIN_INTERVAL + random.uniform(0, MAX_JITTER)
    if elapsed < required:
        wait = required - elapsed
        time.sleep(wait)

    _last_request_time[domain] = time.time()


def get_session() -> requests.Session:
    """Get or create a shared requests session."""
    global _session
    if _session is None:
        _session = requests.Session()
        _session.headers.update(DEFAULT_HEADERS)
    return _session


MOPS_HOST = "https://mopsov.twse.com.tw/"


class _MopsAdapter(requests.adapters.HTTPAdapter):
    """Some connections to mopsov only agree on TLS 1.2 with AES256-GCM-SHA384
    (RSA key exchange), which Python's default cipher list leaves out: they
    died with SSLV3_ALERT_HANDSHAKE_FAILURE from 2026-11-30 on. Certificate and
    hostname checks and the security level stay as they were."""

    def init_poolmanager(self, *args, **kwargs):
        context = create_urllib3_context()
        # requests loads its CA bundle only into its own default context.
        context.load_verify_locations(requests.certs.where())
        ciphers = [c["name"] for c in context.get_ciphers() if c["protocol"] != "TLSv1.3"]
        context.set_ciphers(":".join(ciphers + ["AES256-GCM-SHA384"]))
        super().init_poolmanager(*args, ssl_context=context, **kwargs)


def mops_session() -> requests.Session:
    """A new session that can reach every mopsov.twse.com.tw node."""
    session = requests.Session()
    session.headers.update(DEFAULT_HEADERS)
    session.mount(MOPS_HOST, _MopsAdapter())
    return session


def fetch(url: str, params: dict = None, timeout: int = 30) -> requests.Response | None:
    """
    Fetch URL with rate limiting, retry, and exponential backoff.
    Returns Response on success, None on failure.
    """
    domain = _get_domain(url)
    session = get_session()

    for attempt in range(MAX_RETRIES):
        try:
            _wait_for_rate_limit(domain)
            resp = session.get(url, params=params, timeout=timeout)
            resp.raise_for_status()
            return resp

        except requests.exceptions.HTTPError as e:
            # Not `if e.response`: a Response is falsy for every 4xx/5xx, which
            # is exactly when HTTPError is raised, so status was always None
            # and the 429/503 branch below never ran.
            status = e.response.status_code if e.response is not None else None
            print(f"  HTTP {status} on attempt {attempt + 1}: {e}")

            if attempt == MAX_RETRIES - 1:
                return None
            # 429 Too Many Requests or 503: back off aggressively
            if status in (429, 503):
                wait = BACKOFF_BASE * (2 ** attempt) + random.uniform(1, 3)
                print(f"  Rate limited. Waiting {wait:.1f}s ...")
                time.sleep(wait)
            else:
                time.sleep(BACKOFF_BASE)

        except requests.exceptions.ConnectionError as e:
            print(f"  Connection error on attempt {attempt + 1}: {e}")
            if attempt < MAX_RETRIES - 1:
                wait = BACKOFF_BASE * (2 ** attempt)
                time.sleep(wait)
            else:
                return None

        except requests.exceptions.Timeout:
            print(f"  Timeout on attempt {attempt + 1}")
            if attempt < MAX_RETRIES - 1:
                time.sleep(BACKOFF_BASE)
            else:
                return None

    return None


def post(url: str, data: dict = None, timeout: int = 30) -> requests.Response | None:
    """
    POST with rate limiting, retry, and exponential backoff.
    Returns Response on success, None on failure. Mirrors fetch() but for
    form POSTs that return non-JSON bodies (e.g. TAIFEX CSV downloads).
    """
    domain = _get_domain(url)
    session = get_session()

    for attempt in range(MAX_RETRIES):
        try:
            _wait_for_rate_limit(domain)
            resp = session.post(url, data=data, timeout=timeout)
            resp.raise_for_status()
            return resp

        except requests.exceptions.HTTPError as e:
            status = e.response.status_code if e.response is not None else None
            print(f"  HTTP {status} on attempt {attempt + 1}: {e}")
            if attempt == MAX_RETRIES - 1:
                return None
            if status in (429, 503):
                wait = BACKOFF_BASE * (2 ** attempt) + random.uniform(1, 3)
                print(f"  Rate limited. Waiting {wait:.1f}s ...")
                time.sleep(wait)
            else:
                time.sleep(BACKOFF_BASE)

        except requests.exceptions.ConnectionError as e:
            print(f"  Connection error on attempt {attempt + 1}: {e}")
            if attempt < MAX_RETRIES - 1:
                time.sleep(BACKOFF_BASE * (2 ** attempt))
            else:
                return None

        except requests.exceptions.Timeout:
            print(f"  Timeout on attempt {attempt + 1}")
            if attempt < MAX_RETRIES - 1:
                time.sleep(BACKOFF_BASE)
            else:
                return None

    return None


def fetch_json(url: str, params: dict = None, timeout: int = 30) -> dict | None:
    """Fetch URL and parse JSON. Returns dict on success, None on failure."""
    resp = fetch(url, params=params, timeout=timeout)
    if resp is None:
        return None
    try:
        return resp.json()
    except ValueError as e:
        print(f"  JSON parse error: {e}")
        return None


def post_json(url: str, data: dict = None, timeout: int = 30) -> dict | None:
    """POST with rate limiting, retry, and exponential backoff. Returns parsed JSON or None."""
    domain = _get_domain(url)
    session = get_session()

    for attempt in range(MAX_RETRIES):
        try:
            _wait_for_rate_limit(domain)
            resp = session.post(url, data=data, timeout=timeout)
            resp.raise_for_status()
            return resp.json()

        except requests.exceptions.HTTPError as e:
            status = e.response.status_code if e.response is not None else None
            print(f"  HTTP {status} on attempt {attempt + 1}: {e}")
            if attempt == MAX_RETRIES - 1:
                return None
            if status in (429, 503):
                wait = BACKOFF_BASE * (2 ** attempt) + random.uniform(1, 3)
                print(f"  Rate limited. Waiting {wait:.1f}s ...")
                time.sleep(wait)
            else:
                time.sleep(BACKOFF_BASE)

        except requests.exceptions.ConnectionError as e:
            print(f"  Connection error on attempt {attempt + 1}: {e}")
            if attempt < MAX_RETRIES - 1:
                time.sleep(BACKOFF_BASE * (2 ** attempt))
            else:
                return None

        except requests.exceptions.Timeout:
            print(f"  Timeout on attempt {attempt + 1}")
            if attempt < MAX_RETRIES - 1:
                time.sleep(BACKOFF_BASE)
            else:
                return None

        except ValueError as e:
            print(f"  JSON parse error: {e}")
            return None

    return None


def post_json_retry(
    url: str,
    data: dict = None,
    timeout: int = 30,
    retries: int = 2,
    wait: float = 10,
    validate=None,
) -> dict | None:
    """POST JSON with retry on soft failures (HTTP 200 but invalid data)."""
    result = None
    for attempt in range(retries + 1):
        result = post_json(url, data=data, timeout=timeout)
        if result is not None and (validate is None or validate(result)):
            return result
        if attempt < retries:
            print(f"  [RETRY] Soft failure (attempt {attempt + 1}/{retries + 1}), "
                  f"retrying in {wait}s ...")
            time.sleep(wait)
    return result


# Soft-failure retry settings
SOFT_RETRY_COUNT = 2
SOFT_RETRY_WAIT  = 10  # seconds


def fetch_json_retry(
    url: str,
    params: dict = None,
    timeout: int = 30,
    retries: int = SOFT_RETRY_COUNT,
    wait: float = SOFT_RETRY_WAIT,
    validate=None,
) -> dict | None:
    """
    Fetch JSON with retry on soft failures (HTTP 200 but invalid data).

    validate(data) -> bool: returns True if the response is considered valid.
    When validate is given and the fetched data fails validation, the call is
    retried up to `retries` times (total attempts = retries + 1).
    """
    data = None
    for attempt in range(retries + 1):
        data = fetch_json(url, params=params, timeout=timeout)
        if data is not None and (validate is None or validate(data)):
            return data
        if attempt < retries:
            print(f"  [RETRY] Soft failure (attempt {attempt + 1}/{retries + 1}), "
                  f"retrying in {wait}s ...")
            time.sleep(wait)
    return data