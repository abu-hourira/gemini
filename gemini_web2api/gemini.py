"""Gemini StreamGenerate protocol implementation with httpx streaming, cookie rotation, and BL auto-update."""
import json
import time
import uuid
import re
import urllib.request
import urllib.parse
import ssl
import os
import hashlib
import threading
import random
from pathlib import Path
from typing import Optional, List, Dict, Any, Tuple
from dataclasses import dataclass, field

try:
    import httpx
    HAS_HTTPX = True
except ImportError:
    HAS_HTTPX = False

from .config import CONFIG

_ssl_ctx = None
_httpx_client = None
_config_lock = threading.RLock()


def log(msg: str):
    if CONFIG["log_requests"]:
        import sys
        sys.stderr.write(f"[{time.strftime('%H:%M:%S')}] {msg}\n")
        sys.stderr.flush()


# ─── Cookie Rotation Manager ───

@dataclass
class CookieEntry:
    """Represents a single cookie with health tracking."""
    cookie_str: str
    sapisid: Optional[str]
    source: str  # file path or "anonymous"
    xsrf_token: Optional[str] = None
    gemini_bl: Optional[str] = None
    failures: int = 0
    last_used: float = 0
    last_success: float = 0
    healthy: bool = True
    lock: threading.Lock = field(default_factory=threading.Lock)

    def record_success(self):
        with self.lock:
            self.failures = 0
            self.last_success = time.time()
            self.healthy = True

    def record_failure(self, max_failures: int = 3) -> bool:
        """Returns True if cookie should be marked unhealthy."""
        with self.lock:
            self.failures += 1
            if self.failures >= max_failures:
                self.healthy = False
                return True
            return False

    def is_healthy(self) -> bool:
        with self.lock:
            return self.healthy


class CookieRotationManager:
    """Manages multiple cookies with rotation strategies and health tracking."""

    def __init__(self):
        self._cookies: List[CookieEntry] = []
        self._index = 0
        self._lock = threading.RLock()
        self._strategy = CONFIG.get("cookie_rotation_strategy", "round_robin")
        self._health_check_enabled = CONFIG.get("cookie_health_check", True)
        self._max_failures = CONFIG.get("cookie_max_failures", 3)
        self._initialized = False

    def initialize(self):
        """Load cookies from cookie_file or cookie_dir."""
        with self._lock:
            if self._initialized:
                return
            self._load_cookies()
            self._initialized = True
            if self._cookies:
                log(f"Cookie rotation initialized: {len(self._cookies)} cookie(s), strategy={self._strategy}")
            else:
                log("No cookies configured, running in anonymous mode")

    def _load_cookies(self):
        """Load cookies from file or directory."""
        cookie_file = CONFIG.get("cookie_file")
        cookie_dir = CONFIG.get("cookie_dir")

        if cookie_file and os.path.exists(cookie_file):
            self._add_cookie_from_file(cookie_file)
        elif cookie_dir and os.path.isdir(cookie_dir):
            for ext in (".txt", ".json"):
                for path in Path(cookie_dir).glob(f"*{ext}"):
                    self._add_cookie_from_file(str(path))
        else:
            # Anonymous mode - no cookies
            self._cookies.append(CookieEntry(
                cookie_str="",
                sapisid=None,
                source="anonymous"
            ))

    def _add_cookie_from_file(self, path: str):
        try:
            with open(path, "r") as f:
                content = f.read().strip()
            if content.startswith("{"):
                data = json.loads(content)
                cookie_str = data.get("cookie", "")
                sapisid = data.get("sapisid", "")
                xsrf_token = data.get("xsrf_token", "")
                gemini_bl = data.get("gemini_bl", "")
            else:
                cookie_str = content
                pairs = dict(p.split("=", 1) for p in cookie_str.split("; ") if "=" in p)
                sapisid = pairs.get("SAPISID", "")
                xsrf_token = ""
                gemini_bl = ""
            if cookie_str:
                self._cookies.append(CookieEntry(
                    cookie_str=cookie_str,
                    sapisid=sapisid if sapisid else None,
                    source=path,
                    xsrf_token=xsrf_token if xsrf_token else None,
                    gemini_bl=gemini_bl if gemini_bl else None
                ))
        except Exception as e:
            log(f"Failed to load cookie from {path}: {e}")

    def get_cookie(self) -> CookieEntry:
        """Get next cookie based on rotation strategy."""
        with self._lock:
            self.initialize()
            healthy_cookies = [c for c in self._cookies if c.is_healthy()]

            if not healthy_cookies:
                # All cookies unhealthy, reset and try again
                log("All cookies unhealthy, resetting health status")
                for c in self._cookies:
                    c.healthy = True
                    c.failures = 0
                healthy_cookies = self._cookies

            if self._strategy == "random":
                return random.choice(healthy_cookies)

            # Round-robin (default)
            cookie = healthy_cookies[self._index % len(healthy_cookies)]
            self._index += 1
            cookie.last_used = time.time()
            return cookie

    def record_result(self, source: str, success: bool):
        """Record success/failure for a cookie source."""
        with self._lock:
            for cookie in self._cookies:
                if cookie.source == source:
                    if success:
                        cookie.record_success()
                    else:
                        if cookie.record_failure(self._max_failures):
                            log(f"Cookie marked unhealthy: {source} (failures={cookie.failures})")
                    break

    def get_stats(self) -> List[Dict[str, Any]]:
        """Get cookie statistics for monitoring."""
        with self._lock:
            self.initialize()
            return [
                {
                    "source": c.source,
                    "healthy": c.healthy,
                    "failures": c.failures,
                    "last_used": c.last_used,
                    "last_success": c.last_success,
                }
                for c in self._cookies
            ]


_cookie_manager = CookieRotationManager()


def load_cookie() -> Tuple[str, Optional[str]]:
    """Get next cookie from rotation manager."""
    cookie = _cookie_manager.get_cookie()
    return cookie.cookie_str, cookie.sapisid


def record_cookie_result(success: bool):
    """Record request result for current cookie (called after request)."""
    # We need to track which cookie was used - for now, we'll use a thread-local
    # This is a simplified approach; in production, pass the cookie entry through the call chain
    pass  # Will be enhanced when we integrate with request flow


# ─── BL Auto-Update ───

_bl_update_thread: Optional[threading.Thread] = None
_bl_update_stop = threading.Event()
_bl_last_update = 0
_bl_update_lock = threading.Lock()


def fetch_latest_bl() -> Optional[str]:
    """Fetch the latest gemini_bl from gemini.google.com page."""
    try:
        req = urllib.request.Request(
            "https://gemini.google.com/app",
            headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
        )
        ctx = _get_ssl_ctx()
        proxy = CONFIG.get("proxy")
        if proxy:
            opener = urllib.request.build_opener(
                urllib.request.ProxyHandler({"http": proxy, "https": proxy}),
                urllib.request.HTTPSHandler(context=ctx)
            )
            resp = opener.open(req, timeout=15)
        else:
            resp = urllib.request.urlopen(req, context=ctx, timeout=15)
        html = resp.read().decode("utf-8", errors="replace")
        m = re.search(r'(boq_assistant-bard-web-server_\d+\.\d+_p\d+)', html)
        if m:
            return m.group(1)
    except Exception as e:
        log(f"BL auto-update fetch failed: {e}")
    return None


def update_bl_if_needed() -> bool:
    """Attempt to fetch and update gemini_bl. Returns True if updated."""
    global _bl_last_update
    new_bl = fetch_latest_bl()
    if new_bl and new_bl != CONFIG["gemini_bl"]:
        with _config_lock:
            log(f"BL auto-updated: {CONFIG['gemini_bl']} -> {new_bl}")
            CONFIG["gemini_bl"] = new_bl
            _bl_last_update = time.time()
        return True
    return False


def _bl_update_worker():
    """Background worker for periodic BL updates."""
    interval = CONFIG.get("bl_update_interval_sec", 3600)
    while not _bl_update_stop.wait(interval):
        try:
            update_bl_if_needed()
        except Exception as e:
            log(f"BL auto-update error: {e}")


def start_bl_auto_update():
    """Start the BL auto-update background thread."""
    global _bl_update_thread
    if not CONFIG.get("bl_auto_update", True):
        return
    if _bl_update_thread and _bl_update_thread.is_alive():
        return
    _bl_update_stop.clear()
    _bl_update_thread = threading.Thread(target=_bl_update_worker, daemon=True, name="bl-auto-update")
    _bl_update_thread.start()
    log("BL auto-update started")


def stop_bl_auto_update():
    """Stop the BL auto-update background thread."""
    global _bl_update_thread
    _bl_update_stop.set()
    if _bl_update_thread:
        _bl_update_thread.join(timeout=5)
        _bl_update_thread = None
    log("BL auto-update stopped")


# ─── HTTP Client with Connection Pooling ───

def _get_ssl_ctx():
    global _ssl_ctx
    if _ssl_ctx is None:
        _ssl_ctx = ssl.create_default_context()
    return _ssl_ctx


def _get_httpx_client() -> Optional[httpx.Client]:
    """Get or create shared httpx client with connection pooling."""
    global _httpx_client
    if _httpx_client is None and HAS_HTTPX:
        proxy = CONFIG.get("proxy")
        limits = httpx.Limits(
            max_connections=100,
            max_keepalive_connections=20,
            keepalive_expiry=30.0
        )
        transport = httpx.HTTPTransport(proxy=proxy, limits=limits) if proxy else httpx.HTTPTransport(limits=limits)
        _httpx_client = httpx.Client(
            transport=transport,
            timeout=CONFIG["request_timeout_sec"],
            verify=True,
            follow_redirects=True
        )
    return _httpx_client


def close_httpx_client():
    """Close the shared httpx client (for graceful shutdown)."""
    global _httpx_client
    if _httpx_client:
        _httpx_client.close()
        _httpx_client = None


# ─── Core Functions ───

def make_sapisidhash(sapisid: str) -> str:
    ts = int(time.time())
    h = hashlib.sha1(f"{ts} {sapisid} https://gemini.google.com".encode()).hexdigest()
    return f"SAPISIDHASH {ts}_{h}"


def _account_prefix() -> str:
    """Return the Gemini account path prefix for non-default Google accounts."""
    auth_user = CONFIG.get("auth_user")
    if auth_user is None or auth_user == "":
        return ""
    return f"/u/{auth_user}"


def _build_headers(cookie_entry: CookieEntry) -> dict:
    """Build request headers with given cookie entry."""
    account_prefix = _account_prefix()
    headers = {
        "Content-Type": "application/x-www-form-urlencoded",
        "Origin": "https://gemini.google.com",
        "Referer": f"https://gemini.google.com{account_prefix}/app",
        "X-Same-Domain": "1",
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
    }
    if account_prefix:
        headers["X-Goog-AuthUser"] = str(CONFIG["auth_user"])
    if cookie_entry.cookie_str:
        headers["Cookie"] = cookie_entry.cookie_str
    if cookie_entry.sapisid:
        headers["Authorization"] = make_sapisidhash(cookie_entry.sapisid)
    return headers


def _apply_chat_persistence_flags(inner: list) -> None:
    """Apply Gemini Web persistence flags to an outgoing request payload."""
    if CONFIG.get("temporary_chats", False):
        inner[41] = [1]
        inner[45] = 1
    else:
        inner[41] = [2]


def _build_payload(prompt: str, model_id: int, think_mode: int, file_refs: list = None, extra_fields: dict = None, cookie_entry: CookieEntry = None) -> str:
    inner = [None] * 102
    if file_refs:
        refs = [[None, None, ref] for ref in file_refs]
        inner[0] = [prompt, 0, None, refs, None, None, 0]
    else:
        inner[0] = [prompt, 0, None, None, None, None, 0]
    inner[1] = ["en"]
    inner[2] = ["", "", "", None, None, None, None, None, None, ""]
    inner[6] = [0]
    inner[7] = 1
    inner[10] = 1
    inner[11] = 0
    inner[17] = [[think_mode]]
    inner[18] = 0
    inner[27] = 1
    inner[30] = [4]
    _apply_chat_persistence_flags(inner)
    inner[53] = 0
    inner[59] = str(uuid.uuid4())
    inner[61] = []
    inner[68] = 1
    inner[79] = model_id
    if extra_fields:
        for k, v in extra_fields.items():
            inner[k] = v
    outer = [None, json.dumps(inner)]
    params = {"f.req": json.dumps(outer)}
    xsrf = cookie_entry.xsrf_token if cookie_entry else CONFIG.get("xsrf_token")
    if xsrf:
        params["at"] = xsrf
    return urllib.parse.urlencode(params)


def _get_url(cookie_entry: CookieEntry) -> str:
    reqid = int(time.time()) % 1000000
    account_prefix = _account_prefix()
    bl = cookie_entry.gemini_bl or CONFIG['gemini_bl']
    return (
        f"https://gemini.google.com{account_prefix}/_/BardChatUi/data/"
        "assistant.lamda.BardFrontendService/StreamGenerate"
        f"?bl={bl}&hl=en&_reqid={reqid}&rt=c"
    )


def clean_text(text: str, strip: bool = True) -> str:
    text = re.sub(
        r'```(?:python|javascript|text)\?code_(?:reference|stdout)&code_event_index=\d+\n.*?```\n?',
        '', text, flags=re.DOTALL
    )
    text = re.sub(r'http://googleusercontent\.com/card_content/\d+\n?', '', text)
    return text.strip() if strip else text


def _extract_texts_from_line(line: str) -> list:
    """Parse a single wrb.fr line and return list of text strings found."""
    if '"wrb.fr"' not in line or len(line) < 200:
        return []
    try:
        arr = json.loads(line)
        inner_str = arr[0][2]
        if not inner_str or len(inner_str) < 50:
            return []
        inner = json.loads(inner_str)
        if not (isinstance(inner, list) and len(inner) > 4 and inner[4]):
            return []
        texts = []
        for part in inner[4]:
            if isinstance(part, list) and len(part) > 1 and part[1] and isinstance(part[1], list):
                for t in part[1]:
                    if isinstance(t, str) and t:
                        texts.append(t)
        return texts
    except (json.JSONDecodeError, IndexError, TypeError):
        return []


def extract_response_text(raw: str) -> str:
    """Parse full response to get final text."""
    bard_err = re.search(r'BardErrorInfo\s*\[(\d+)\]', raw)
    if bard_err:
        raise RuntimeError(f"Gemini upstream rejected request: BardErrorInfo [{bard_err.group(1)}]")
    last_text = ""
    for line in raw.split("\n"):
        for t in _extract_texts_from_line(line):
            if len(t) > len(last_text):
                last_text = t
    return clean_text(last_text)


# ─── Request Execution with Cookie Tracking ───

class RequestContext:
    """Context for a single request to track cookie usage."""
    def __init__(self, cookie: CookieEntry):
        self.cookie = cookie
        self.start_time = time.time()


# Thread-local storage for request context
_request_local = threading.local()


def _execute_with_cookie_tracking(func, *args, **kwargs):
    """Execute a function with cookie tracking."""
    cookie = _cookie_manager.get_cookie()
    ctx = RequestContext(cookie)
    _request_local.ctx = ctx
    try:
        result = func(*args, cookie_entry=cookie, **kwargs)
        cookie.record_success()
        return result
    except Exception as e:
        should_disable = cookie.record_failure(_cookie_manager._max_failures)
        if should_disable:
            log(f"Cookie disabled due to repeated failures: {cookie.source}")
        raise
    finally:
        if hasattr(_request_local, 'ctx'):
            del _request_local.ctx


def generate(prompt: str, model_id: int, think_mode: int, file_refs: list = None, extra_fields: dict = None) -> str:
    """Non-streaming generation with retry and cookie rotation."""
    def _do_generate(cookie_entry: CookieEntry) -> str:
        body = _build_payload(prompt, model_id, think_mode, file_refs, extra_fields, cookie_entry).encode()
        url = _get_url(cookie_entry)
        headers = _build_headers(cookie_entry)
        ctx = _get_ssl_ctx()
        proxy = CONFIG.get("proxy")

        last_err = None
        for attempt in range(CONFIG["retry_attempts"]):
            try:
                req = urllib.request.Request(url, data=body, headers=headers, method="POST")
                if proxy:
                    opener = urllib.request.build_opener(
                        urllib.request.ProxyHandler({"http": proxy, "https": proxy}),
                        urllib.request.HTTPSHandler(context=ctx)
                    )
                    resp = opener.open(req, timeout=CONFIG["request_timeout_sec"])
                else:
                    resp = urllib.request.urlopen(req, context=ctx, timeout=CONFIG["request_timeout_sec"])
                raw = resp.read().decode("utf-8", errors="replace")
                return extract_response_text(raw)
            except urllib.error.HTTPError as e:
                if e.code == 405 and update_bl_if_needed():
                    log("Retrying with updated BL...")
                    continue
                last_err = e
                if attempt < CONFIG["retry_attempts"] - 1:
                    log(f"Retry {attempt+1}/{CONFIG['retry_attempts']}: {e}")
                    time.sleep(CONFIG["retry_delay_sec"])
            except Exception as e:
                last_err = e
                if attempt < CONFIG["retry_attempts"] - 1:
                    log(f"Retry {attempt+1}/{CONFIG['retry_attempts']}: {e}")
                    time.sleep(CONFIG["retry_delay_sec"])
        raise last_err

    return _execute_with_cookie_tracking(_do_generate)


def generate_stream(prompt: str, model_id: int, think_mode: int, file_refs: list = None, extra_fields: dict = None):
    """Streaming generation via httpx with retry on connection failure and cookie rotation."""
    if not HAS_HTTPX:
        text = generate(prompt, model_id, think_mode, file_refs, extra_fields)
        if text:
            yield text
        return

    def _do_stream(cookie_entry: CookieEntry):
        body = _build_payload(prompt, model_id, think_mode, file_refs, extra_fields, cookie_entry)
        url = _get_url(cookie_entry)
        headers = _build_headers(cookie_entry)
        client = _get_httpx_client()

        last_err = None
        emitted_raw_text = ""
        for attempt in range(CONFIG["retry_attempts"]):
            try:
                with client.stream("POST", url, content=body, headers=headers) as resp:
                    resp.raise_for_status()
                    buf = ""
                    for chunk in resp.iter_text():
                        buf += chunk
                        if "BardErrorInfo" in buf:
                            bard_err = re.search(r'BardErrorInfo\s*\[(\d+)\]', buf)
                            if bard_err:
                                raise RuntimeError(
                                    f"Gemini upstream rejected request: BardErrorInfo [{bard_err.group(1)}]"
                                )
                        while "\n" in buf:
                            line, buf = buf.split("\n", 1)
                            for t in _extract_texts_from_line(line):
                                if t == emitted_raw_text or emitted_raw_text.startswith(t):
                                    continue
                                if not t.startswith(emitted_raw_text):
                                    raise RuntimeError("Gemini stream content changed during retry")
                                delta = clean_text(t[len(emitted_raw_text):], strip=False)
                                emitted_raw_text = t
                                if delta:
                                    yield delta
                return
            except httpx.HTTPStatusError as e:
                if e.response.status_code == 405 and update_bl_if_needed():
                    log("BL updated, retrying stream...")
                    continue
                last_err = e
                if attempt < CONFIG["retry_attempts"] - 1:
                    log(f"Stream retry {attempt+1}/{CONFIG['retry_attempts']}: {e}")
                    time.sleep(CONFIG["retry_delay_sec"])
            except Exception as e:
                last_err = e
                if attempt < CONFIG["retry_attempts"] - 1:
                    log(f"Stream retry {attempt+1}/{CONFIG['retry_attempts']}: {e}")
                    time.sleep(CONFIG["retry_delay_sec"])
        raise last_err

    yield from _execute_with_cookie_tracking(_do_stream)


def get_cookie_stats() -> List[Dict[str, Any]]:
    """Get cookie statistics for monitoring."""
    return _cookie_manager.get_stats()


def get_bl_info() -> Dict[str, Any]:
    """Get BL version info."""
    return {
        "current_bl": CONFIG["gemini_bl"],
        "last_update": _bl_last_update,
        "auto_update_enabled": CONFIG.get("bl_auto_update", True),
        "update_interval_sec": CONFIG.get("bl_update_interval_sec", 3600),
    }