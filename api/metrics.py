import asyncio
import hashlib
import logging
import os
import re
import secrets
from datetime import datetime, timezone
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

from fastapi import Request

logger = logging.getLogger("train_api.metrics")

_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_IGNORED_METHODS = frozenset({"OPTIONS", "HEAD"})
_BUILTIN_DOC_PATHS = frozenset({"/docs", "/redoc", "/openapi.json"})


def get_client_ip(request: Request) -> str:
    """Extract the real client IP respecting Cloudflare and reverse-proxy headers."""
    cf_ip = request.headers.get("cf-connecting-ip")
    if cf_ip:
        cleaned = cf_ip.strip()
        if cleaned:
            return cleaned

    xff = request.headers.get("x-forwarded-for")
    if xff:
        first_ip = xff.split(",")[0].strip()
        if first_ip:
            return first_ip

    if request.client and request.client.host:
        return request.client.host

    return "unknown"


def get_client_type(request: Request) -> str:
    """Classify request source into 'frontend' or 'public'."""
    if request.headers.get("x-custom-client") == "spoznienia-frontend":
        return "frontend"
    return "public"


def extract_route_label(request: Request) -> str:
    """Return the matched FastAPI route template or a bounded fallback label."""
    route = request.scope.get("route")
    route_path = getattr(route, "path", None)
    if route_path:
        return str(route_path)

    url_path = request.url.path
    if url_path in _BUILTIN_DOC_PATHS:
        return url_path

    return "__unmatched__"


def _normalize_station(value: Optional[str]) -> Optional[str]:
    if not value:
        return None
    cleaned = value.strip().lower()[:80]
    return cleaned or None


def _normalize_train_number(value: Optional[str]) -> Optional[str]:
    if not value:
        return None
    cleaned = value.strip().upper()[:32]
    return cleaned or None


def _valid_iso_date(value: Optional[str]) -> Optional[str]:
    if not value:
        return None
    cleaned = value.strip()
    if _ISO_DATE_RE.match(cleaned):
        return cleaned
    return None


def extract_domain_keys(
    route: str,
    request: Request,
    status_code: int,
    content_length: Optional[int],
) -> List[Tuple[str, str]]:
    """Extract domain metrics (station, train_number, query_date) for valid 200 OK responses."""
    if status_code != 200:
        return []
    # Empty JSON array '[]' has Content-Length 2; skip empty results to avoid stat pollution.
    if content_length is not None and content_length <= 2:
        return []

    keys: List[Tuple[str, str]] = []
    path_params = request.path_params or {}
    query_params = request.query_params

    if route == "/stations/{name}/schedule":
        station = _normalize_station(path_params.get("name"))
        if station:
            keys.append(("station", station))
        q_date = _valid_iso_date(query_params.get("date"))
        if q_date:
            keys.append(("query_date", q_date))

    elif route == "/train-runs":
        station = _normalize_station(query_params.get("station"))
        if station:
            keys.append(("station", station))
        train_number = _normalize_train_number(query_params.get("number"))
        if train_number:
            keys.append(("train_number", train_number))
        q_date = _valid_iso_date(query_params.get("date"))
        if q_date:
            keys.append(("query_date", q_date))

    elif route == "/train-runs/{train_id}":
        train_id = str(path_params.get("train_id") or "")
        if len(train_id) >= 9 and train_id[:8].isdigit():
            q_date = f"{train_id[:4]}-{train_id[4:6]}-{train_id[6:8]}"
            if _ISO_DATE_RE.match(q_date):
                keys.append(("query_date", q_date))
            train_number = _normalize_train_number(train_id[8:])
            if train_number:
                keys.append(("train_number", train_number))

    return keys


def hash_client_ip(ip: str, day_utc: str, salt: str) -> str:
    """Compute a daily-rotated irreversible 16-char hash of the client IP."""
    digest = hashlib.sha256(f"{day_utc}:{salt}:{ip}".encode("utf-8")).hexdigest()
    return digest[:16]


def _resolve_salt() -> str:
    explicit = os.environ.get("METRICS_HASH_SALT")
    if explicit:
        return explicit
    service_key = os.environ.get("SUPABASE_SERVICE_KEY")
    if service_key:
        return hashlib.sha256(f"spoznienia-metrics:{service_key}".encode("utf-8")).hexdigest()
    return secrets.token_hex(16)


def _to_utc(dt: Optional[datetime]) -> datetime:
    if dt is None:
        return datetime.now(timezone.utc)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


class MetricsCollector:
    """Non-blocking, in-memory metric aggregator that periodically flushes batches."""

    def __init__(
        self,
        flush_interval_s: float = 60.0,
        flush_threshold: int = 200,
        max_clients_per_flush: int = 500,
        max_domain_keys_per_flush: int = 500,
        sender: Optional[Callable[[Dict[str, Any]], None]] = None,
        salt: Optional[str] = None,
    ) -> None:
        self.flush_interval_s = flush_interval_s
        self.flush_threshold = flush_threshold
        self.max_clients_per_flush = max_clients_per_flush
        self.max_domain_keys_per_flush = max_domain_keys_per_flush
        self.sender = sender
        self._salt = salt

        self._hourly: Dict[Tuple[str, str, str], Dict[str, Any]] = {}
        self._clients: Dict[Tuple[str, str, str], int] = {}
        self._domain_stats: Dict[Tuple[str, str, str, str], int] = {}
        self._cold_starts: List[Dict[str, Any]] = []
        self._buffered_requests: int = 0

        self._task: Optional[asyncio.Task] = None
        self._flush_lock: Optional[asyncio.Lock] = None
        self._pending_flush_task: Optional[asyncio.Task] = None

    @property
    def salt(self) -> str:
        if self._salt is None:
            self._salt = _resolve_salt()
        return self._salt

    def record_request(
        self,
        method: str,
        route: str,
        client_type: str,
        client_ip: str,
        status_code: int,
        latency_ms: float,
        domain_keys: Optional[Iterable[Tuple[str, str]]] = None,
        now: Optional[datetime] = None,
    ) -> None:
        """Record one completed HTTP request in RAM; ignores OPTIONS/HEAD."""
        if method.upper() in _IGNORED_METHODS:
            return

        utc_now = _to_utc(now)
        hour_utc = utc_now.replace(minute=0, second=0, microsecond=0).isoformat()
        day_utc = utc_now.date().isoformat()
        safe_latency = max(0.0, float(latency_ms))

        h_key = (hour_utc, route, client_type)
        bucket = self._hourly.get(h_key)
        if bucket is None:
            bucket = {
                "hour_utc": hour_utc,
                "route": route,
                "client_type": client_type,
                "req_count": 0,
                "status_2xx": 0,
                "status_4xx": 0,
                "status_429": 0,
                "status_5xx": 0,
                "latency_sum_ms": 0.0,
                "latency_max_ms": 0.0,
            }
            self._hourly[h_key] = bucket

        bucket["req_count"] += 1
        # Status classes are mutually exclusive so 2xx + 4xx + 429 + 5xx equals total errors/successes cleanly.
        if 200 <= status_code < 300:
            bucket["status_2xx"] += 1
        elif status_code == 429:
            bucket["status_429"] += 1
        elif 400 <= status_code < 500:
            bucket["status_4xx"] += 1
        elif 500 <= status_code < 600:
            bucket["status_5xx"] += 1

        bucket["latency_sum_ms"] += safe_latency
        if safe_latency > bucket["latency_max_ms"]:
            bucket["latency_max_ms"] = safe_latency

        if client_ip:
            client_hash = hash_client_ip(client_ip, day_utc, self.salt)
            c_key = (day_utc, client_type, client_hash)
            if c_key in self._clients or len(self._clients) < self.max_clients_per_flush:
                self._clients[c_key] = self._clients.get(c_key, 0) + 1

        if domain_keys:
            for metric_type, metric_key in domain_keys:
                d_key = (day_utc, metric_type, metric_key, client_type)
                if d_key in self._domain_stats or len(self._domain_stats) < self.max_domain_keys_per_flush:
                    self._domain_stats[d_key] = self._domain_stats.get(d_key, 0) + 1

        self._buffered_requests += 1
        if self._buffered_requests >= self.flush_threshold:
            self._schedule_flush()

    def record_cold_start(
        self,
        started_at: datetime,
        first_request_delay_s: Optional[float],
        first_route: Optional[str],
    ) -> None:
        """Record a server cold-start event."""
        utc_started = _to_utc(started_at).isoformat()
        self._cold_starts.append(
            {
                "started_at": utc_started,
                "first_request_delay_s": round(float(first_request_delay_s), 3)
                if first_request_delay_s is not None
                else None,
                "first_route": first_route,
            }
        )

    def drain_payload(self) -> Dict[str, Any]:
        """Atomically swap out buffered metrics and return a JSON-serializable payload."""
        if (
            not self._hourly
            and not self._clients
            and not self._domain_stats
            and not self._cold_starts
        ):
            self._buffered_requests = 0
            return {}

        hourly_dict = self._hourly
        clients_dict = self._clients
        domain_dict = self._domain_stats
        cold_starts = self._cold_starts

        self._hourly = {}
        self._clients = {}
        self._domain_stats = {}
        self._cold_starts = []
        self._buffered_requests = 0

        payload: Dict[str, Any] = {}
        if hourly_dict:
            payload["hourly"] = [
                {
                    **item,
                    "latency_sum_ms": round(item["latency_sum_ms"], 2),
                    "latency_max_ms": round(item["latency_max_ms"], 2),
                }
                for item in hourly_dict.values()
            ]
        if clients_dict:
            payload["clients"] = [
                {
                    "day_utc": day_utc,
                    "client_type": client_type,
                    "client_hash": client_hash,
                    "req_count": count,
                }
                for (day_utc, client_type, client_hash), count in clients_dict.items()
            ]
        if domain_dict:
            payload["domain_stats"] = [
                {
                    "day_utc": day_utc,
                    "metric_type": metric_type,
                    "metric_key": metric_key,
                    "client_type": client_type,
                    "hits": hits,
                }
                for (day_utc, metric_type, metric_key, client_type), hits in domain_dict.items()
            ]
        if cold_starts:
            payload["cold_starts"] = cold_starts

        return payload

    def _schedule_flush(self) -> None:
        if self.sender is None:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        if self._pending_flush_task is not None and not self._pending_flush_task.done():
            return
        self._pending_flush_task = loop.create_task(self.flush())

    async def flush(self) -> None:
        """Send buffered metrics via configured sender without raising on errors."""
        if self.sender is None:
            return

        if self._flush_lock is None:
            self._flush_lock = asyncio.Lock()

        async with self._flush_lock:
            payload = self.drain_payload()
            if not payload:
                return
            try:
                await asyncio.to_thread(self.sender, payload)
            except Exception as exc:
                logger.warning("Failed to flush API metrics: %s", exc)

    async def _flush_loop(self) -> None:
        while True:
            try:
                await asyncio.sleep(self.flush_interval_s)
                await self.flush()
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.warning("Unexpected error in metrics flush loop: %s", exc)

    def start(self, sender: Optional[Callable[[Dict[str, Any]], None]] = None) -> None:
        """Start the periodic background flush loop."""
        if sender is not None:
            self.sender = sender
        self._flush_lock = asyncio.Lock()
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._flush_loop())

    async def stop(self) -> None:
        """Cancel background flush loop and perform a final metric flush."""
        if self._task is not None and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        self._task = None

        if self._pending_flush_task is not None and not self._pending_flush_task.done():
            try:
                await self._pending_flush_task
            except Exception:
                pass
        self._pending_flush_task = None

        await self.flush()
