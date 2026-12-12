from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock

from fastapi.testclient import TestClient
from starlette.requests import Request

from api.main import app, get_db, metrics_collector
from api.metrics import (
    MetricsCollector,
    extract_domain_keys,
    extract_route_label,
    get_client_ip,
    get_client_type,
    hash_client_ip,
)


def _make_request(
    path: str = "/stations",
    headers: dict[str, str] | None = None,
    client_host: str | None = "10.0.0.1",
    route_path: str | None = None,
    path_params: dict | None = None,
    query_string: str = "",
) -> Request:
    raw_headers = [
        (k.lower().encode("latin-1"), v.encode("latin-1"))
        for k, v in (headers or {}).items()
    ]
    scope = {
        "type": "http",
        "method": "GET",
        "path": path,
        "query_string": query_string.encode("latin-1"),
        "headers": raw_headers,
        "client": (client_host, 12345) if client_host else None,
        "path_params": path_params or {},
    }
    if route_path is not None:
        scope["route"] = SimpleNamespace(path=route_path)
    return Request(scope)


def test_hourly_aggregation_and_client_split():
    collector = MetricsCollector(salt="test-salt")
    ts = datetime(2026, 12, 12, 14, 35, 10, tzinfo=timezone.utc)

    collector.record_request("GET", "/stations", "frontend", "1.2.3.4", 200, 12.5, now=ts)
    collector.record_request("GET", "/stations", "frontend", "1.2.3.4", 404, 5.0, now=ts)
    collector.record_request("GET", "/stations", "public", "5.6.7.8", 429, 3.0, now=ts)
    collector.record_request("GET", "/stations", "public", "9.9.9.9", 502, 50.0, now=ts)

    payload = collector.drain_payload()
    assert collector.drain_payload() == {}

    hourly = {(r["route"], r["client_type"]): r for r in payload["hourly"]}
    front = hourly[("/stations", "frontend")]
    assert front["hour_utc"] == "2026-12-12T14:00:00+00:00"
    assert front["req_count"] == 2
    assert front["status_2xx"] == 1
    assert front["status_4xx"] == 1
    assert front["status_429"] == 0
    assert front["status_5xx"] == 0
    assert front["latency_sum_ms"] == 17.5
    assert front["latency_max_ms"] == 12.5

    pub = hourly[("/stations", "public")]
    assert pub["req_count"] == 2
    assert pub["status_2xx"] == 0
    assert pub["status_4xx"] == 0
    assert pub["status_429"] == 1
    assert pub["status_5xx"] == 1
    assert pub["latency_sum_ms"] == 53.0
    assert pub["latency_max_ms"] == 50.0

    clients = payload["clients"]
    assert len(clients) == 3
    assert any(c["client_type"] == "frontend" and c["req_count"] == 2 for c in clients)


def test_ignores_options_and_head():
    collector = MetricsCollector(salt="test-salt")
    collector.record_request("OPTIONS", "/stations", "public", "1.2.3.4", 204, 1.0)
    collector.record_request("HEAD", "/stations", "public", "1.2.3.4", 200, 1.0)

    assert collector.drain_payload() == {}


def test_get_client_ip_precedence_and_client_type():
    req_cf = _make_request(
        headers={
            "CF-Connecting-IP": "198.51.100.7",
            "X-Forwarded-For": "203.0.113.9, 10.0.0.2",
            "x-custom-client": "spoznienia-frontend",
        },
        client_host="127.0.0.1",
    )
    assert get_client_ip(req_cf) == "198.51.100.7"
    assert get_client_type(req_cf) == "frontend"

    req_xff = _make_request(
        headers={"X-Forwarded-For": "203.0.113.9, 10.0.0.2"},
        client_host="127.0.0.1",
    )
    assert get_client_ip(req_xff) == "203.0.113.9"
    assert get_client_type(req_xff) == "public"

    req_direct = _make_request(client_host="192.0.2.15")
    assert get_client_ip(req_direct) == "192.0.2.15"


def test_hash_client_ip_deterministic_and_daily_rotated():
    h1 = hash_client_ip("203.0.113.42", "2026-12-12", "secret-salt")
    h2 = hash_client_ip("203.0.113.42", "2026-12-12", "secret-salt")
    h_next_day = hash_client_ip("203.0.113.42", "2026-12-13", "secret-salt")

    assert h1 == h2
    assert h1 != h_next_day
    assert len(h1) == 16
    assert "203.0.113.42" not in h1


def test_extract_route_label_normalization():
    matched = _make_request(path="/train-runs/2026121133112", route_path="/train-runs/{train_id}")
    assert extract_route_label(matched) == "/train-runs/{train_id}"

    docs = _make_request(path="/docs")
    assert extract_route_label(docs) == "/docs"

    scanner = _make_request(path="/wp-login.php")
    assert extract_route_label(scanner) == "__unmatched__"


def test_extract_domain_keys_and_cardinality_cap():
    req_schedule = _make_request(
        path="/stations/Krakow/schedule",
        route_path="/stations/{name}/schedule",
        path_params={"name": " Kraków Główny "},
        query_string="date=2026-12-11",
    )
    assert extract_domain_keys("/stations/{name}/schedule", req_schedule, 200, 128) == [
        ("station", "kraków główny"),
        ("query_date", "2026-12-11"),
    ]
    # Empty JSON array '[]' (len 2) or non-200 responses must be skipped
    assert extract_domain_keys("/stations/{name}/schedule", req_schedule, 200, 2) == []
    assert extract_domain_keys("/stations/{name}/schedule", req_schedule, 404, 50) == []

    req_runs = _make_request(
        path="/train-runs",
        route_path="/train-runs",
        query_string="station=Warszawa&number=ic123&date=invalid-date",
    )
    assert extract_domain_keys("/train-runs", req_runs, 200, 250) == [
        ("station", "warszawa"),
        ("train_number", "IC123"),
    ]

    req_detail = _make_request(
        path="/train-runs/202612115322",
        route_path="/train-runs/{train_id}",
        path_params={"train_id": "202612115322"},
    )
    assert extract_domain_keys("/train-runs/{train_id}", req_detail, 200, 500) == [
        ("query_date", "2026-12-11"),
        ("train_number", "5322"),
    ]

    collector = MetricsCollector(max_domain_keys_per_flush=2, salt="cap-salt")
    collector.record_request(
        "GET", "/train-runs", "public", "1.1.1.1", 200, 10.0,
        domain_keys=[("station", "a"), ("station", "b"), ("station", "c")],
    )
    payload = collector.drain_payload()
    assert len(payload["domain_stats"]) == 2


def _build_mock_db():
    mock_db = MagicMock()
    table_q = MagicMock()
    table_q.select.return_value = table_q
    table_q.eq.return_value = table_q
    table_q.order.return_value = table_q
    table_q.execute.return_value = SimpleNamespace(data=[{"name": "Warszawa Centralna"}])
    mock_db.table.return_value = table_q

    rpc_q = MagicMock()
    rpc_q.execute.return_value = SimpleNamespace(
        data=[
            {
                "train_number": "1300",
                "train_category": "EIP",
                "from_station": "Warszawa Wschodnia",
                "to_station": "Kraków Główny",
                "scheduled_arrival": "10:00",
                "scheduled_departure": "10:05",
                "delay_arrival_min": 0,
                "delay_departure_min": 0,
                "is_delayed": False,
                "train_id": "202612111300",
            }
        ]
    )
    mock_db.rpc.return_value = rpc_q
    return mock_db


def test_fastapi_lifespan_flushes_metrics_and_cold_start():
    sent_payloads: list[dict] = []
    original_sender = metrics_collector.sender
    metrics_collector.drain_payload()
    metrics_collector.sender = sent_payloads.append
    app.dependency_overrides[get_db] = _build_mock_db

    try:
        with TestClient(app) as client:
            r1 = client.get(
                "/stations",
                headers={"x-custom-client": "spoznienia-frontend", "CF-Connecting-IP": "198.51.100.10"},
            )
            assert r1.status_code == 200
            r2 = client.get(
                "/stations/Warszawa/schedule?date=2026-12-11",
                headers={"X-Forwarded-For": "203.0.113.55"},
            )
            assert r2.status_code == 200

        assert len(sent_payloads) >= 1
        combined_hourly = [item for p in sent_payloads for item in p.get("hourly", [])]
        combined_cold_starts = [item for p in sent_payloads for item in p.get("cold_starts", [])]
        combined_domain = [item for p in sent_payloads for item in p.get("domain_stats", [])]

        routes = {(h["route"], h["client_type"]) for h in combined_hourly}
        assert ("/stations", "frontend") in routes
        assert ("/stations/{name}/schedule", "public") in routes
        assert len(combined_cold_starts) == 1
        assert combined_cold_starts[0]["first_route"] == "/stations"
        assert ("station", "warszawa") in {(d["metric_type"], d["metric_key"]) for d in combined_domain}
        assert ("query_date", "2026-12-11") in {(d["metric_type"], d["metric_key"]) for d in combined_domain}
    finally:
        app.dependency_overrides.clear()
        metrics_collector.drain_payload()
        metrics_collector.sender = original_sender


def test_failing_metrics_sender_does_not_break_api():
    def failing_sender(_payload: dict) -> None:
        raise RuntimeError("Supabase unreachable")

    original_sender = metrics_collector.sender
    metrics_collector.drain_payload()
    metrics_collector.sender = failing_sender
    app.dependency_overrides[get_db] = _build_mock_db

    try:
        with TestClient(app) as client:
            res = client.get("/stations")
            assert res.status_code == 200
    finally:
        app.dependency_overrides.clear()
        metrics_collector.drain_payload()
        metrics_collector.sender = original_sender
