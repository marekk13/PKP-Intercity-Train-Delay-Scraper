-- =============================================================================
-- Lightweight API & Domain Analytics Schema for spoznienia.me
-- =============================================================================

-- 1. Aggregated hourly request metrics per endpoint and client type
CREATE TABLE IF NOT EXISTS api_metrics_hourly (
    hour_utc TIMESTAMPTZ NOT NULL,
    route TEXT NOT NULL,
    client_type TEXT NOT NULL CHECK (client_type IN ('frontend', 'public')),
    req_count BIGINT NOT NULL DEFAULT 0,
    status_2xx BIGINT NOT NULL DEFAULT 0,
    status_4xx BIGINT NOT NULL DEFAULT 0,
    status_429 BIGINT NOT NULL DEFAULT 0,
    status_5xx BIGINT NOT NULL DEFAULT 0,
    latency_sum_ms DOUBLE PRECISION NOT NULL DEFAULT 0,
    latency_max_ms DOUBLE PRECISION NOT NULL DEFAULT 0,
    PRIMARY KEY (hour_utc, route, client_type)
);

-- 2. Daily unique clients (hashed IP with rotating daily salt; no raw IPs stored)
CREATE TABLE IF NOT EXISTS api_daily_clients (
    day_utc DATE NOT NULL,
    client_type TEXT NOT NULL CHECK (client_type IN ('frontend', 'public')),
    client_hash TEXT NOT NULL,
    req_count BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (day_utc, client_type, client_hash)
);

-- 3. Cold-start events on Render free tier
CREATE TABLE IF NOT EXISTS api_cold_starts (
    id BIGSERIAL PRIMARY KEY,
    started_at TIMESTAMPTZ NOT NULL,
    first_request_delay_s DOUBLE PRECISION,
    first_route TEXT
);

-- 4. Daily domain statistics (stations, train numbers, queried dates)
CREATE TABLE IF NOT EXISTS api_domain_stats_daily (
    day_utc DATE NOT NULL,
    metric_type TEXT NOT NULL CHECK (metric_type IN ('station', 'train_number', 'query_date')),
    metric_key TEXT NOT NULL,
    client_type TEXT NOT NULL CHECK (client_type IN ('frontend', 'public')),
    hits BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (day_utc, metric_type, metric_key, client_type)
);

-- Indexes for fast reporting queries
CREATE INDEX IF NOT EXISTS idx_api_metrics_hourly_hour ON api_metrics_hourly (hour_utc DESC);
CREATE INDEX IF NOT EXISTS idx_api_cold_starts_started_at ON api_cold_starts (started_at DESC);
CREATE INDEX IF NOT EXISTS idx_api_domain_stats_type_day ON api_domain_stats_daily (metric_type, day_utc DESC);

-- =============================================================================
-- Security Lockdown (RLS & Privileges)
-- =============================================================================
ALTER TABLE api_metrics_hourly ENABLE ROW LEVEL SECURITY;
ALTER TABLE api_daily_clients ENABLE ROW LEVEL SECURITY;
ALTER TABLE api_cold_starts ENABLE ROW LEVEL SECURITY;
ALTER TABLE api_domain_stats_daily ENABLE ROW LEVEL SECURITY;

REVOKE ALL ON TABLE api_metrics_hourly, api_daily_clients, api_cold_starts, api_domain_stats_daily FROM PUBLIC, anon, authenticated;
GRANT ALL ON TABLE api_metrics_hourly, api_daily_clients, api_cold_starts, api_domain_stats_daily TO service_role;
GRANT USAGE, SELECT ON SEQUENCE api_cold_starts_id_seq TO service_role;

-- =============================================================================
-- Batch Upsert RPC Function
-- =============================================================================
CREATE OR REPLACE FUNCTION record_api_metrics_batch(p_payload JSONB)
RETURNS VOID
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = public
AS $$
BEGIN
    -- 1. Hourly metrics
    INSERT INTO api_metrics_hourly (
        hour_utc, route, client_type, req_count,
        status_2xx, status_4xx, status_429, status_5xx,
        latency_sum_ms, latency_max_ms
    )
    SELECT
        (elem->>'hour_utc')::TIMESTAMPTZ,
        elem->>'route',
        elem->>'client_type',
        COALESCE((elem->>'req_count')::BIGINT, 0),
        COALESCE((elem->>'status_2xx')::BIGINT, 0),
        COALESCE((elem->>'status_4xx')::BIGINT, 0),
        COALESCE((elem->>'status_429')::BIGINT, 0),
        COALESCE((elem->>'status_5xx')::BIGINT, 0),
        COALESCE((elem->>'latency_sum_ms')::DOUBLE PRECISION, 0),
        COALESCE((elem->>'latency_max_ms')::DOUBLE PRECISION, 0)
    FROM jsonb_array_elements(COALESCE(p_payload->'hourly', '[]'::jsonb)) AS elem
    ON CONFLICT (hour_utc, route, client_type) DO UPDATE SET
        req_count      = api_metrics_hourly.req_count + EXCLUDED.req_count,
        status_2xx     = api_metrics_hourly.status_2xx + EXCLUDED.status_2xx,
        status_4xx     = api_metrics_hourly.status_4xx + EXCLUDED.status_4xx,
        status_429     = api_metrics_hourly.status_429 + EXCLUDED.status_429,
        status_5xx     = api_metrics_hourly.status_5xx + EXCLUDED.status_5xx,
        latency_sum_ms = api_metrics_hourly.latency_sum_ms + EXCLUDED.latency_sum_ms,
        latency_max_ms = GREATEST(api_metrics_hourly.latency_max_ms, EXCLUDED.latency_max_ms);

    -- 2. Daily unique clients
    INSERT INTO api_daily_clients (day_utc, client_type, client_hash, req_count)
    SELECT
        (elem->>'day_utc')::DATE,
        elem->>'client_type',
        elem->>'client_hash',
        COALESCE((elem->>'req_count')::BIGINT, 0)
    FROM jsonb_array_elements(COALESCE(p_payload->'clients', '[]'::jsonb)) AS elem
    ON CONFLICT (day_utc, client_type, client_hash) DO UPDATE SET
        req_count = api_daily_clients.req_count + EXCLUDED.req_count;

    -- 3. Daily domain stats
    INSERT INTO api_domain_stats_daily (day_utc, metric_type, metric_key, client_type, hits)
    SELECT
        (elem->>'day_utc')::DATE,
        elem->>'metric_type',
        elem->>'metric_key',
        elem->>'client_type',
        COALESCE((elem->>'hits')::BIGINT, 0)
    FROM jsonb_array_elements(COALESCE(p_payload->'domain_stats', '[]'::jsonb)) AS elem
    ON CONFLICT (day_utc, metric_type, metric_key, client_type) DO UPDATE SET
        hits = api_domain_stats_daily.hits + EXCLUDED.hits;

    -- 4. Cold starts
    INSERT INTO api_cold_starts (started_at, first_request_delay_s, first_route)
    SELECT
        (elem->>'started_at')::TIMESTAMPTZ,
        (elem->>'first_request_delay_s')::DOUBLE PRECISION,
        elem->>'first_route'
    FROM jsonb_array_elements(COALESCE(p_payload->'cold_starts', '[]'::jsonb)) AS elem;
END;
$$;

REVOKE ALL ON FUNCTION record_api_metrics_batch(JSONB) FROM PUBLIC, anon, authenticated;
GRANT EXECUTE ON FUNCTION record_api_metrics_batch(JSONB) TO service_role;

-- =============================================================================
-- Reporting Views (Accessible via service_role / Supabase Dashboard)
-- =============================================================================

-- 1. Daily overview: frontend vs public traffic, unique clients, status breakdown, latency
CREATE OR REPLACE VIEW view_api_daily_overview AS
WITH hourly_agg AS (
    SELECT
        (hour_utc AT TIME ZONE 'UTC')::DATE AS day_utc,
        client_type,
        SUM(req_count) AS total_requests,
        SUM(status_2xx) AS status_2xx,
        SUM(status_4xx) AS status_4xx,
        SUM(status_429) AS status_429,
        SUM(status_5xx) AS status_5xx,
        SUM(latency_sum_ms) AS sum_lat,
        MAX(latency_max_ms) AS max_lat
    FROM api_metrics_hourly
    GROUP BY 1, 2
),
clients_agg AS (
    SELECT
        day_utc,
        client_type,
        COUNT(*) AS unique_clients
    FROM api_daily_clients
    GROUP BY 1, 2
)
SELECT
    h.day_utc,
    h.client_type,
    h.total_requests,
    COALESCE(c.unique_clients, 0) AS unique_clients,
    h.status_2xx,
    h.status_4xx,
    h.status_429,
    h.status_5xx,
    ROUND((h.sum_lat / NULLIF(h.total_requests, 0))::NUMERIC, 1) AS avg_latency_ms,
    ROUND(h.max_lat::NUMERIC, 1) AS max_latency_ms
FROM hourly_agg h
LEFT JOIN clients_agg c
    ON h.day_utc = c.day_utc AND h.client_type = c.client_type
ORDER BY h.day_utc DESC, h.client_type;

-- 2. Endpoint statistics (last 30 days)
CREATE OR REPLACE VIEW view_api_endpoint_stats_30d AS
SELECT
    route,
    client_type,
    SUM(req_count) AS total_requests,
    SUM(status_4xx) AS status_4xx,
    SUM(status_429) AS status_429,
    SUM(status_5xx) AS status_5xx,
    ROUND((SUM(latency_sum_ms) / NULLIF(SUM(req_count), 0))::NUMERIC, 1) AS avg_latency_ms,
    ROUND(MAX(latency_max_ms)::NUMERIC, 1) AS max_latency_ms
FROM api_metrics_hourly
WHERE hour_utc >= (NOW() AT TIME ZONE 'UTC') - INTERVAL '30 days'
GROUP BY route, client_type
ORDER BY total_requests DESC;

-- 3. Top stations (last 30 days)
CREATE OR REPLACE VIEW view_api_top_stations_30d AS
SELECT
    metric_key AS station,
    SUM(hits) AS total_hits,
    SUM(CASE WHEN client_type = 'frontend' THEN hits ELSE 0 END) AS frontend_hits,
    SUM(CASE WHEN client_type = 'public' THEN hits ELSE 0 END) AS public_hits
FROM api_domain_stats_daily
WHERE metric_type = 'station'
  AND day_utc >= ((NOW() AT TIME ZONE 'UTC')::DATE - 30)
GROUP BY metric_key
ORDER BY total_hits DESC;

-- 4. Top train numbers (last 30 days)
CREATE OR REPLACE VIEW view_api_top_trains_30d AS
SELECT
    metric_key AS train_number,
    SUM(hits) AS total_hits,
    SUM(CASE WHEN client_type = 'frontend' THEN hits ELSE 0 END) AS frontend_hits,
    SUM(CASE WHEN client_type = 'public' THEN hits ELSE 0 END) AS public_hits
FROM api_domain_stats_daily
WHERE metric_type = 'train_number'
  AND day_utc >= ((NOW() AT TIME ZONE 'UTC')::DATE - 30)
GROUP BY metric_key
ORDER BY total_hits DESC;

-- 5. Top queried dates (last 30 days)
CREATE OR REPLACE VIEW view_api_top_dates_30d AS
SELECT
    metric_key AS query_date,
    SUM(hits) AS total_hits,
    SUM(CASE WHEN client_type = 'frontend' THEN hits ELSE 0 END) AS frontend_hits,
    SUM(CASE WHEN client_type = 'public' THEN hits ELSE 0 END) AS public_hits
FROM api_domain_stats_daily
WHERE metric_type = 'query_date'
  AND day_utc >= ((NOW() AT TIME ZONE 'UTC')::DATE - 30)
GROUP BY metric_key
ORDER BY total_hits DESC;

REVOKE ALL ON TABLE view_api_daily_overview, view_api_endpoint_stats_30d, view_api_top_stations_30d, view_api_top_trains_30d, view_api_top_dates_30d FROM PUBLIC, anon, authenticated;
GRANT SELECT ON TABLE view_api_daily_overview, view_api_endpoint_stats_30d, view_api_top_stations_30d, view_api_top_trains_30d, view_api_top_dates_30d TO service_role;

-- Reload PostgREST schema cache immediately
NOTIFY pgrst, 'reload schema';
