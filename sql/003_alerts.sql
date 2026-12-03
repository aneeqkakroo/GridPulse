-- Alerts raised by the Spark job. One row per (alert_type, subject, window_start):
-- re-emitting the same window updates the row instead of creating a duplicate.
CREATE TABLE IF NOT EXISTS alerts (
    alert_type    text        NOT NULL,   -- WIND_DROP, COAL_ONLINE, HIGH_CARBON
    subject       text        NOT NULL,   -- what it's about: "Wind", "Coal", a region name
    window_start  timestamptz NOT NULL,
    window_end    timestamptz NOT NULL,
    severity      text        NOT NULL CHECK (severity IN ('info', 'warning', 'critical')),
    message       text        NOT NULL,
    metric_value  double precision,
    first_seen_at timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (alert_type, subject, window_start)
);
