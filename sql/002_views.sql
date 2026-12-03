-- Aggregations live in views: always up to date, no extra pipeline to keep in sync.

-- Average MW per fuel per 30-minute settlement period (date_bin = tumbling window in SQL).
CREATE VIEW generation_30min AS
SELECT
    date_bin('30 minutes', r.start_time, TIMESTAMPTZ '2000-01-01 00:00:00+00') AS window_start,
    r.fuel_type,
    COALESCE(f.label, r.fuel_type) AS label,
    -- unknown codes still get classified, so a new interconnector never silently disappears
    COALESCE(f.category, CASE WHEN r.fuel_type LIKE 'INT%' THEN 'interconnector' ELSE 'other' END) AS category,
    round(avg(r.generation_mw))::int AS avg_mw,
    count(*) AS readings                       -- 6 five-minute readings = a complete window
FROM generation_readings r
LEFT JOIN fuel_categories f USING (fuel_type)
GROUP BY 1, 2, 3, 4;

-- One row per 30-minute window: the headline grid numbers.
CREATE VIEW grid_mix_30min AS
WITH totals AS (
    SELECT
        window_start,
        sum(avg_mw) FILTER (WHERE category <> 'interconnector') AS domestic_mw,
        sum(avg_mw) FILTER (WHERE category = 'low_carbon')      AS low_carbon_mw,
        sum(avg_mw) FILTER (WHERE category = 'fossil')          AS fossil_mw,
        sum(avg_mw) FILTER (WHERE category = 'interconnector')  AS net_imports_mw,  -- negative = exporting
        min(readings) = 6                                       AS is_complete
    FROM generation_30min
    GROUP BY window_start
)
SELECT
    *,
    round(100.0 * low_carbon_mw / NULLIF(domestic_mw, 0), 1) AS low_carbon_pct
FROM totals;

-- Latest carbon intensity per region (DISTINCT ON = "first row per region" in the given order).
CREATE VIEW carbon_latest AS
SELECT DISTINCT ON (region_id)
    region_id, region_name, period_from, period_to, forecast_gco2_kwh, intensity_index
FROM carbon_regional
ORDER BY region_id, period_from DESC;
