-- Dimension table: a label point for each of the 14 GB carbon-intensity regions (DNO licence areas).
-- Points are shapely representative_point() of each region's largest landmass in
-- grafana/maps/gb_regions.geojson, so they are guaranteed to fall INSIDE the region shape.
CREATE TABLE IF NOT EXISTS region_locations (
    region_id int PRIMARY KEY,
    latitude  double precision NOT NULL,
    longitude double precision NOT NULL
);

INSERT INTO region_locations (region_id, latitude, longitude) VALUES
    (1,  56.98, -3.92),   -- North Scotland
    (2,  55.54, -3.46),   -- South Scotland
    (3,  54.18, -2.56),   -- North West England
    (4,  54.75, -1.80),   -- North East England
    (5,  53.75, -1.05),   -- Yorkshire
    (6,  52.98, -3.45),   -- North Wales & Merseyside
    (7,  51.91, -4.14),   -- South Wales
    (8,  52.32, -2.42),   -- West Midlands
    (9,  52.69, -0.82),   -- East Midlands
    (10, 52.22,  0.58),   -- East England
    (11, 50.78, -3.62),   -- South West England
    (12, 51.26, -1.52),   -- South England
    (13, 51.52, -0.06),   -- London
    (14, 51.12,  0.38)    -- South East England
ON CONFLICT (region_id) DO UPDATE SET latitude = EXCLUDED.latitude, longitude = EXCLUDED.longitude;
