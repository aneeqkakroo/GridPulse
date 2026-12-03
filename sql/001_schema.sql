-- GridPulse serving layer. Runs automatically the FIRST time the Postgres volume is created
-- (files in /docker-entrypoint-initdb.d execute in name order).

-- One row per (fuel_type, start_time): the natural key, so upserts are idempotent.
CREATE TABLE generation_readings (
    fuel_type          text        NOT NULL,
    start_time         timestamptz NOT NULL,   -- event time
    publish_time       timestamptz NOT NULL,   -- when Elexon published it (newer = more correct)
    settlement_date    date,
    settlement_period  int,
    generation_mw      int         NOT NULL,
    updated_at         timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (fuel_type, start_time)
);

-- One row per (region_id, period_from). Forecasts get revised, so upserts overwrite.
CREATE TABLE carbon_regional (
    region_id         int         NOT NULL,
    period_from       timestamptz NOT NULL,
    period_to         timestamptz NOT NULL,
    region_name       text        NOT NULL,
    forecast_gco2_kwh int,
    intensity_index   text,
    updated_at        timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (region_id, period_from)
);

-- Small dimension table: how each Elexon fuel code is classified.
CREATE TABLE fuel_categories (
    fuel_type text PRIMARY KEY,
    category  text NOT NULL CHECK (category IN ('low_carbon', 'fossil', 'storage', 'interconnector', 'other')),
    label     text NOT NULL
);

INSERT INTO fuel_categories (fuel_type, category, label) VALUES
    ('WIND',    'low_carbon', 'Wind'),
    ('NUCLEAR', 'low_carbon', 'Nuclear'),
    ('BIOMASS', 'low_carbon', 'Biomass'),
    ('NPSHYD',  'low_carbon', 'Hydro'),
    ('CCGT',    'fossil',     'Gas (CCGT)'),
    ('OCGT',    'fossil',     'Gas (OCGT)'),
    ('COAL',    'fossil',     'Coal'),
    ('OIL',     'fossil',     'Oil'),
    ('PS',      'storage',    'Pumped storage'),
    ('OTHER',   'other',      'Other'),
    ('INTELEC', 'interconnector', 'ElecLink (France)'),
    ('INTEW',   'interconnector', 'East-West (Ireland)'),
    ('INTFR',   'interconnector', 'IFA (France)'),
    ('INTGRNL', 'interconnector', 'Greenlink (Ireland)'),
    ('INTIFA2', 'interconnector', 'IFA2 (France)'),
    ('INTIRL',  'interconnector', 'Moyle (N. Ireland)'),
    ('INTNED',  'interconnector', 'BritNed (Netherlands)'),
    ('INTNEM',  'interconnector', 'Nemo (Belgium)'),
    ('INTNSL',  'interconnector', 'North Sea Link (Norway)'),
    ('INTVKL',  'interconnector', 'Viking Link (Denmark)');
