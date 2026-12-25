CREATE TABLE IF NOT EXISTS fact_earthquake (
  event_id text PRIMARY KEY,
  event_time_utc timestamptz NOT NULL,
  updated_utc timestamptz,
  event_date_utc date NOT NULL,
  event_hour_utc int NOT NULL CHECK (event_hour_utc BETWEEN 0 AND 23),
  day_of_week text NOT NULL,
  magnitude double precision NOT NULL CHECK (magnitude >= 0),
  magnitude_category text NOT NULL,
  depth_km double precision NOT NULL CHECK (depth_km >= 0),
  depth_category text NOT NULL,
  latitude double precision NOT NULL CHECK (latitude BETWEEN -90 AND 90),
  longitude double precision NOT NULL CHECK (longitude BETWEEN -180 AND 180),
  place text,
  region text NOT NULL,
  admin_area text,
  tsunami int,
  alert text,
  significance int,
  event_type text,
  status text,
  loaded_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_fact_time ON fact_earthquake (event_time_utc);
CREATE INDEX IF NOT EXISTS idx_fact_region ON fact_earthquake (region);
CREATE INDEX IF NOT EXISTS idx_fact_magnitude ON fact_earthquake (magnitude);

CREATE TABLE IF NOT EXISTS summary_magnitude (
  magnitude_category text PRIMARY KEY, event_count bigint, avg_magnitude double precision,
  max_magnitude double precision, avg_depth_km double precision, tsunami_count bigint,
  avg_significance double precision);
CREATE TABLE IF NOT EXISTS summary_depth (
  depth_category text PRIMARY KEY, event_count bigint, avg_magnitude double precision,
  max_magnitude double precision, avg_depth_km double precision, tsunami_count bigint,
  avg_significance double precision);
CREATE TABLE IF NOT EXISTS summary_time (
  event_date_utc date, event_hour_utc int, event_count bigint, avg_magnitude double precision,
  max_magnitude double precision, avg_depth_km double precision, tsunami_count bigint,
  avg_significance double precision, PRIMARY KEY (event_date_utc, event_hour_utc));
CREATE TABLE IF NOT EXISTS summary_region (
  region text PRIMARY KEY, event_count bigint, avg_magnitude double precision,
  max_magnitude double precision, avg_depth_km double precision, tsunami_count bigint,
  avg_significance double precision);

CREATE TABLE IF NOT EXISTS rejected_events (
  id bigserial PRIMARY KEY, run_id uuid NOT NULL, event_id text, reason text NOT NULL,
  payload jsonb, rejected_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS pipeline_run_audit (
  run_id uuid PRIMARY KEY, window_start_utc timestamptz, window_end_utc timestamptz,
  raw_count int, clean_count int, rejected_count int, duplicate_count int,
  execution_duration_sec double precision, status text, error_message text,
  created_at timestamptz NOT NULL DEFAULT now());

-- RLS tanpa policy menutup akses lewat Data API publik Supabase; koneksi user postgres tetap bisa.
ALTER TABLE fact_earthquake ENABLE ROW LEVEL SECURITY;
ALTER TABLE summary_magnitude ENABLE ROW LEVEL SECURITY;
ALTER TABLE summary_depth ENABLE ROW LEVEL SECURITY;
ALTER TABLE summary_time ENABLE ROW LEVEL SECURITY;
ALTER TABLE summary_region ENABLE ROW LEVEL SECURITY;
ALTER TABLE rejected_events ENABLE ROW LEVEL SECURITY;
ALTER TABLE pipeline_run_audit ENABLE ROW LEVEL SECURITY;
