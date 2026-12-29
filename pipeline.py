# %% [markdown]
# ## 1. Konfigurasi
# Window bersifat setengah terbuka `[START, END)`. END `2026-12-13T00:00:00Z` mencakup seluruh 12 Desember, termasuk event pada 23:59:59.999.
# %%
import json
import os
import time
import uuid
from datetime import datetime, timedelta, timezone

os.environ["TZ"] = "UTC"
time.tzset()

import psycopg2
import requests
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StringType, StructField, StructType
from pyspark.sql.window import Window

API = "https://earthquake.usgs.gov/fdsnws/event/1/query"
PAGE_SIZE = 5000
RAW_FIELDS = ["event_id", "time_ms", "updated_ms", "mag", "depth_km", "latitude",
              "longitude", "place", "tsunami", "alert", "sig", "event_type", "status"]


def parse_utc(text):
    return datetime.fromisoformat(text.replace("Z", "+00:00")).astimezone(timezone.utc)


def get_spark():
    return (SparkSession.builder.appName("quake-window-etl")
            .config("spark.sql.session.timeZone", "UTC")
            # ANSI mati: cast yang gagal menjadi NULL lalu masuk quarantine, bukan menghentikan job.
            .config("spark.sql.ansi.enabled", "false")
            .getOrCreate())

# %% [markdown]
# ## 2. Ingestion berbasis window UTC
# Rentang dipecah per hari dan tiap hari dipaginasi dengan `offset`, jadi tidak ada batas top-N.
# %%
def get_json(params, retries=4):
    for attempt in range(retries):
        try:
            response = requests.get(API, params=params, timeout=30)
            if response.status_code == 429 or response.status_code >= 500:
                raise requests.HTTPError(f"HTTP {response.status_code}")
        except (requests.ConnectionError, requests.Timeout, requests.HTTPError):
            if attempt == retries - 1:
                raise
            time.sleep(2 ** attempt)
            continue
        response.raise_for_status()
        return response.json()


def flatten(feature):
    prop = feature.get("properties") or {}
    coords = (feature.get("geometry") or {}).get("coordinates") or []
    lon, lat, depth = (list(coords) + [None] * 3)[:3]
    values = [feature.get("id"), prop.get("time"), prop.get("updated"), prop.get("mag"), depth, lat,
              lon, prop.get("place"), prop.get("tsunami"), prop.get("alert"), prop.get("sig"),
              prop.get("type"), prop.get("status")]
    # Semua dikirim sebagai string agar tipe campuran (int/float) tidak merusak schema Spark.
    return {k: None if v is None else str(v) for k, v in zip(RAW_FIELDS, values)}


def extract(start, end):
    rows, day = [], start
    while day < end:
        next_day = min(day + timedelta(days=1), end)
        offset = 1
        while True:
            page = get_json({"format": "geojson", "starttime": day.isoformat(),
                             "endtime": next_day.isoformat(), "orderby": "time-asc",
                             "limit": PAGE_SIZE, "offset": offset})["features"]
            rows += [flatten(f) for f in page]
            if len(page) < PAGE_SIZE:
                break
            offset += PAGE_SIZE
        day = next_day
    return rows

# %% [markdown]
# ## 3. Quality gate, deduplikasi, dan feature engineering
# endtime di API bersifat inklusif, sehingga event tepat di batas antar-chunk bisa terambil dua kali. Dedup menyimpan versi `updated` terbaru.
# Magnitudo negatif sah secara seismologi, tetapi spesifikasi meminta event tersebut ditolak.
# %%
US_STATES = ["Alaska", "California", "Hawaii", "Nevada", "Washington", "Oregon", "Idaho", "Montana",
             "Utah", "Wyoming", "Texas", "Oklahoma", "Kansas", "New Mexico", "Arizona", "Colorado",
             "Tennessee", "Missouri", "Arkansas", "New York", "CA"]


def region_column():
    tail = F.trim(F.element_at(F.split("place", ","), -1))
    tail = F.regexp_replace(tail, r"(?i)^.*\b(of the|of)\s+", "")
    tail = F.trim(F.regexp_replace(tail, r"(?i)\s+region$", ""))
    return (F.when(tail.isin(US_STATES), "United States")
            .when(F.coalesce(tail, F.lit("")) == "", "Unknown").otherwise(tail))


def transform(spark, rows, start, end):
    schema = StructType([StructField(name, StringType()) for name in RAW_FIELDS])
    raw = spark.createDataFrame([tuple(r[n] for n in RAW_FIELDS) for r in rows], schema)
    order = Window.partitionBy(F.coalesce("event_id", F.monotonically_increasing_id().cast("string"))) \
        .orderBy(F.col("updated_ms").cast("long").desc_nulls_last())
    unique = raw.withColumn("_n", F.row_number().over(order)).filter("_n = 1").drop("_n")

    typed = unique.select(
        "event_id", "place", "alert", "event_type", "status",
        F.col("time_ms").cast("long").alias("time_ms"),
        F.col("updated_ms").cast("long").alias("updated_ms"),
        F.col("mag").cast("double").alias("magnitude"),
        F.col("depth_km").cast("double").alias("depth_km"),
        F.col("latitude").cast("double").alias("latitude"),
        F.col("longitude").cast("double").alias("longitude"),
        F.col("tsunami").cast("int").alias("tsunami"),
        F.col("sig").cast("int").alias("significance"),
        F.to_json(F.struct(*RAW_FIELDS)).alias("payload"))

    start_ms, end_ms = int(start.timestamp() * 1000), int(end.timestamp() * 1000)

    def rule(condition, name):
        return F.when(condition, name)

    checked = typed.withColumn("reason", F.concat_ws(
        ";",
        rule(F.col("event_id").isNull() | (F.trim("event_id") == ""), "empty_id"),
        rule(F.col("time_ms").isNull(), "invalid_time"),
        rule((F.col("time_ms") < start_ms) | (F.col("time_ms") >= end_ms), "out_of_window"),
        rule(F.col("latitude").isNull() | F.col("longitude").isNull()
             | (F.abs("latitude") > 90) | (F.abs("longitude") > 180), "invalid_coordinates"),
        rule(F.col("magnitude").isNull(), "missing_magnitude"),
        rule(F.col("magnitude") < 0, "negative_magnitude"),
        rule(F.col("depth_km").isNull(), "missing_depth"),
        rule(F.col("depth_km") < 0, "negative_depth")))

    ts = F.timestamp_millis("time_ms")
    clean = (checked.filter("reason = ''").drop("reason", "payload")
             .withColumn("event_time_utc", ts)
             .withColumn("updated_utc", F.timestamp_millis("updated_ms"))
             .withColumn("event_date_utc", F.to_date(ts))
             .withColumn("event_hour_utc", F.hour(ts))
             .withColumn("day_of_week", F.date_format(ts, "EEEE"))
             .withColumn("magnitude_category",
                         F.when(F.col("magnitude") < 4, "Minor").when(F.col("magnitude") < 5, "Light")
                         .when(F.col("magnitude") < 6, "Moderate").otherwise("Strong"))
             .withColumn("depth_category",
                         F.when(F.col("depth_km") < 70, "Shallow")
                         .when(F.col("depth_km") <= 300, "Intermediate").otherwise("Deep"))
             .withColumn("region", region_column())
             .withColumn("admin_area", F.when(F.col("place").contains(","),
                                              F.trim(F.element_at(F.split("place", ","), -1))))
             .drop("time_ms", "updated_ms"))
    rejected = checked.filter("reason <> ''").select("event_id", "reason", "payload")
    return clean, rejected, len(rows) - unique.count()

# %% [markdown]
# ## 4. Load idempoten, agregasi, dan audit
# Fact di-upsert berdasarkan `event_id`. Summary dihitung ulang dengan PySpark dari seluruh fact table, sehingga window yang tumpang tindih tidak terhitung dua kali.
# Semua penulisan data berada dalam satu transaksi.
# %%
FACT_COLS = ["event_id", "event_time_utc", "updated_utc", "event_date_utc", "event_hour_utc",
             "day_of_week", "magnitude", "magnitude_category", "depth_km", "depth_category",
             "latitude", "longitude", "place", "region", "admin_area", "tsunami", "alert",
             "significance", "event_type", "status"]
SUMMARIES = {
    "summary_magnitude": ["magnitude_category"],
    "summary_depth": ["depth_category"],
    "summary_time": ["event_date_utc", "event_hour_utc"],
    "summary_region": ["region"],
}


def connect(cfg):
    return psycopg2.connect(sslmode="require", options="-c timezone=UTC", **cfg) \
        if cfg.get("host") != "localhost" else psycopg2.connect(options="-c timezone=UTC", **cfg)


def insert_many(cur, table, cols, rows, suffix=""):
    if rows:
        execute_values(cur, f"INSERT INTO {table} ({','.join(cols)}) VALUES %s {suffix}",
                       rows, page_size=1000)


def rebuild_summaries(spark, cur):
    source = ["event_date_utc", "event_hour_utc", "magnitude_category", "depth_category",
              "region", "magnitude", "depth_km", "tsunami", "significance"]
    cur.execute(f"SELECT {','.join(source)} FROM fact_earthquake")
    data = cur.fetchall()
    schema = ("event_date_utc date, event_hour_utc int, magnitude_category string, depth_category string, "
              "region string, magnitude double, depth_km double, tsunami int, significance int")
    fact = spark.createDataFrame(data, schema)
    for table, keys in SUMMARIES.items():
        agg = fact.groupBy(*keys).agg(
            F.count("*").alias("event_count"),
            F.round(F.avg("magnitude"), 2).alias("avg_magnitude"),
            F.max("magnitude").alias("max_magnitude"),
            F.round(F.avg("depth_km"), 2).alias("avg_depth_km"),
            F.sum(F.coalesce("tsunami", F.lit(0))).alias("tsunami_count"),
            F.round(F.avg("significance"), 1).alias("avg_significance"))
        cur.execute(f"DELETE FROM {table}")
        insert_many(cur, table, agg.columns, [tuple(r) for r in agg.collect()])


def load(spark, cfg, run_id, clean, rejected):
    good = [tuple(r) for r in clean.select(*FACT_COLS).toLocalIterator()]
    bad = [(run_id, r.event_id, r.reason, r.payload) for r in rejected.toLocalIterator()]
    updates = ",".join(f"{c}=EXCLUDED.{c}" for c in FACT_COLS[1:])
    conn = connect(cfg)
    try:
        with conn, conn.cursor() as cur:
            insert_many(cur, "fact_earthquake", FACT_COLS, good,
                        f"ON CONFLICT (event_id) DO UPDATE SET {updates}, loaded_at=now() "
                        "WHERE fact_earthquake.updated_utc IS NULL "
                        "OR EXCLUDED.updated_utc >= fact_earthquake.updated_utc")
            # Event yang direvisi sumber hingga gagal aturan tidak boleh tertinggal di fact.
            revoked = [r[1] for r in bad if r[1] and r[2] != "out_of_window"]
            if revoked:
                cur.execute("DELETE FROM fact_earthquake WHERE event_id = ANY(%s)", (revoked,))
            insert_many(cur, "rejected_events", ["run_id", "event_id", "reason", "payload"], bad)
            rebuild_summaries(spark, cur)
    finally:
        conn.close()
    return len(good), len(bad)


def write_audit(cfg, row):
    conn = connect(cfg)
    try:
        with conn, conn.cursor() as cur:
            insert_many(cur, "pipeline_run_audit", list(row), [tuple(row.values())])
    finally:
        conn.close()


def run_pipeline(cfg, window_start, window_end, rows=None, spark=None):
    start, end = parse_utc(window_start), parse_utc(window_end)
    if start >= end:
        raise ValueError("window_start harus lebih awal dari window_end")
    began = time.time()
    audit = {"run_id": str(uuid.uuid4()), "window_start_utc": start, "window_end_utc": end,
             "raw_count": 0, "clean_count": 0, "rejected_count": 0, "duplicate_count": 0,
             "status": "FAILED", "error_message": None}
    try:
        spark = spark or get_spark()
        rows = extract(start, end) if rows is None else rows
        audit["raw_count"] = len(rows)
        clean, rejected, audit["duplicate_count"] = transform(spark, rows, start, end)
        audit["clean_count"], audit["rejected_count"] = load(spark, cfg, audit["run_id"], clean, rejected)
        audit["status"] = "SUCCESS"
    except Exception as exc:
        audit["error_message"] = str(exc)[:500]
        raise
    finally:
        audit["execution_duration_sec"] = round(time.time() - began, 2)
        write_audit(cfg, audit)
    return audit
