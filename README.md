# Platform data gempa berbasis window UTC

USGS Earthquake API → PySpark (Colab) → Supabase PostgreSQL → Streamlit Community Cloud. DAG Airflow tersedia sebagai pelengkap.

## Tautan

- Repository GitHub: [isi]
- Aplikasi Streamlit: [isi]

## Menjalankan

1. Jalankan `sql/schema.sql` di Supabase SQL Editor.
2. Di Supabase, buka Connect → Session pooler, lalu catat host, port, database, user, dan password.
3. Upload `ETL_Gempa_UTC.ipynb` ke Colab, isi Colab Secrets `PG_HOST`, `PG_PORT`, `PG_DBNAME`, `PG_USER`, `PG_PASSWORD`, lalu Run all dua kali.
4. Jalankan `sql/verify.sql` di SQL Editor. Query pertama harus menghasilkan 0 baris.
5. Push `app.py`, `requirements.txt`, `pipeline.py`, `sql/`, `dags/`, dan notebook ke GitHub.
6. Buat app di Streamlit Community Cloud dengan file `app.py`, lalu isi Secrets:

```toml
[postgres]
host = "..."
port = 5432
dbname = "postgres"
user = "postgres.<project-ref>"
password = "..."
```

Jangan commit `.streamlit/secrets.toml`.

## Airflow di Google Cloud Shell (opsional)

```bash
pip install apache-airflow==2.11.2 pyspark psycopg2-binary requests
export PATH="$HOME/.local/bin:$PATH"
mkdir -p ~/airflow/project ~/airflow/dags ~/airflow/data
cp pipeline.py ~/airflow/project/
cp dags/quake_window_etl.py ~/airflow/dags/
export PG_HOST=... PG_PORT=5432 PG_DBNAME=postgres PG_USER=... PG_PASSWORD=...
airflow standalone
```

PySpark memerlukan Java (`java -version`). Window bisa diubah lewat `WINDOW_START` dan `WINDOW_END`.

Setelah mengubah `pipeline.py`, jalankan `python build_nb.py` agar notebook ikut diperbarui.

## Spark dan warehouse (Role 2)

- Quality gate memisahkan record yang ditolak ke `rejected_events` beserta alasannya.
- `fact_earthquake` di-upsert berdasarkan `event_id`, sehingga re-run tidak membuat duplikat.
- Empat tabel summary dihitung ulang dari seluruh fact table.
- Setiap run dicatat di `pipeline_run_audit`.

Hasil uji window 1–14 Desember 2026: 5.520 raw, 5.260 clean, 260 ditolak, 0 duplikat.

## Dashboard dan deployment (Role 3)

- `app.py` membaca Supabase lewat Session Pooler, dengan kredensial dari Streamlit Secrets.
- Filter: tanggal dan jam UTC, wilayah, magnitudo, kedalaman, flag tsunami, level alert, dan tipe event.
- Tampilan: KPI, tren, distribusi, wilayah dan peta episentrum, data explorer, serta riwayat run.
- Data di-cache 10 menit dan bisa dimuat ulang dengan tombol di sidebar.

