import nbformat as nbf

nb = nbf.v4.new_notebook()
cells = [nbf.v4.new_markdown_cell("# ETL gempa berbasis window UTC\nKelompok: [isi]. Anggota: [nama, NIM].\n\nSebelum Run all: jalankan `sql/schema.sql` di Supabase, lalu isi Colab Secrets `PG_HOST`, `PG_PORT`, `PG_DBNAME`, `PG_USER`, `PG_PASSWORD` dari halaman Session Pooler."),
         nbf.v4.new_code_cell("!pip install -q pyspark psycopg2-binary requests")]
for block in open("pipeline.py").read().split("# %%"):
    if not block.strip():
        continue
    if block.startswith(" [markdown]"):
        text = "\n".join(l[2:] for l in block.split("\n")[1:] if l.startswith("# "))
        cells.append(nbf.v4.new_markdown_cell(text))
    else:
        cells.append(nbf.v4.new_code_cell(block.strip()))
cells += [
    nbf.v4.new_markdown_cell("## 5. Jalankan pipeline\nJalankan cell ini dua kali untuk membuktikan re-run tidak membuat duplikat. Lalu ubah WINDOW_END untuk uji perluasan window."),
    nbf.v4.new_code_cell('from google.colab import userdata\n\ncfg = {k: userdata.get(f"PG_{k.upper()}") for k in ["host", "port", "dbname", "user", "password"]}\nWINDOW_START = "2026-12-01T00:00:00Z"\nWINDOW_END = "2026-12-13T00:00:00Z"\nrun_pipeline(cfg, WINDOW_START, WINDOW_END)'),
    nbf.v4.new_markdown_cell("## 6. Verifikasi dan analisis"),
    nbf.v4.new_code_cell('import pandas as pd\n\ndef sql(text):\n    conn = connect(cfg)\n    with conn, conn.cursor() as cur:\n        cur.execute(text)\n        out = pd.DataFrame(cur.fetchall(), columns=[c[0] for c in cur.description])\n    conn.close()\n    return out\n\ndisplay(sql("SELECT COUNT(*) total_rows, COUNT(DISTINCT event_id) unique_ids, MIN(event_time_utc), MAX(event_time_utc) FROM fact_earthquake"))\ndisplay(sql("SELECT * FROM pipeline_run_audit ORDER BY created_at DESC"))\ndisplay(sql("SELECT reason, COUNT(*) FROM rejected_events WHERE run_id = (SELECT run_id FROM pipeline_run_audit WHERE status=\'SUCCESS\' ORDER BY created_at DESC LIMIT 1) GROUP BY reason ORDER BY 2 DESC"))\ndisplay(sql("SELECT depth_category, COUNT(*) events, AVG(significance) avg_sig, AVG(tsunami) tsunami_share, COUNT(alert) with_alert FROM fact_earthquake GROUP BY depth_category"))'),
]
nb.cells = cells
nbf.write(nb, "ETL_Gempa_UTC.ipynb")
