# Migrating from Bitmagnet

You can migrate an existing Bitmagnet PostgreSQL database into BitTrawler's monthly SQLite partitions while preserving `info_hash`, file counts, `primary_file`, seeder/leecher counts, and existing TMDB `content_id` matches. BitTrawler's `reclassify` command then fills in subcategories, episode metadata (`seasons`, `episodes`, `kind`), and optionally purges blocked/deceptive torrents—without re-querying TMDB.

## Prerequisites

1. **Initialize BitTrawler once** so `settings.db` and an initial `torrents-YYYY-MM.db` exist.
2. **Set retention** (`store.retention_months`) to `0` (or your preferred window) in BitTrawler's settings so older imported partitions are not pruned on startup.
3. **Stop BitTrawler** and the **Bitmagnet app** container, leaving only Bitmagnet's PostgreSQL container running.

## 1. Check Your Bitmagnet Date Range

```bash
docker exec -i bitmagnet-postgres psql -U postgres -d bitmagnet \
  -c "SELECT MIN(created_at), MAX(created_at) FROM torrents;"
```

## 2. Export Month-by-Month from PostgreSQL

Exporting one month at a time keeps memory usage low and makes large migrations resumable. Adjust `START`, `END`, `PG_CONTAINER`, and `EXPORT_DIR` to match your setup:

```bash
#!/usr/bin/env bash
set -euo pipefail

PG_CONTAINER="bitmagnet-postgres"
EXPORT_DIR="./bm_export"
START="2024-02" # earliest YYYY-MM from step 1
END="2026-12"   # latest YYYY-MM from step 1

mkdir -p "$EXPORT_DIR"
ym="$START"

while [[ ! "$ym" > "$END" ]]; do
  next_ym=$(date -u -d "${ym}-01 +1 month" +%Y-%m)
  csv="${EXPORT_DIR}/${ym}.csv"

  if [ ! -f "$csv" ]; then
    echo "[$(date +%H:%M:%S)] Exporting ${ym}..."
    docker exec -i "$PG_CONTAINER" psql -X -q -v ON_ERROR_STOP=1 -U postgres -d bitmagnet <<SQL> "${csv}.tmp"
COPY (
  SELECT
    encode(t.info_hash, 'hex') AS info_hash,
    t.name,
    t.size,
    EXTRACT(EPOCH FROM t.created_at)::bigint AS created_at,
    COALESCE(t.files_count, CASE WHEN t.files_status = 'single' THEN 1 ELSE 0 END) AS files_count,
    CASE
      WHEN t.files_status = 'single' THEN t.name
      ELSE COALESCE(pf.path, t.name)
    END AS primary_file,
    COALESCE(src.seeders, 0) AS seeders,
    COALESCE(src.leechers, 0) AS leechers,
    COALESCE(tc.content_type, '') AS content_type,
    COALESCE(tc.content_source, '') AS content_source,
    COALESCE(tc.content_id, '') AS content_id
  FROM torrents t
  LEFT JOIN LATERAL (
    SELECT MAX(ts.seeders) AS seeders, MAX(ts.leechers) AS leechers
    FROM torrents_torrent_sources ts
    WHERE ts.info_hash = t.info_hash
  ) src ON true
  LEFT JOIN LATERAL (
    SELECT tf.path
    FROM torrent_files tf
    WHERE t.files_status != 'single' AND tf.info_hash = t.info_hash
    ORDER BY tf.size DESC NULLS LAST, tf."index" ASC
    LIMIT 1
  ) pf ON true
  LEFT JOIN LATERAL (
    SELECT c.content_type, c.content_source, c.content_id
    FROM torrent_contents c
    WHERE c.info_hash = t.info_hash
    ORDER BY (c.content_source = 'tmdb') DESC NULLS LAST, (c.content_id IS NOT NULL) DESC
    LIMIT 1
  ) tc ON true
  WHERE t.created_at >= '${ym}-01 00:00:00+00'
    AND t.created_at <  '${next_ym}-01 00:00:00+00'
) TO STDOUT WITH (FORMAT csv, HEADER true);
SQL
    mv "${csv}.tmp" "$csv"
  fi
  ym="$next_ym"
done
```

## 3. Load CSVs into BitTrawler SQLite Partitions

Save the loader below as `load_bitmagnet.py` and run `python3 load_bitmagnet.py ./bm_export /path/to/bittrawler/data`. It safely deduplicates if a monthly DB already exists, builds indexes and FTS5 tables, and copies `PRAGMA user_version` from an existing partition:

```python
#!/usr/bin/env python3
import csv, sqlite3, sys
from pathlib import Path

csv.field_size_limit(10 * 1024 * 1024)
EXPORT_DIR, DATA_DIR = Path(sys.argv[1]), Path(sys.argv[2])

CAT_MAP = {
    "movie": 2000, "music": 3000, "audiobook": 3030, "software": 4000,
    "tv_show": 5000, "xxx": 6000, "ebook": 7020, "comic": 7030,
}

SCHEMA = """
CREATE TABLE IF NOT EXISTS torrents (
    id INTEGER PRIMARY KEY, info_hash BLOB NOT NULL, name TEXT NOT NULL,
    size INTEGER NOT NULL, created_at INTEGER NOT NULL, category INTEGER NOT NULL,
    content_id INTEGER, seasons TEXT, episodes TEXT, kind TEXT, air_date TEXT,
    files_count INTEGER, primary_file TEXT, seeders INTEGER NOT NULL, leechers INTEGER NOT NULL
);
"""

INDEXES_FTS = """
CREATE INDEX IF NOT EXISTS torrents_created_at_idx ON torrents (created_at);
CREATE INDEX IF NOT EXISTS torrents_category_created_at_idx ON torrents (category, created_at);
CREATE INDEX IF NOT EXISTS torrents_content_id_idx ON torrents (content_id) WHERE content_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS torrents_info_hash_idx ON torrents (info_hash);
CREATE INDEX IF NOT EXISTS torrents_air_date_idx ON torrents (air_date) WHERE air_date IS NOT NULL;
CREATE VIRTUAL TABLE IF NOT EXISTS torrents_fts USING fts5(
    name, seasons, episodes, kind, content='torrents', content_rowid='id',
    tokenize='unicode61 remove_diacritics 2'
);
"""

TRIGGERS = """
CREATE TRIGGER IF NOT EXISTS torrents_ai AFTER INSERT ON torrents BEGIN
    INSERT INTO torrents_fts (rowid, name, seasons, episodes, kind)
    VALUES (new.id, new.name, new.seasons, new.episodes, new.kind);
END;
CREATE TRIGGER IF NOT EXISTS torrents_ad AFTER DELETE ON torrents BEGIN
    INSERT INTO torrents_fts (torrents_fts, rowid, name, seasons, episodes, kind)
    VALUES ('delete', old.id, old.name, old.seasons, old.episodes, old.kind);
END;
CREATE TRIGGER IF NOT EXISTS torrents_au AFTER UPDATE ON torrents BEGIN
    INSERT INTO torrents_fts (torrents_fts, rowid, name, seasons, episodes, kind)
    VALUES ('delete', old.id, old.name, old.seasons, old.episodes, old.kind);
    INSERT INTO torrents_fts (rowid, name, seasons, episodes, kind)
    VALUES (new.id, new.name, new.seasons, new.episodes, new.kind);
END;
"""

def ref_user_version() -> int:
    for db in sorted(DATA_DIR.glob("torrents-*.db")):
        with sqlite3.connect(str(db)) as c:
            v = int(c.execute("PRAGMA user_version;").fetchone()[0])
            if v:
                return v
    return 1

user_ver = ref_user_version()

for csv_path in sorted(EXPORT_DIR.glob("*.csv")):
    db_path = DATA_DIR / f"torrents-{csv_path.stem}.db"
    existed = db_path.exists()
    conn = sqlite3.connect(str(db_path))
    if not existed:
        conn.execute("PRAGMA page_size = 4096;")
    conn.execute("PRAGMA journal_mode = WAL;")
    conn.execute("PRAGMA synchronous = NORMAL;")
    conn.execute("PRAGMA temp_store = MEMORY;")
    conn.execute("PRAGMA cache_size = -131072;")
    conn.executescript(SCHEMA)
    conn.executescript("DROP TRIGGER IF EXISTS torrents_ai; DROP TRIGGER IF EXISTS torrents_ad; DROP TRIGGER IF EXISTS torrents_au;")

    seen = {bytes(h) for (h,) in conn.execute("SELECT info_hash FROM torrents;")} if existed else set()
    batch, inserted = [], 0

    with csv_path.open("r", encoding="utf-8", errors="replace", newline="") as f:
        for r in csv.DictReader(f):
            ih = bytes.fromhex(r["info_hash"].strip())
            if ih in seen:
                continue
            seen.add(ih)
            name = r["name"].replace("\x00", "")
            cid = int(r["content_id"]) if r["content_source"] == "tmdb" and r["content_id"].isdigit() else None
            batch.append((
                ih, name, int(r["size"] or 0), int(r["created_at"]),
                CAT_MAP.get(r["content_type"], 8000), cid,
                int(r["files_count"] or 0), r["primary_file"].replace("\x00", "") or name,
                int(r["seeders"] or 0), int(r["leechers"] or 0),
            ))
            inserted += 1
            if len(batch) >= 25000:
                conn.executemany(
                    "INSERT INTO torrents (info_hash,name,size,created_at,category,content_id,files_count,primary_file,seeders,leechers) "
                    "VALUES (?,?,?,?,?,?,?,?,?,?)", batch
                )
                conn.commit()
                batch.clear()

    if batch:
        conn.executemany(
            "INSERT INTO torrents (info_hash,name,size,created_at,category,content_id,files_count,primary_file,seeders,leechers) "
            "VALUES (?,?,?,?,?,?,?,?,?,?)", batch
        )
        conn.commit()

    conn.executescript(INDEXES_FTS)
    conn.execute("INSERT INTO torrents_fts(torrents_fts) VALUES('rebuild');")
    conn.executescript(TRIGGERS)
    conn.execute(f"PRAGMA user_version = {user_ver};")
    conn.commit()
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
    qc = conn.execute("PRAGMA quick_check;").fetchone()[0]
    conn.close()
    print(f"{db_path.name}: inserted={inserted:,}, quick_check={qc}")
```

## 4. Reclassify and Start BitTrawler

Ensure the imported `.db` files match the UID/GID BitTrawler runs as, then run `reclassify` to assign detailed subcategories, parse TV season/episode metadata, and optionally drop deceptive/blocked torrents:

```bash
# Dry run first (optional)
docker compose run --rm bittrawler reclassify -limit 1000

# Apply across the full index (omit -delete-rejected to keep rejected rows)
docker compose run --rm bittrawler reclassify -apply -delete-rejected
```

> **Large index note:** `reclassify` buffers pending changes in RAM during the scan phase before committing them month-by-month to SQLite. On tens of millions of rows, ensure adequate RAM and do not stop the container if log output pauses after the scan finishes—watch `.db-wal` file timestamps to confirm writes are progressing.

Once `reclassify` exits cleanly, start BitTrawler (`docker compose up -d bittrawler`), verify search/Torznab queries, and delete the temporary `./bm_export` directory.
