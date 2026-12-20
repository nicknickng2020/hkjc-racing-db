"""Rebuild optimized SQLite chunks for GitHub Pages (sql.js-httpvfs).

Usage:
    python update_db.py [path/to/hkjc.sqlite]
"""

from __future__ import annotations

import datetime
import gzip
import json
import shutil
import sqlite3
import sys
import tempfile
from pathlib import Path

REPO_DIR = Path(__file__).resolve().parent
DB_DIR = REPO_DIR / "db"
DEFAULT_SRC = REPO_DIR.parent / "hkjc-tianxi-db" / "hkjc.sqlite"
CHUNK_SIZE = 10 * 1024 * 1024  # 10 MiB


def build_web_chunks(src_db: Path, out_gz: Path | None = None) -> None:
    if not src_db.exists():
        raise SystemExit(f"Source DB not found: {src_db}")

    DB_DIR.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as td:
        opt_db = Path(td) / "hkjc_web.sqlite"
        src = sqlite3.connect(f"file:{src_db.as_posix()}?mode=ro", uri=True)
        dst = sqlite3.connect(opt_db)
        dst.execute("PRAGMA page_size = 4096")
        dst.execute("PRAGMA journal_mode = OFF")
        dst.execute("PRAGMA synchronous = OFF")

        dst.execute("""
        CREATE TABLE runners (
            id INTEGER PRIMARY KEY,
            date TEXT NOT NULL, venue TEXT NOT NULL, race_no INTEGER NOT NULL,
            race_class TEXT, distance_m INTEGER, going TEXT, course TEXT, course_code TEXT,
            place_raw TEXT, place_num INTEGER, started INTEGER NOT NULL, field_size INTEGER,
            horse_no TEXT, horse_code TEXT, clean_name TEXT, jockey TEXT, trainer TEXT,
            actual_wt_lbs INTEGER, declared_wt_lbs INTEGER, draw INTEGER, lbw TEXT,
            running_pos TEXT, finish_time TEXT, win_odds REAL, is_fav INTEGER,
            win_div REAL, place_div REAL, gear TEXT, wearing_b INTEGER,
            explicit_b1 INTEGER, is_first_b INTEGER, prior_starts INTEGER,
            prev_date TEXT, prev_venue TEXT, prev_place_num INTEGER, prev_win_odds REAL,
            prev_is_fav INTEGER, prev_trainer TEXT, prev_jockey TEXT,
            prev_class TEXT, prev_dist INTEGER, prev_had_b INTEGER
        )
        """)
        dst.execute("CREATE TABLE commentaries (id INTEGER PRIMARY KEY, commentary TEXT)")
        dst.execute("""
        CREATE TABLE dividends (
            date TEXT NOT NULL, venue TEXT NOT NULL, race_no INTEGER NOT NULL,
            pool TEXT NOT NULL, combination TEXT NOT NULL, dividend_hkd REAL NOT NULL
        )
        """)
        dst.execute("CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)")

        cols = [
            "date","venue","race_no","race_class","distance_m","going","course","course_code",
            "place_raw","place_num","started","field_size","horse_no","horse_code","clean_name",
            "jockey","trainer","actual_wt_lbs","declared_wt_lbs","draw","lbw","running_pos",
            "finish_time","win_odds","is_fav","win_div","place_div","gear","wearing_b",
            "explicit_b1","is_first_b","prior_starts","prev_date","prev_venue","prev_place_num",
            "prev_win_odds","prev_is_fav","prev_trainer","prev_jockey","prev_class","prev_dist","prev_had_b"
        ]
        ins_r = f"INSERT INTO runners VALUES ({','.join(['?']*(len(cols)+1))})"
        ins_c = "INSERT INTO commentaries VALUES (?, ?)"
        q = f"SELECT {', '.join(cols)}, commentary FROM runners ORDER BY date DESC, venue ASC, race_no ASC, COALESCE(place_num, 99) ASC"

        br, bc = [], []
        rid = 0
        for row in src.execute(q):
            rid += 1
            br.append((rid, *row[:-1]))
            if row[-1]:
                bc.append((rid, row[-1]))
            if len(br) >= 5000:
                dst.executemany(ins_r, br)
                dst.executemany(ins_c, bc)
                br.clear()
                bc.clear()
        if br:
            dst.executemany(ins_r, br)
            dst.executemany(ins_c, bc)

        div_rows = src.execute(
            "SELECT date, venue, race_no, pool, combination, dividend_hkd FROM dividends ORDER BY date DESC, venue ASC, race_no ASC, pool ASC"
        ).fetchall()
        dst.executemany("INSERT INTO dividends VALUES (?,?,?,?,?,?)", div_rows)

        row_m = src.execute("""
            SELECT MIN(date), MAX(date), COUNT(*),
                   SUM(CASE WHEN started=1 THEN 1 ELSE 0 END),
                   COUNT(DISTINCT date),
                   COUNT(DISTINCT date || '|' || venue || '|' || race_no),
                   COUNT(DISTINCT horse_code)
            FROM runners
        """).fetchone()
        meta_obj = {
            "min_date": row_m[0],
            "max_date": row_m[1],
            "total_rows": row_m[2],
            "started_rows": row_m[3],
            "days": row_m[4],
            "races": row_m[5],
            "horses": row_m[6],
            "dividends": len(div_rows),
            "raw_db_size_mb": round(src_db.stat().st_size / 1024 / 1024, 1),
            "jockeys": [r[0] for r in src.execute("SELECT jockey, COUNT(*) c FROM runners WHERE started=1 AND date>='2023-09-01' AND jockey!='' GROUP BY jockey HAVING c>=20 ORDER BY c DESC")],
            "trainers": [r[0] for r in src.execute("SELECT trainer, COUNT(*) c FROM runners WHERE started=1 AND date>='2023-09-01' AND trainer!='' GROUP BY trainer HAVING c>=20 ORDER BY c DESC")],
            "distances": [r[0] for r in src.execute("SELECT DISTINCT distance_m FROM runners WHERE distance_m IS NOT NULL ORDER BY distance_m")],
            "course_codes": [r[0] for r in src.execute("SELECT DISTINCT course_code FROM runners WHERE course_code IS NOT NULL AND course_code!='' ORDER BY course_code")],
            "dates": [r[0] for r in src.execute("SELECT DISTINCT date FROM runners ORDER BY date DESC LIMIT 250")],
        }
        dst.execute("INSERT INTO meta VALUES ('summary', ?)", (json.dumps(meta_obj, ensure_ascii=False),))

        dst.execute("CREATE INDEX idx_r_date ON runners(date)")
        dst.execute("CREATE INDEX idx_r_jockey ON runners(jockey, date)")
        dst.execute("CREATE INDEX idx_r_trainer ON runners(trainer, date)")
        dst.execute("CREATE INDEX idx_r_vcd ON runners(venue, course_code, distance_m, date)")
        dst.execute("CREATE INDEX idx_r_b1 ON runners(date) WHERE is_first_b = 1")
        dst.execute("CREATE INDEX idx_r_repeat ON runners(date, trainer) WHERE prev_place_num = 1 AND prev_trainer = trainer")
        dst.execute("CREATE INDEX idx_r_hv_fl ON runners(date) WHERE prev_venue = '跑馬地' AND prev_is_fav = 1 AND prev_place_num > 1")
        dst.execute("CREATE INDEX idx_r_st_fl ON runners(date) WHERE prev_venue = '沙田' AND prev_is_fav = 1 AND prev_place_num > 1")
        dst.execute("CREATE INDEX idx_r_top3d ON runners(date, trainer) WHERE prior_starts = 1 AND prev_place_num IN (1, 2, 3)")
        dst.execute("CREATE INDEX idx_d_race ON dividends(date, venue, race_no, pool)")
        dst.execute("ANALYZE")
        dst.commit()
        dst.execute("VACUUM")
        dst.execute("PRAGMA journal_mode = DELETE")
        dst.close()
        src.close()

        for old in DB_DIR.glob("*"):
            old.unlink()
        total = 0
        with open(opt_db, "rb") as f:
            i = 0
            while True:
                buf = f.read(CHUNK_SIZE)
                if not buf:
                    break
                (DB_DIR / f"hkjc.sqlite3.{i:03d}").write_bytes(buf)
                total += len(buf)
                i += 1

        cfg = {
            "serverMode": "chunked",
            "requestChunkSize": 4096,
            "databaseLengthBytes": total,
            "serverChunkSize": CHUNK_SIZE,
            "urlPrefix": "hkjc.sqlite3.",
            "suffixLength": 3,
            "cacheBust": datetime.date.today().strftime("%Y%m%d"),
        }
        (DB_DIR / "config.json").write_text(json.dumps(cfg, indent=2), encoding="utf-8")
        print(f"Built {i} chunks ({total/1024/1024:.2f} MB) for {meta_obj['max_date']}")

    if out_gz:
        with open(src_db, "rb") as fin, gzip.open(out_gz, "wb", compresslevel=6) as fout:
            shutil.copyfileobj(fin, fout, length=1024 * 1024)
        print(f"Wrote gzipped DB: {out_gz} ({out_gz.stat().st_size/1024/1024:.2f} MB)")


if __name__ == "__main__":
    src = Path(sys.argv[1]) if len(sys.argv) > 1 else DEFAULT_SRC
    build_web_chunks(src)
