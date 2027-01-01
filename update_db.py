"""Build a compact gzipped SQLite database for GitHub Pages (sql.js in-browser).

Usage:
    python update_db.py [path/to/hkjc.sqlite]
"""

from __future__ import annotations

import gzip
import hashlib
import json
import shutil
import sqlite3
import sys
import tempfile
from pathlib import Path

REPO_DIR = Path(__file__).resolve().parent
DB_DIR = REPO_DIR / "db"
DEFAULT_SRC = REPO_DIR.parent / "hkjc-tianxi-db" / "hkjc.sqlite"


def build_web_db(src_db: Path, out_gz: Path | None = None) -> dict:
    """Build compact db/hkjc_web.sqlite.gz (+ optional release hkjc.sqlite.gz).

    Returns web artifact metadata dict (web_gz_hash, web_gz_bytes, web_raw_bytes).
    """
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

        # Keep minimal indexes so gzip stays tiny (~12 MB) while date/raceday lookups are instant
        dst.execute("CREATE INDEX idx_r_date ON runners(date)")
        dst.execute("CREATE INDEX idx_d_race ON dividends(date, venue, race_no, pool)")
        dst.commit()
        dst.execute("VACUUM")
        dst.execute("PRAGMA journal_mode = DELETE")
        dst.close()
        src.close()

        # Remove old chunked artifacts if present
        for old in DB_DIR.glob("hkjc.sqlite3.*"):
            old.unlink()
        old_cfg = DB_DIR / "config.json"
        if old_cfg.exists():
            old_cfg.unlink()

        web_gz = DB_DIR / "hkjc_web.sqlite.gz"
        with open(opt_db, "rb") as fin, gzip.open(web_gz, "wb", compresslevel=9) as fout:
            shutil.copyfileobj(fin, fout, length=1024 * 1024)

        gz_bytes = web_gz.read_bytes()
        gz_hash = hashlib.sha256(gz_bytes).hexdigest()[:12]
        info = {
            "web_gz_file": web_gz.name,
            "web_gz_hash": gz_hash,
            "web_gz_bytes": len(gz_bytes),
            "web_raw_bytes": opt_db.stat().st_size,
        }
        print(
            f"Built {web_gz.name}: {len(gz_bytes)/1024/1024:.2f} MB gzipped "
            f"(raw {opt_db.stat().st_size/1024/1024:.2f} MB, hash {gz_hash})"
        )

    if out_gz:
        with open(src_db, "rb") as fin, gzip.open(out_gz, "wb", compresslevel=6) as fout:
            shutil.copyfileobj(fin, fout, length=1024 * 1024)
        print(f"Wrote release gzipped DB: {out_gz} ({out_gz.stat().st_size/1024/1024:.2f} MB)")

    return info


if __name__ == "__main__":
    src = Path(sys.argv[1]) if len(sys.argv) > 1 else DEFAULT_SRC
    web_info = build_web_db(src)
    meta_p = DB_DIR / "meta.json"
    meta = json.loads(meta_p.read_text(encoding="utf-8")) if meta_p.exists() else {}
    meta.update(web_info)
    meta_p.write_text(json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8")
