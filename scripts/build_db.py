"""Build a fast indexed SQLite database from the cloned tianxi-racing HKJC CSV archive.

Keeps raw CSVs and hkjc.sqlite outside horse-racing-tracker (in ../hkjc-tianxi-db/)
so the main GitHub repo stays lightweight.
"""

from __future__ import annotations

import csv
import glob
import os
import re
import sqlite3
import sys
import time
from collections import defaultdict
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
DEFAULT_DB_REPO = BASE_DIR.parent / "hkjc-tianxi-db"

HORSE_CODE_RE = re.compile(r"\(([A-Za-z0-9]+)\)\s*$")
PLACE_NUM_RE = re.compile(r"^\s*(\d+)")
COURSE_CODE_RE = re.compile(r'"([^"]+)"')
NON_STARTER_RE = re.compile(r"^(WV|WX|W|-|SCR|VOID|DNC)", re.IGNORECASE)


def parse_float(val: str | None) -> float | None:
    if val is None:
        return None
    s = str(val).strip().replace(",", "")
    if not s or s in ("-", "---", "N/A"):
        return None
    try:
        return float(s)
    except ValueError:
        return None


def parse_int(val: str | None) -> int | None:
    if val is None:
        return None
    s = str(val).strip()
    if not s or s in ("-", "---"):
        return None
    m = PLACE_NUM_RE.match(s)
    if m:
        return int(m.group(1))
    return None


def parse_horse(raw_name: str | None) -> tuple[str, str]:
    s = (raw_name or "").strip()
    m = HORSE_CODE_RE.search(s)
    if m:
        code = m.group(1).upper()
        clean = s[: m.start()].strip()
        return code, clean
    return "", s


def parse_course_code(course_raw: str | None) -> str:
    s = (course_raw or "").strip()
    if "全天候" in s or "泥" in s:
        return "AWT"
    m = COURSE_CODE_RE.search(s)
    if m:
        return m.group(1).strip().upper()
    return s


def has_blinkers_token(gear: str | None) -> tuple[int, int]:
    """Return (wearing_b, explicit_b1) for HKJC gear string.

    HKJC examples: 'B', 'B1', 'B2', 'B/TT', 'PC-/B1', 'B-/V2/TT' (B- means removed!).
    """
    s = (gear or "").strip().upper()
    if not s or s in ("-", "---"):
        return 0, 0
    wearing_b = 0
    explicit_b1 = 0
    for tok in s.split("/"):
        tok = tok.strip()
        if tok in ("B", "B1", "B2", "B3", "BO", "BO1", "BO2"):
            wearing_b = 1
        if tok in ("B1", "BO1"):
            explicit_b1 = 1
    return wearing_b, explicit_b1


def build_database(repo_dir: Path) -> Path:
    t0 = time.time()
    data_dir = repo_dir / "data"
    if not data_dir.is_dir():
        raise FileNotFoundError(f"Missing data directory: {data_dir}")

    out_db = repo_dir / "hkjc.sqlite"
    tmp_db = repo_dir / "hkjc.sqlite.tmp"
    if tmp_db.exists():
        tmp_db.unlink()

    # 1) Load commentary (gear + commentary text) keyed by (date, venue, race_no, horse_code or horse_no)
    comm_files = sorted(glob.glob(str(data_dir / "[0-9][0-9][0-9][0-9]" / "commentary_*.csv")))
    comm_map: dict[tuple[str, str, int, str], tuple[str, str]] = {}
    for fp in comm_files:
        with open(fp, "r", encoding="utf-8-sig", newline="") as f:
            reader = csv.DictReader(f)
            for row in reader:
                d = (row.get("date") or "").strip()
                v = (row.get("venue") or "").strip()
                rn = parse_int(row.get("race_no"))
                if not d or not v or rn is None:
                    continue
                hcode, _ = parse_horse(row.get("horse_name"))
                hno = (row.get("horse_no") or "").strip()
                key_id = hcode or f"NO:{hno}"
                gear = (row.get("gear") or "").strip()
                comm = (row.get("commentary") or "").strip()
                comm_map[(d, v, rn, key_id)] = (gear, comm)

    print(f"Loaded commentary from {len(comm_files)} files ({len(comm_map)} rows).")

    # 2) Load dividends keyed for quick win/place lookup + full dividends table
    div_files = sorted(glob.glob(str(data_dir / "[0-9][0-9][0-9][0-9]" / "dividends_*.csv")))
    win_div_map: dict[tuple[str, str, int, str], float] = {}
    place_div_map: dict[tuple[str, str, int, str], float] = {}
    div_rows: list[tuple] = []

    for fp in div_files:
        with open(fp, "r", encoding="utf-8-sig", newline="") as f:
            reader = csv.DictReader(f)
            for row in reader:
                d = (row.get("date") or "").strip()
                v = (row.get("venue") or "").strip()
                rn = parse_int(row.get("race_no"))
                pool = (row.get("pool") or "").strip()
                comb = (row.get("combination") or "").strip()
                div = parse_float(row.get("dividend_hkd"))
                if not d or not v or rn is None or not pool or div is None:
                    continue
                div_rows.append((d, v, rn, pool, comb, div))
                if pool == "獨贏" and comb.isdigit():
                    win_div_map[(d, v, rn, comb)] = div
                elif pool == "位置" and comb.isdigit():
                    place_div_map[(d, v, rn, comb)] = div

    print(f"Loaded dividends from {len(div_files)} files ({len(div_rows)} rows).")

    # 3) Load results and deduplicate on (date, venue, race_no, horse_code/horse_no)
    res_files = sorted(glob.glob(str(data_dir / "[0-9][0-9][0-9][0-9]" / "results_*.csv")))
    races: dict[tuple[str, str, int], list[dict]] = defaultdict(list)
    seen_keys: set[tuple[str, str, int, str]] = set()
    skipped_files = 0
    bad_rows = 0

    for fp in res_files:
        try:
            with open(fp, "r", encoding="utf-8-sig", newline="") as f:
                reader = csv.DictReader(f)
                for row in reader:
                    d = (row.get("date") or "").strip()
                    v = (row.get("venue") or "").strip()
                    rn = parse_int(row.get("race_no"))
                    if not d or not v or rn is None:
                        bad_rows += 1
                        continue
                    raw_status = (row.get("race_status") or "").strip()
                    if raw_status and "取消" in raw_status:
                        continue
                    hno = (row.get("horse_no") or "").strip()
                    hcode, clean_name = parse_horse(row.get("horse_name"))
                    uniq = hcode or f"NO:{hno}"
                    key = (d, v, rn, uniq)
                    if key in seen_keys:
                        continue
                    seen_keys.add(key)

                    place_raw = (row.get("place") or "").strip()
                    place_num = parse_int(place_raw)
                    odds = parse_float(row.get("win_odds"))
                    started = 1 if (not NON_STARTER_RE.match(place_raw) and odds is not None and odds > 0) else 0

                    gear, comm = comm_map.get((d, v, rn, uniq), ("", ""))
                    if not gear and not comm and hno:
                        gear, comm = comm_map.get((d, v, rn, f"NO:{hno}"), ("", ""))
                    wearing_b, explicit_b1 = has_blinkers_token(gear)

                    win_div = win_div_map.get((d, v, rn, hno), 0.0) if started else 0.0
                    place_div = place_div_map.get((d, v, rn, hno), 0.0) if started else 0.0
                    course_raw = (row.get("course") or "").strip()

                    races[(d, v, rn)].append(
                        {
                            "date": d,
                            "venue": v,
                            "race_no": rn,
                            "race_class": (row.get("race_class") or "").strip(),
                            "distance_m": parse_int(row.get("distance_m")),
                            "going": (row.get("going") or "").strip(),
                            "course": course_raw,
                            "course_code": parse_course_code(course_raw),
                            "place_raw": place_raw,
                            "place_num": place_num,
                            "started": started,
                            "horse_no": hno,
                            "horse_code": hcode,
                            "clean_name": clean_name,
                            "jockey": (row.get("jockey") or "").strip(),
                            "trainer": (row.get("trainer") or "").strip(),
                            "actual_wt_lbs": parse_int(row.get("actual_wt_lbs")),
                            "declared_wt_lbs": parse_int(row.get("declared_wt_lbs")),
                            "draw": parse_int(row.get("draw")),
                            "lbw": (row.get("lbw") or "").strip(),
                            "running_pos": (row.get("running_position") or "").strip(),
                            "finish_time": (row.get("finish_time") or "").strip(),
                            "win_odds": odds,
                            "win_div": win_div,
                            "place_div": place_div,
                            "gear": gear,
                            "wearing_b": wearing_b,
                            "explicit_b1": explicit_b1,
                            "commentary": comm,
                        }
                    )
        except Exception as exc:
            skipped_files += 1
            print(f"Warning: skipped {fp}: {exc}", file=sys.stderr)

    # 4) Compute race-level favorite & field_size, then chronological per-horse lag features
    all_runners: list[dict] = []
    for race_key in sorted(races.keys()):
        group = races[race_key]
        starters = [r for r in group if r["started"] == 1]
        field_size = len(starters)
        min_odds = min((r["win_odds"] for r in starters if r["win_odds"] is not None), default=None)
        for r in group:
            r["field_size"] = field_size
            r["is_fav"] = (
                1
                if (r["started"] == 1 and min_odds is not None and r["win_odds"] == min_odds)
                else 0
            )
            all_runners.append(r)

    # Ensure strictly chronological order for lag computation
    all_runners.sort(key=lambda r: (r["date"], r["venue"], r["race_no"], r["horse_code"], r["horse_no"]))

    horse_hist: dict[str, dict] = {}
    runner_tuples: list[tuple] = []
    for r in all_runners:
        hc = r["horse_code"]
        prev = horse_hist.get(hc) if hc else None

        if prev:
            prior_starts = prev["starts"]
            prev_date = prev["date"]
            prev_venue = prev["venue"]
            prev_place_num = prev["place_num"]
            prev_win_odds = prev["win_odds"]
            prev_is_fav = prev["is_fav"]
            prev_trainer = prev["trainer"]
            prev_jockey = prev["jockey"]
            prev_class = prev["race_class"]
            prev_dist = prev["distance_m"]
            prev_had_b = prev["ever_b"]
            is_first_b = 1 if (r["started"] == 1 and r["wearing_b"] == 1 and prev["ever_b"] == 0) else 0
        else:
            prior_starts = 0
            prev_date = None
            prev_venue = None
            prev_place_num = None
            prev_win_odds = None
            prev_is_fav = 0
            prev_trainer = None
            prev_jockey = None
            prev_class = None
            prev_dist = None
            prev_had_b = 0
            is_first_b = 0

        runner_tuples.append(
            (
                r["date"],
                r["venue"],
                r["race_no"],
                r["race_class"],
                r["distance_m"],
                r["going"],
                r["course"],
                r["course_code"],
                r["place_raw"],
                r["place_num"],
                r["started"],
                r["field_size"],
                r["horse_no"],
                r["horse_code"],
                r["clean_name"],
                r["jockey"],
                r["trainer"],
                r["actual_wt_lbs"],
                r["declared_wt_lbs"],
                r["draw"],
                r["lbw"],
                r["running_pos"],
                r["finish_time"],
                r["win_odds"],
                r["is_fav"],
                r["win_div"],
                r["place_div"],
                r["gear"],
                r["wearing_b"],
                r["explicit_b1"],
                is_first_b,
                prior_starts,
                prev_date,
                prev_venue,
                prev_place_num,
                prev_win_odds,
                prev_is_fav,
                prev_trainer,
                prev_jockey,
                prev_class,
                prev_dist,
                prev_had_b,
                r["commentary"],
            )
        )

        # Only advance history on actual starts (ignore scratched WV runs)
        if hc and r["started"] == 1:
            horse_hist[hc] = {
                "starts": prior_starts + 1,
                "date": r["date"],
                "venue": r["venue"],
                "place_num": r["place_num"],
                "win_odds": r["win_odds"],
                "is_fav": r["is_fav"],
                "trainer": r["trainer"],
                "jockey": r["jockey"],
                "race_class": r["race_class"],
                "distance_m": r["distance_m"],
                "ever_b": 1 if (prev_had_b == 1 or r["wearing_b"] == 1) else 0,
            }

    # 5) Write SQLite cleanly with indexes
    conn = sqlite3.connect(str(tmp_db))
    cur = conn.cursor()
    cur.execute("PRAGMA journal_mode = OFF;")
    cur.execute("PRAGMA synchronous = OFF;")

    cur.execute(
        """
        CREATE TABLE runners (
            date TEXT NOT NULL,
            venue TEXT NOT NULL,
            race_no INTEGER NOT NULL,
            race_class TEXT,
            distance_m INTEGER,
            going TEXT,
            course TEXT,
            course_code TEXT,
            place_raw TEXT,
            place_num INTEGER,
            started INTEGER NOT NULL,
            field_size INTEGER,
            horse_no TEXT,
            horse_code TEXT,
            clean_name TEXT,
            jockey TEXT,
            trainer TEXT,
            actual_wt_lbs INTEGER,
            declared_wt_lbs INTEGER,
            draw INTEGER,
            lbw TEXT,
            running_pos TEXT,
            finish_time TEXT,
            win_odds REAL,
            is_fav INTEGER,
            win_div REAL,
            place_div REAL,
            gear TEXT,
            wearing_b INTEGER,
            explicit_b1 INTEGER,
            is_first_b INTEGER,
            prior_starts INTEGER,
            prev_date TEXT,
            prev_venue TEXT,
            prev_place_num INTEGER,
            prev_win_odds REAL,
            prev_is_fav INTEGER,
            prev_trainer TEXT,
            prev_jockey TEXT,
            prev_class TEXT,
            prev_dist INTEGER,
            prev_had_b INTEGER,
            commentary TEXT
        )
        """
    )

    cur.execute(
        """
        CREATE TABLE dividends (
            date TEXT NOT NULL,
            venue TEXT NOT NULL,
            race_no INTEGER NOT NULL,
            pool TEXT NOT NULL,
            combination TEXT NOT NULL,
            dividend_hkd REAL NOT NULL
        )
        """
    )

    cur.executemany(
        "INSERT INTO runners VALUES (" + ",".join("?" for _ in range(43)) + ")",
        runner_tuples,
    )
    cur.executemany("INSERT INTO dividends VALUES (?,?,?,?,?,?)", div_rows)

    cur.execute("CREATE INDEX idx_runners_race ON runners(date, venue, race_no)")
    cur.execute("CREATE INDEX idx_runners_horse ON runners(horse_code, date)")
    cur.execute("CREATE INDEX idx_runners_trainer ON runners(trainer, date)")
    cur.execute("CREATE INDEX idx_runners_jockey ON runners(jockey, date)")
    cur.execute("CREATE INDEX idx_runners_draw ON runners(venue, course_code, distance_m, draw)")
    cur.execute("CREATE INDEX idx_div_race ON dividends(date, venue, race_no, pool)")

    conn.commit()

    stats = cur.execute(
        """
        SELECT
            COUNT(*),
            SUM(started),
            COUNT(DISTINCT date),
            COUNT(DISTINCT date || '|' || venue || '|' || race_no),
            COUNT(DISTINCT horse_code),
            MIN(date),
            MAX(date)
        FROM runners
        """
    ).fetchone()
    conn.close()

    os.replace(tmp_db, out_db)
    elapsed = time.time() - t0
    print(f"Built {out_db} in {elapsed:.1f}s")
    print(f"Result files: {len(res_files)} (skipped: {skipped_files}, bad rows: {bad_rows})")
    print(
        f"Rows: {stats[0]:,} (started: {stats[1]:,}) | Days: {stats[2]:,} | "
        f"Races: {stats[3]:,} | Horses: {stats[4]:,} | Span: {stats[5]} .. {stats[6]}"
    )
    print(f"Dividends rows: {len(div_rows):,}")
    return out_db


if __name__ == "__main__":
    target = Path(sys.argv[1]) if len(sys.argv) > 1 else DEFAULT_DB_REPO
    build_database(target)
