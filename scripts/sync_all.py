"""Sync HKJC SQLite database, web chunks, and release artifacts from tianxi-racing CSVs.

Designed for GitHub Actions (and usable locally).
Outputs key=value lines to $GITHUB_OUTPUT when present.
"""

from __future__ import annotations

import argparse
import csv
import gzip
import json
import os
import re
import shutil
import sqlite3
import sys
from pathlib import Path

REPO_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_DIR))
sys.path.insert(0, str(REPO_DIR / "scripts"))

from build_db import build_database  # noqa: E402
from update_db import build_web_db  # noqa: E402

META_PATH = REPO_DIR / "db" / "meta.json"
README_PATH = REPO_DIR / "README.md"

CSV_COLS = [
    "date", "venue", "race_no", "course_code", "distance_m", "race_class", "going",
    "place_raw", "field_size", "horse_no", "horse_code", "clean_name",
    "jockey", "trainer", "actual_wt_lbs", "declared_wt_lbs", "draw", "lbw",
    "running_pos", "finish_time", "win_odds", "is_fav", "win_div",
    "gear", "is_first_b", "prev_date", "prev_venue", "prev_place_num",
    "prev_win_odds", "prev_is_fav", "prev_jockey", "prev_trainer", "commentary",
]
CSV_HEADERS_ZH = [
    "日期", "馬場", "場次", "跑道欄", "途程(m)", "班次", "場地狀況",
    "名次", "出賽匹數", "馬號", "馬匹編號", "馬名",
    "騎師", "練馬師", "實際負磅", "體重", "檔位", "頭馬距離",
    "走位", "完成時間", "獨贏賠率", "是否大熱", "獨贏派彩($10)",
    "配備", "首次戴眼罩(B1)", "前仗日期", "前仗馬場", "前仗名次",
    "前仗賠率", "前仗大熱", "前仗騎師", "前仗練馬師", "沿途評述",
]


def write_gh_output(data: dict[str, str]) -> None:
    gh_out = os.environ.get("GITHUB_OUTPUT")
    if gh_out:
        with open(gh_out, "a", encoding="utf-8") as f:
            for k, v in data.items():
                f.write(f"{k}={v}\n")


def read_db_stats(sqlite_path: Path) -> dict:
    conn = sqlite3.connect(f"file:{sqlite_path.as_posix()}?mode=ro", uri=True)
    try:
        row = conn.execute(
            """
            SELECT MIN(date), MAX(date), COUNT(*),
                   SUM(CASE WHEN started=1 THEN 1 ELSE 0 END),
                   COUNT(DISTINCT date),
                   COUNT(DISTINCT date || '|' || venue || '|' || race_no)
            FROM runners
            """
        ).fetchone()
        div_cnt = conn.execute("SELECT COUNT(*) FROM dividends").fetchone()[0]
    finally:
        conn.close()
    return {
        "min_date": row[0],
        "max_date": row[1],
        "total_rows": row[2],
        "started_rows": row[3],
        "days": row[4],
        "races": row[5],
        "dividends": div_cnt,
    }


def export_recent_csv(sqlite_path: Path, out_csv: Path, date_from: str = "2023-09-01") -> int:
    conn = sqlite3.connect(f"file:{sqlite_path.as_posix()}?mode=ro", uri=True)
    count = 0
    try:
        with open(out_csv, "w", encoding="utf-8-sig", newline="") as f:
            w = csv.writer(f)
            w.writerow(CSV_HEADERS_ZH)
            for row in conn.execute(
                f"SELECT {', '.join(CSV_COLS)} FROM runners WHERE date >= ? ORDER BY date DESC, venue, race_no, COALESCE(place_num, 99)",
                (date_from,),
            ):
                w.writerow(row)
                count += 1
    finally:
        conn.close()
    return count


def update_readme_stats(stats: dict) -> None:
    if not README_PATH.exists():
        return
    txt = README_PATH.read_text(encoding="utf-8")
    new_line = (
        f"- 範圍：`{stats['min_date']}` 至 `{stats['max_date']}`"
        f"（{stats['days']:,} 個賽馬日 / {stats['races']:,} 場 / "
        f"{stats['total_rows']:,} 筆紀錄 / {stats['dividends']:,} 行派彩）"
    )
    updated = re.sub(r"^- 範圍：.*$", new_line, txt, count=1, flags=re.MULTILINE)
    if updated != txt:
        README_PATH.write_text(updated, encoding="utf-8")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--tianxi-dir", required=True, type=Path)
    ap.add_argument("--artifacts-dir", required=True, type=Path)
    ap.add_argument("--source-commit", default="")
    ap.add_argument("--force", action="store_true")
    args = ap.parse_args()

    sqlite_path = build_database(args.tianxi_dir)
    new_stats = read_db_stats(sqlite_path)
    if args.source_commit:
        new_stats["source_commit"] = args.source_commit

    old_stats = json.loads(META_PATH.read_text(encoding="utf-8")) if META_PATH.exists() else {}
    compare_keys = ("max_date", "total_rows", "started_rows", "dividends")
    changed = args.force or any(new_stats.get(k) != old_stats.get(k) for k in compare_keys)

    print("Old stats:", {k: old_stats.get(k) for k in compare_keys})
    print("New stats:", {k: new_stats.get(k) for k in compare_keys})
    print("Changed:", changed)

    if not changed:
        write_gh_output({"changed": "false", "max_date": str(new_stats["max_date"])})
        print("No new race data; skipping rebuild/push.")
        return

    args.artifacts_dir.mkdir(parents=True, exist_ok=True)
    rel_sqlite = args.artifacts_dir / "hkjc.sqlite"
    rel_gz = args.artifacts_dir / "hkjc.sqlite.gz"
    rel_csv = args.artifacts_dir / "hkjc_recent_3seasons_2023_2026.csv"

    shutil.copy2(sqlite_path, rel_sqlite)
    web_info = build_web_db(sqlite_path, out_gz=rel_gz)
    new_stats.update(web_info)
    csv_rows = export_recent_csv(sqlite_path, rel_csv, date_from="2023-09-01")
    META_PATH.write_text(json.dumps(new_stats, ensure_ascii=False, indent=2), encoding="utf-8")
    update_readme_stats(new_stats)

    print(f"Exported {csv_rows:,} recent rows to {rel_csv.name} ({rel_csv.stat().st_size/1024/1024:.2f} MB)")
    write_gh_output(
        {
            "changed": "true",
            "max_date": str(new_stats["max_date"]),
            "total_rows": str(new_stats["total_rows"]),
            "races": str(new_stats["races"]),
            "dividends": str(new_stats["dividends"]),
        }
    )


if __name__ == "__main__":
    main()
