#!/usr/bin/env python3
"""Export compact per-meeting JSON files from wp_trends.sqlite for the static GitHub Pages UI.

Outputs:
  <out_dir>/index.json                 (meetings list sorted newest first)
  <out_dir>/<YYYY-MM-DD>_<VENUE>.json  (runner list + WIN/PLA timestamp matrix + pool totals)

Only reads public HKJC GraphQL odds snapshots (zero personal bets, zero third-party sites).
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import sqlite3
from collections import defaultdict
from pathlib import Path

HK_TZ = dt.timezone(dt.timedelta(hours=8))


def short_ts(raw: str | None) -> str:
    s = str(raw or "").strip()
    if len(s) >= 16:
        return s[:16]
    return s


def export_all(db_path: Path, out_dir: Path) -> dict:
    if not db_path.exists():
        raise FileNotFoundError(f"wp_trends SQLite not found: {db_path}")

    out_dir.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(f"file:{db_path.as_posix()}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        meetings = [
            dict(r)
            for r in conn.execute(
                """
                SELECT race_date, venue, race_count, status, total_investment, first_seen_at, last_seen_at
                FROM meetings
                ORDER BY race_date DESC, venue ASC
                """
            ).fetchall()
        ]

        index_items: list[dict] = []
        total_snaps_all = 0

        for m in meetings:
            rdate = m["race_date"]
            venue = m["venue"]
            fname = f"{rdate}_{venue}.json"

            runners_raw = conn.execute(
                """
                SELECT race_no, horse_no, name_ch, draw, jockey_ch, trainer_ch,
                       final_position, final_win_odds, status, handicap_weight,
                       gear_info, last6run
                FROM runners
                WHERE race_date = ? AND venue = ?
                ORDER BY race_no ASC, horse_no ASC
                """,
                (rdate, venue),
            ).fetchall()

            snaps_raw = conn.execute(
                """
                SELECT race_no, pool_type, horse_no, odds, hot_fav, odds_drop,
                       COALESCE(last_update_time, snapshot_at) AS ts, snapshot_at
                FROM odds_snapshots
                WHERE race_date = ? AND venue = ?
                ORDER BY race_no ASC, pool_type ASC, ts ASC, snapshot_at ASC, horse_no ASC
                """,
                (rdate, venue),
            ).fetchall()

            pools_raw = conn.execute(
                """
                SELECT race_no, pool_type, total_investment,
                       COALESCE(last_update_time, snapshot_at) AS ts, snapshot_at
                FROM pool_totals
                WHERE race_date = ? AND venue = ?
                ORDER BY race_no ASC, pool_type ASC, ts ASC, snapshot_at ASC
                """,
                (rdate, venue),
            ).fetchall()

            races: dict[str, dict] = {}
            for r in runners_raw:
                rn = str(r["race_no"])
                races.setdefault(rn, {"runners": [], "pools": {}})
                races[rn]["runners"].append(
                    [
                        int(r["horse_no"]),
                        r["name_ch"] or "",
                        r["draw"],
                        r["jockey_ch"] or "",
                        r["trainer_ch"] or "",
                        r["final_position"],
                        r["final_win_odds"],
                        r["status"] or "",
                        r["handicap_weight"],
                        r["gear_info"] or "",
                        r["last6run"] or "",
                    ]
                )

            snap_map: dict[tuple[str, str], dict[str, dict[str, list]]] = defaultdict(
                lambda: defaultdict(dict)
            )
            for s in snaps_raw:
                k = (str(s["race_no"]), str(s["pool_type"]).upper())
                t = short_ts(s["ts"])
                if not t:
                    continue
                drop_val = round(float(s["odds_drop"]), 1) if s["odds_drop"] is not None else 0.0
                snap_map[k][t][str(s["horse_no"])] = [
                    s["odds"],
                    1 if s["hot_fav"] else 0,
                    drop_val,
                ]

            pool_map: dict[tuple[str, str], dict[str, int | None]] = defaultdict(dict)
            for p in pools_raw:
                k = (str(p["race_no"]), str(p["pool_type"]).upper())
                t = short_ts(p["ts"])
                if not t:
                    continue
                pool_map[k][t] = (
                    round(float(p["total_investment"]))
                    if p["total_investment"] is not None
                    else None
                )

            def ts_to_min(s: str) -> int | None:
                try:
                    return int(dt.datetime.fromisoformat(s).timestamp() // 60)
                except Exception:
                    return None

            meeting_snaps = 0
            for rn in sorted(races, key=lambda x: int(x)):
                horse_ids = [str(h[0]) for h in races[rn]["runners"]]
                for pt in ("WIN", "PLA"):
                    k = (rn, pt)
                    raw_ts = sorted(set(snap_map[k].keys()) | set(pool_map[k].keys()))
                    buckets: list[dict] = []
                    for t in raw_ts:
                        odds_row = {hn: snap_map[k][t].get(hn) for hn in horse_ids}
                        has_odds = any(v is not None for v in odds_row.values())
                        inv_val = pool_map[k].get(t)
                        has_inv = inv_val is not None
                        cur_min = ts_to_min(t)
                        if buckets and cur_min is not None and buckets[-1]["min"] is not None and (cur_min - buckets[-1]["min"]) <= 2:
                            prev = buckets[-1]
                            if (prev["has_odds"] and not prev["has_inv"] and has_inv and not has_odds):
                                prev["inv"] = inv_val
                                prev["has_inv"] = True
                                continue
                            if (prev["has_inv"] and not prev["has_odds"] and has_odds and not has_inv):
                                prev["ts"] = t
                                prev["min"] = cur_min
                                prev["odds"] = odds_row
                                prev["has_odds"] = True
                                continue
                        buckets.append({
                            "ts": t, "min": cur_min, "inv": inv_val,
                            "odds": odds_row, "has_inv": has_inv, "has_odds": has_odds,
                        })

                    ts_list = [b["ts"] for b in buckets]
                    inv_list = [b["inv"] for b in buckets]
                    odds_matrix: dict[str, list] = {hn: [] for hn in horse_ids}
                    for b in buckets:
                        for hn in horse_ids:
                            cell = b["odds"].get(hn)
                            if cell is not None:
                                meeting_snaps += 1
                            odds_matrix[hn].append(cell)
                    races[rn]["pools"][pt] = {
                        "ts": ts_list,
                        "inv": inv_list,
                        "odds": odds_matrix,
                    }

            out_file = out_dir / fname
            if out_file.exists():
                try:
                    old = json.loads(out_file.read_text(encoding="utf-8"))
                    old_snaps = int(old.get("snapshots") or 0)
                    if old_snaps > meeting_snaps:
                        print(f"Guard: keeping richer {fname} ({old_snaps} > {meeting_snaps} cells)")
                        total_snaps_all += old_snaps
                        index_items.append(
                            {
                                "date": old.get("date") or rdate,
                                "venue": old.get("venue") or venue,
                                "race_count": int(old.get("race_count") or len(old.get("races") or {})),
                                "status": old.get("status") or "",
                                "total_inv": old.get("total_inv"),
                                "last_seen": old.get("last_seen") or "",
                                "snapshots": old_snaps,
                                "file": fname,
                            }
                        )
                        continue
                except Exception:
                    pass

            total_snaps_all += meeting_snaps
            meeting_payload = {
                "date": rdate,
                "venue": venue,
                "race_count": int(m["race_count"] or len(races)),
                "status": m["status"] or "",
                "total_inv": round(float(m["total_investment"]))
                if m["total_investment"] is not None
                else None,
                "first_seen": short_ts(m["first_seen_at"]),
                "last_seen": short_ts(m["last_seen_at"]),
                "snapshots": meeting_snaps,
                "races": races,
            }
            out_file.write_text(
                json.dumps(meeting_payload, ensure_ascii=False, separators=(",", ":")),
                encoding="utf-8",
            )

            index_items.append(
                {
                    "date": rdate,
                    "venue": venue,
                    "race_count": meeting_payload["race_count"],
                    "status": meeting_payload["status"],
                    "total_inv": meeting_payload["total_inv"],
                    "last_seen": meeting_payload["last_seen"],
                    "snapshots": meeting_snaps,
                    "file": fname,
                }
            )

        # Preserve any pre-existing meeting JSON files on disk that are absent from this SQLite
        seen_files = {item["file"] for item in index_items}
        for existing in sorted(out_dir.glob("*.json")):
            if existing.name == "index.json" or existing.name in seen_files:
                continue
            try:
                old = json.loads(existing.read_text(encoding="utf-8"))
                if not old.get("date") or not old.get("venue"):
                    continue
                snaps = int(old.get("snapshots") or 0)
                total_snaps_all += snaps
                index_items.append(
                    {
                        "date": old["date"],
                        "venue": old["venue"],
                        "race_count": int(old.get("race_count") or len(old.get("races") or {})),
                        "status": old.get("status") or "",
                        "total_inv": old.get("total_inv"),
                        "last_seen": old.get("last_seen") or "",
                        "snapshots": snaps,
                        "file": existing.name,
                    }
                )
                seen_files.add(existing.name)
            except Exception:
                continue

        index_items.sort(key=lambda x: (x["date"], x["venue"]), reverse=True)

        index_payload = {
            "updated_at": dt.datetime.now(HK_TZ).isoformat(timespec="seconds"),
            "source": "HKJC public GraphQL WIN/PLA",
            "meeting_count": len(index_items),
            "total_snapshots": total_snaps_all,
            "meetings": index_items,
        }
        (out_dir / "index.json").write_text(
            json.dumps(index_payload, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        return index_payload
    finally:
        conn.close()


def main() -> None:
    ap = argparse.ArgumentParser(description="Export compact W/P trends JSON for static web UI")
    ap.add_argument("--db", required=True, type=Path, help="Path to wp_trends.sqlite")
    ap.add_argument("--out-dir", required=True, type=Path, help="Output directory (e.g. db/wp_trends)")
    args = ap.parse_args()

    idx = export_all(args.db, args.out_dir)
    print(
        f"Exported {idx['meeting_count']} meeting(s), {idx['total_snapshots']} matrix cells -> {args.out_dir}"
    )


if __name__ == "__main__":
    main()
