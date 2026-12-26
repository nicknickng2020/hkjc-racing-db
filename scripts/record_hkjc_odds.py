#!/usr/bin/env python3
"""HKJC public live WIN/PLACE odds snapshot collector (zero third-party scrapers).

Queries HKJC's public whitelisted GraphQL endpoint (https://info.cld.hkjc.com/graphql/base/)
for local Hong Kong meetings (ST/HV) and stores deduplicated time-series WIN/PLACE odds
snapshots, runner metadata, and pool poll heartbeats in a standalone SQLite database.

Design choices:
- Pure Python 3.12 stdlib (zero external pip dependencies — fast GitHub Actions startup).
- Immune to HKJC's fallback quirk: extracts real (race_date, venue) from runner IDs
  (`YYYYMMDD` + `ST|HV` + 2-digit race no + horse code) and verifies every runner is a
  local Hong Kong horse (`HK_YYYY_XNNN`), excluding simulcast cards (S1-S5).
- Deduplicates flat states: records a snapshot only when a runner's (odds, hot_fav,
  odds_drop, sell_status) is new or changed vs its previous row in that pool, while
  updating `pool_polls` to track the latest confirmed HKJC `lastUpdateTime`.
- Fail-closed on HTTP/GraphQL errors (e.g., WHITELIST_ERROR) so broken jobs alert
  instead of silently reporting green; exits 0 with changed=false on non-race days.

Usage:
  python research/record_hkjc_odds.py --db research/data/wp_trends.sqlite
  python research/record_hkjc_odds.py --db research/data/wp_trends.sqlite --rounds 3 --interval 60
  python research/record_hkjc_odds.py --db research/data/wp_trends.sqlite --export-csv research/data/wp_trends_latest.csv
  python research/record_hkjc_odds.py --self-test
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import gzip
import json
import os
import re
import sqlite3
import sys
import tempfile
import time
import urllib.error
import urllib.request
from collections import defaultdict
from pathlib import Path
from typing import Any

ENDPOINT = "https://info.cld.hkjc.com/graphql/base/"
HK_TZ = dt.timezone(dt.timedelta(hours=8))

LOCAL_HORSE_ID_RE = re.compile(r"^HK_\d{4}_[A-Z]\d{3}$")
RUNNER_ID_RE = re.compile(r"^(\d{4})(\d{2})(\d{2})(ST|HV)(\d{2})")

# Exact whitelisted operations served by bet.hkjc.com — do NOT reformat.
CARD_QUERY = "query racing($date: String, $venueCode: String) {\n  raceMeetings(date: $date, venueCode: $venueCode) {\n    status\n    currentNumberOfRace\n    totalInvestment\n    races {\n      no\n      status\n      runners {\n        id\n        no\n        standbyNo\n        status\n        name_ch\n        name_en\n        horse {\n          id\n          code\n        }\n        color\n        barrierDrawNumber\n        handicapWeight\n        currentWeight\n        currentRating\n        internationalRating\n        gearInfo\n        racingColorFileName\n        allowance\n        trainerPreference\n        last6run\n        saddleClothNo\n        trumpCard\n        priority\n        finalPosition\n        deadHeat\n        winOdds\n        jockey {\n          code\n          name_en\n          name_ch\n        }\n        trainer {\n          code\n          name_en\n          name_ch\n        }\n      }\n    }\n  }\n}"
ODDS_QUERY = "query racing($date: String, $venueCode: String, $oddsTypes: [OddsType], $raceNo: Int) {\n  raceMeetings(date: $date, venueCode: $venueCode) {\n    pmPools(oddsTypes: $oddsTypes, raceNo: $raceNo) {\n      id\n      status\n      sellStatus\n      oddsType\n      lastUpdateTime\n      guarantee\n      minTicketCost\n      name_en\n      name_ch\n      leg {\n        number\n        races\n      }\n      cWinSelections {\n        composite\n        name_ch\n        name_en\n        starters\n      }\n      oddsNodes {\n        combString\n        oddsValue\n        hotFavourite\n        oddsDropValue\n        bankerOdds {\n          combString\n          oddsValue\n        }\n      }\n    }\n  }\n}"
POOL_QUERY = "query racing($date: String, $venueCode: String, $oddsTypes: [OddsType], $raceNo: Int) {\n  raceMeetings(date: $date, venueCode: $venueCode) {\n    totalInvestment\n    poolInvs: pmPools(oddsTypes: $oddsTypes, raceNo: $raceNo) {\n      id\n      leg {\n        number\n        races\n      }\n      status\n      sellStatus\n      oddsType\n      investment\n      mergedPoolId\n      lastUpdateTime\n    }\n  }\n}"

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS meetings (
  race_date        TEXT NOT NULL,
  venue            TEXT NOT NULL,
  race_count       INTEGER NOT NULL,
  status           TEXT,
  total_investment REAL,
  first_seen_at    TEXT NOT NULL,
  last_seen_at     TEXT NOT NULL,
  PRIMARY KEY (race_date, venue)
);

CREATE TABLE IF NOT EXISTS runners (
  race_date        TEXT NOT NULL,
  venue            TEXT NOT NULL,
  race_no          INTEGER NOT NULL,
  horse_no         INTEGER NOT NULL,
  horse_id         TEXT,
  horse_code       TEXT,
  name_ch          TEXT,
  name_en          TEXT,
  draw             INTEGER,
  handicap_weight  INTEGER,
  allowance        INTEGER,
  body_weight      INTEGER,
  current_rating   INTEGER,
  gear_info        TEXT,
  jockey_ch        TEXT,
  trainer_ch       TEXT,
  status           TEXT,
  last6run         TEXT,
  final_position   INTEGER,
  final_win_odds   REAL,
  updated_at       TEXT NOT NULL,
  PRIMARY KEY (race_date, venue, race_no, horse_no)
);

CREATE TABLE IF NOT EXISTS odds_snapshots (
  id               INTEGER PRIMARY KEY AUTOINCREMENT,
  race_date        TEXT NOT NULL,
  venue            TEXT NOT NULL,
  race_no          INTEGER NOT NULL,
  pool_type        TEXT NOT NULL,
  horse_no         INTEGER NOT NULL,
  odds             REAL,
  hot_fav          INTEGER NOT NULL DEFAULT 0,
  odds_drop        REAL,
  pool_status      TEXT,
  sell_status      TEXT,
  last_update_time TEXT,
  snapshot_at      TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_odds_runner
  ON odds_snapshots (race_date, venue, race_no, pool_type, horse_no, id);
CREATE INDEX IF NOT EXISTS idx_odds_meeting
  ON odds_snapshots (race_date, venue, race_no, pool_type);
CREATE INDEX IF NOT EXISTS idx_odds_snapshot_at
  ON odds_snapshots (snapshot_at);

CREATE TABLE IF NOT EXISTS pool_polls (
  race_date        TEXT NOT NULL,
  venue            TEXT NOT NULL,
  race_no          INTEGER NOT NULL,
  pool_type        TEXT NOT NULL,
  pool_status      TEXT,
  sell_status      TEXT,
  last_update_time TEXT,
  node_count       INTEGER NOT NULL DEFAULT 0,
  first_seen_at    TEXT NOT NULL,
  last_seen_at     TEXT NOT NULL,
  PRIMARY KEY (race_date, venue, race_no, pool_type)
);

CREATE TABLE IF NOT EXISTS pool_totals (
  id               INTEGER PRIMARY KEY AUTOINCREMENT,
  race_date        TEXT NOT NULL,
  venue            TEXT NOT NULL,
  race_no          INTEGER NOT NULL,
  pool_type        TEXT NOT NULL,
  total_investment REAL,
  sell_status      TEXT,
  last_update_time TEXT,
  snapshot_at      TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_pool_totals_lookup
  ON pool_totals (race_date, venue, race_no, pool_type, id);
"""


class HkjcGraphQLError(RuntimeError):
    """Raised when HKJC's GraphQL endpoint returns errors or non-200 HTTP."""


def now_hkt_iso() -> str:
    return dt.datetime.now(HK_TZ).isoformat(timespec="seconds")


def _to_int(val: Any) -> int | None:
    if val is None:
        return None
    s = str(val).strip()
    if not s:
        return None
    try:
        return int(float(s))
    except ValueError:
        return None


def _to_float(val: Any) -> float | None:
    if val is None:
        return None
    s = str(val).strip()
    if not s or s.upper() in {"SCR", "N/A", "-"}:
        return None
    try:
        num = float(s)
        return num if num == num else None  # reject NaN
    except ValueError:
        return None


def gql_post(
    query: str,
    variables: dict[str, Any],
    *,
    timeout: float = 20.0,
    retries: int = 2,
) -> dict[str, Any]:
    """Send a plain JSON POST to HKJC's public GraphQL gateway with retry/backoff."""
    body = json.dumps(
        {"operationName": "racing", "variables": variables, "query": query}
    ).encode("utf-8")
    last_err: Exception | None = None
    for attempt in range(retries + 1):
        req = urllib.request.Request(
            ENDPOINT,
            data=body,
            headers={
                "Content-Type": "application/json",
                "Accept": "application/json",
                "Accept-Encoding": "identity",
            },
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read()
                if raw[:2] == b"\x1f\x8b":
                    raw = gzip.decompress(raw)
                payload = json.loads(raw.decode("utf-8"))
        except (urllib.error.HTTPError, urllib.error.URLError, TimeoutError, OSError, json.JSONDecodeError) as exc:
            last_err = exc
            if attempt < retries:
                time.sleep(1.5 * (attempt + 1))
                continue
            raise HkjcGraphQLError(f"HKJC request failed after {retries + 1} tries: {exc}") from exc

        if payload.get("errors"):
            # Do not blindly retry WHITELIST_ERROR
            err_msg = json.dumps(payload["errors"], ensure_ascii=False)[:400]
            raise HkjcGraphQLError(f"HKJC GraphQL error: {err_msg}")
        return payload

    raise HkjcGraphQLError(f"HKJC request failed: {last_err}")


def extract_local_meeting(meeting: dict[str, Any]) -> tuple[str, str, list[dict[str, Any]]] | None:
    """Validate that a raceMeetings node is a local HK (ST/HV) card and return (date, venue, races).

    Ignores requested variables and derives real (race_date, venue) directly from runner IDs
    to stay immune to HKJC's fallback behavior.
    """
    races = meeting.get("races") or []
    if not races:
        return None
    seen_keys: set[tuple[str, str]] = set()
    for race in races:
        runners = race.get("runners") or []
        if not runners:
            return None
        rno = _to_int(race.get("no"))
        if not rno:
            return None
        for runner in runners:
            horse_id = str((runner.get("horse") or {}).get("id") or "")
            if not LOCAL_HORSE_ID_RE.match(horse_id):
                return None
            rid = str(runner.get("id") or "")
            m = RUNNER_ID_RE.match(rid)
            if not m:
                return None
            y, mo, d, venue, rid_rno = m.groups()
            if int(rid_rno) != rno:
                return None
            seen_keys.add((f"{y}-{mo}-{d}", venue))
    if len(seen_keys) != 1:
        return None
    race_date, venue = next(iter(seen_keys))
    return race_date, venue, races


def discover_local_meetings(
    dates: list[str],
    venues: list[str],
) -> list[dict[str, Any]]:
    """Query HKJC's racecard endpoint and return deduplicated verified local ST/HV meetings."""
    found: dict[tuple[str, str], dict[str, Any]] = {}
    for q_date in dates:
        for q_venue in venues:
            payload = gql_post(CARD_QUERY, {"date": q_date, "venueCode": q_venue})
            for rm in (payload.get("data") or {}).get("raceMeetings") or []:
                parsed = extract_local_meeting(rm)
                if not parsed:
                    continue
                race_date, venue, races = parsed
                key = (race_date, venue)
                if key not in found:
                    found[key] = {
                        "race_date": race_date,
                        "venue": venue,
                        "status": rm.get("status"),
                        "total_investment": _to_float(rm.get("totalInvestment")),
                        "races": races,
                    }
    return [found[k] for k in sorted(found)]


def init_db(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path))
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.executescript(SCHEMA_SQL)
    conn.commit()
    return conn


def upsert_meeting_and_runners(
    conn: sqlite3.Connection,
    meeting: dict[str, Any],
    ts: str,
) -> tuple[bool, int]:
    """Upsert meeting and runner rows; returns (meeting_changed, runner_count)."""
    race_date = meeting["race_date"]
    venue = meeting["venue"]
    races = meeting["races"]
    status = meeting.get("status")
    total_inv = meeting.get("total_investment")

    prev_m = conn.execute(
        "SELECT race_count, status, total_investment FROM meetings WHERE race_date=? AND venue=?",
        (race_date, venue),
    ).fetchone()
    meeting_changed = (
        prev_m is None
        or prev_m["race_count"] != len(races)
        or prev_m["status"] != status
        or prev_m["total_investment"] != total_inv
    )
    conn.execute(
        """
        INSERT INTO meetings (race_date, venue, race_count, status, total_investment, first_seen_at, last_seen_at)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(race_date, venue) DO UPDATE SET
          race_count=excluded.race_count,
          status=excluded.status,
          total_investment=excluded.total_investment,
          last_seen_at=excluded.last_seen_at
        """,
        (race_date, venue, len(races), status, total_inv, ts, ts),
    )

    runner_count = 0
    for race in races:
        rno = _to_int(race.get("no"))
        if not rno:
            continue
        for r in race.get("runners") or []:
            hno = _to_int(r.get("no"))
            if not hno:
                continue
            horse = r.get("horse") or {}
            jockey = r.get("jockey") or {}
            trainer = r.get("trainer") or {}
            vals = (
                horse.get("id"),
                horse.get("code"),
                r.get("name_ch"),
                r.get("name_en"),
                _to_int(r.get("barrierDrawNumber")),
                _to_int(r.get("handicapWeight")),
                _to_int(r.get("allowance")),
                _to_int(r.get("currentWeight")),
                _to_int(r.get("currentRating")),
                r.get("gearInfo") or None,
                jockey.get("name_ch"),
                trainer.get("name_ch"),
                r.get("status"),
                r.get("last6run") or None,
                _to_int(r.get("finalPosition")),
                _to_float(r.get("winOdds")),
            )
            prev_r = conn.execute(
                """
                SELECT horse_id, horse_code, name_ch, name_en, draw, handicap_weight, allowance,
                       body_weight, current_rating, gear_info, jockey_ch, trainer_ch, status,
                       last6run, final_position, final_win_odds
                FROM runners
                WHERE race_date=? AND venue=? AND race_no=? AND horse_no=?
                """,
                (race_date, venue, rno, hno),
            ).fetchone()
            if prev_r is None or tuple(prev_r) != vals:
                meeting_changed = True
                conn.execute(
                    """
                    INSERT INTO runners (
                      race_date, venue, race_no, horse_no,
                      horse_id, horse_code, name_ch, name_en, draw, handicap_weight, allowance,
                      body_weight, current_rating, gear_info, jockey_ch, trainer_ch, status,
                      last6run, final_position, final_win_odds, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(race_date, venue, race_no, horse_no) DO UPDATE SET
                      horse_id=excluded.horse_id,
                      horse_code=excluded.horse_code,
                      name_ch=excluded.name_ch,
                      name_en=excluded.name_en,
                      draw=excluded.draw,
                      handicap_weight=excluded.handicap_weight,
                      allowance=excluded.allowance,
                      body_weight=excluded.body_weight,
                      current_rating=excluded.current_rating,
                      gear_info=excluded.gear_info,
                      jockey_ch=excluded.jockey_ch,
                      trainer_ch=excluded.trainer_ch,
                      status=excluded.status,
                      last6run=excluded.last6run,
                      final_position=excluded.final_position,
                      final_win_odds=excluded.final_win_odds,
                      updated_at=excluded.updated_at
                    """,
                    (race_date, venue, rno, hno, *vals, ts),
                )
            runner_count += 1
    return meeting_changed, runner_count


def store_pool_odds(
    conn: sqlite3.Connection,
    race_date: str,
    venue: str,
    race_no: int,
    pools: list[dict[str, Any]],
    snapshot_at: str,
) -> tuple[int, int]:
    """Store changed runner odds and update pool_polls. Returns (rows_inserted, polls_changed)."""
    inserted = 0
    polls_changed = 0
    for pool in pools:
        pool_type = str(pool.get("oddsType") or "").upper()
        if not pool_type:
            continue
        pool_status = pool.get("status")
        sell_status = pool.get("sellStatus")
        last_upd = str(pool.get("lastUpdateTime") or "").strip() or None
        nodes = pool.get("oddsNodes") or []

        prev_poll = conn.execute(
            """
            SELECT pool_status, sell_status, last_update_time, node_count
            FROM pool_polls
            WHERE race_date=? AND venue=? AND race_no=? AND pool_type=?
            """,
            (race_date, venue, race_no, pool_type),
        ).fetchone()
        if prev_poll is None or tuple(prev_poll) != (pool_status, sell_status, last_upd, len(nodes)):
            polls_changed += 1
        conn.execute(
            """
            INSERT INTO pool_polls (
              race_date, venue, race_no, pool_type, pool_status, sell_status,
              last_update_time, node_count, first_seen_at, last_seen_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(race_date, venue, race_no, pool_type) DO UPDATE SET
              pool_status=excluded.pool_status,
              sell_status=excluded.sell_status,
              last_update_time=excluded.last_update_time,
              node_count=excluded.node_count,
              last_seen_at=excluded.last_seen_at
            """,
            (race_date, venue, race_no, pool_type, pool_status, sell_status, last_upd, len(nodes), snapshot_at, snapshot_at),
        )

        for node in nodes:
            hno = _to_int(node.get("combString"))
            if not hno:
                continue
            odds = _to_float(node.get("oddsValue"))
            hot_fav = 1 if node.get("hotFavourite") else 0
            odds_drop = _to_float(node.get("oddsDropValue"))

            last_row = conn.execute(
                """
                SELECT odds, hot_fav, odds_drop, sell_status
                FROM odds_snapshots
                WHERE race_date=? AND venue=? AND race_no=? AND pool_type=? AND horse_no=?
                ORDER BY id DESC LIMIT 1
                """,
                (race_date, venue, race_no, pool_type, hno),
            ).fetchone()
            cur_sig = (odds, hot_fav, odds_drop, sell_status)
            if last_row is not None and tuple(last_row) == cur_sig:
                continue

            conn.execute(
                """
                INSERT INTO odds_snapshots (
                  race_date, venue, race_no, pool_type, horse_no,
                  odds, hot_fav, odds_drop, pool_status, sell_status, last_update_time, snapshot_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    race_date,
                    venue,
                    race_no,
                    pool_type,
                    hno,
                    odds,
                    hot_fav,
                    odds_drop,
                    pool_status,
                    sell_status,
                    last_upd,
                    snapshot_at,
                ),
            )
            inserted += 1
    return inserted, polls_changed


def store_pool_totals(
    conn: sqlite3.Connection,
    race_date: str,
    venue: str,
    race_no: int,
    pool_invs: list[dict[str, Any]],
    snapshot_at: str,
) -> int:
    """Store changed per-race pool investment totals (HKD). Returns rows inserted."""
    inserted = 0
    for inv in pool_invs:
        pool_type = str(inv.get("oddsType") or "").upper()
        if not pool_type:
            continue
        total_inv = _to_float(inv.get("investment"))
        sell_status = inv.get("sellStatus")
        last_upd = str(inv.get("lastUpdateTime") or "").strip() or None
        if total_inv is None and not sell_status:
            continue

        last_row = conn.execute(
            """
            SELECT total_investment, sell_status
            FROM pool_totals
            WHERE race_date=? AND venue=? AND race_no=? AND pool_type=?
            ORDER BY id DESC LIMIT 1
            """,
            (race_date, venue, race_no, pool_type),
        ).fetchone()
        if last_row is not None and tuple(last_row) == (total_inv, sell_status):
            continue

        conn.execute(
            """
            INSERT INTO pool_totals (
              race_date, venue, race_no, pool_type, total_investment,
              sell_status, last_update_time, snapshot_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (race_date, venue, race_no, pool_type, total_inv, sell_status, last_upd, snapshot_at),
        )
        inserted += 1
    return inserted


def _build_pool_total_lookup(conn: sqlite3.Connection) -> dict[tuple[str, str, int, str], list[tuple[str, float | None]]]:
    lookup: dict[tuple[str, str, int, str], list[tuple[str, float | None]]] = defaultdict(list)
    for row in conn.execute(
        """
        SELECT race_date, venue, race_no, pool_type, snapshot_at, total_investment
        FROM pool_totals
        ORDER BY race_date, venue, race_no, pool_type, snapshot_at, id
        """
    ):
        lookup[(row[0], row[1], row[2], row[3])].append((row[4], row[5]))
    return lookup


def _lookup_pool_total(
    series: list[tuple[str, float | None]] | None,
    snapshot_at: str,
) -> float | None:
    if not series:
        return None
    best: float | None = None
    for ts, val in series:
        if ts <= snapshot_at:
            best = val
        else:
            break
    return best


def export_csv(conn: sqlite3.Connection, csv_path: Path) -> int:
    """Export all snapshots joined with runner names and pool totals as UTF-8 BOM CSV."""
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    pt_lookup = _build_pool_total_lookup(conn)
    rows = conn.execute(
        """
        SELECT
          o.race_date, o.venue, o.race_no, o.pool_type, o.horse_no,
          r.name_ch, r.draw, r.jockey_ch, r.trainer_ch,
          o.odds, o.hot_fav, o.odds_drop, o.pool_status, o.sell_status,
          o.last_update_time, o.snapshot_at, r.final_position, r.final_win_odds
        FROM odds_snapshots o
        LEFT JOIN runners r
          ON o.race_date = r.race_date
         AND o.venue = r.venue
         AND o.race_no = r.race_no
         AND o.horse_no = r.horse_no
        ORDER BY o.race_date, o.venue, o.race_no, o.pool_type, o.horse_no, o.id
        """
    ).fetchall()
    with csv_path.open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.writer(f)
        writer.writerow([
            "race_date", "venue", "race_no", "pool_type", "horse_no",
            "name_ch", "draw", "jockey_ch", "trainer_ch",
            "odds", "hot_fav", "odds_drop", "pool_status", "sell_status",
            "last_update_time", "snapshot_at", "final_position", "final_win_odds",
            "pool_total_hkd",
        ])
        for row in rows:
            pt = _lookup_pool_total(pt_lookup.get((row[0], row[1], row[2], row[3])), row[15])
            writer.writerow((*tuple(row), int(pt) if pt is not None else ""))
    return len(rows)


def build_summary_md(conn: sqlite3.Connection) -> str:
    """Generate a compact Markdown report for the latest meeting's WIN/PLACE movements & pool totals."""
    latest = conn.execute(
        "SELECT race_date, venue, race_count, status, total_investment, last_seen_at FROM meetings ORDER BY race_date DESC, venue DESC LIMIT 1"
    ).fetchone()
    total_snaps = conn.execute("SELECT COUNT(*) FROM odds_snapshots").fetchone()[0]
    total_meetings = conn.execute("SELECT COUNT(*) FROM meetings").fetchone()[0]
    total_pt_rows = conn.execute("SELECT COUNT(*) FROM pool_totals").fetchone()[0]
    lines = [
        "# HKJC 公開獨贏／位置走勢庫（自動記錄）",
        "",
        f"> 更新時間：`{now_hkt_iso()}`｜累計賽馬日：**`{total_meetings}`**｜累計賠率異動快照：**`{total_snaps}`**｜彩池紀錄：**`{total_pt_rows}`**",
        "",
    ]
    if not latest:
        lines.append("目前未有已記錄賽日。")
        return "\n".join(lines) + "\n"

    rdate, venue, rcount, status, total_inv, last_seen = latest
    inv_txt = f"｜全日總投注：`HK\\${total_inv:,.0f}`" if total_inv else ""
    lines.append(f"## 最新賽日：`{rdate} {venue}`（共 {rcount} 場｜狀態：`{status}`{inv_txt}｜最後檢查：`{last_seen}`）")
    lines.append("")

    # Per-race latest WIN / PLA pool totals & latest inflow delta
    pt_rows = conn.execute(
        """
        SELECT race_no, pool_type, total_investment, snapshot_at
        FROM pool_totals
        WHERE race_date=? AND venue=? AND total_investment IS NOT NULL
        ORDER BY race_no, pool_type, id
        """,
        (rdate, venue),
    ).fetchall()
    pt_by_race_pool: dict[tuple[int, str], list[sqlite3.Row]] = defaultdict(list)
    for pr in pt_rows:
        pt_by_race_pool[(pr["race_no"], pr["pool_type"])].append(pr)

    latest_win_pool: dict[int, float] = {}
    if pt_by_race_pool:
        lines.append("### 各場即時彩池總額（HK$）與最新增幅")
        lines.append("")
        lines.append("| 場次 | 獨贏總池 (WIN) | 位置總池 (PLA) | WIN / PLA 比率 |")
        lines.append("| :---: | ---: | ---: | :---: |")
        for rno in sorted({k[0] for k in pt_by_race_pool}):
            ws = pt_by_race_pool.get((rno, "WIN"), [])
            ps = pt_by_race_pool.get((rno, "PLA"), [])
            if ws:
                w_cur = ws[-1]["total_investment"]
                latest_win_pool[rno] = w_cur
                w_delta = f" (+{w_cur - ws[-2]['total_investment']:,.0f})" if len(ws) >= 2 else ""
                w_cell = f"{w_cur:,.0f}{w_delta}"
            else:
                w_cur = None
                w_cell = "—"
            if ps:
                p_cur = ps[-1]["total_investment"]
                p_delta = f" (+{p_cur - ps[-2]['total_investment']:,.0f})" if len(ps) >= 2 else ""
                p_cell = f"{p_cur:,.0f}{p_delta}"
            else:
                p_cur = None
                p_cell = "—"
            ratio_cell = f"{w_cur / p_cur:.2f}x" if (w_cur and p_cur) else "—"
            lines.append(f"| R{rno} | {w_cell} | {p_cell} | {ratio_cell} |")
        lines.append("")

    snaps = conn.execute(
        """
        SELECT o.race_no, o.pool_type, o.horse_no, o.odds, o.hot_fav, o.odds_drop, o.last_update_time, o.snapshot_at,
               r.name_ch, r.draw, r.jockey_ch, r.trainer_ch, r.final_position
        FROM odds_snapshots o
        LEFT JOIN runners r
          ON o.race_date = r.race_date AND o.venue = r.venue
         AND o.race_no = r.race_no AND o.horse_no = r.horse_no
        WHERE o.race_date=? AND o.venue=? AND o.odds IS NOT NULL
        ORDER BY o.race_no, o.horse_no, o.pool_type, o.id
        """,
        (rdate, venue),
    ).fetchall()

    if not snaps:
        lines.append("此賽日尚未開售／未有 `WIN`/`PLA` 賠率快照（開售後會自動記錄）。")
        return "\n".join(lines) + "\n"

    series: dict[tuple[int, int, str], list[sqlite3.Row]] = defaultdict(list)
    meta: dict[tuple[int, int], sqlite3.Row] = {}
    for s in snaps:
        series[(s["race_no"], s["horse_no"], s["pool_type"])].append(s)
        meta[(s["race_no"], s["horse_no"])] = s

    movers: list[tuple[float, str]] = []
    for (rno, hno), m in sorted(meta.items()):
        w = series.get((rno, hno, "WIN"), [])
        p = series.get((rno, hno, "PLA"), [])
        w_pct = ((w[-1]["odds"] - w[0]["odds"]) / w[0]["odds"] * 100.0) if len(w) >= 2 and w[0]["odds"] else 0.0
        p_pct = ((p[-1]["odds"] - p[0]["odds"]) / p[0]["odds"] * 100.0) if len(p) >= 2 and p[0]["odds"] else 0.0
        w_drop_flag = w[-1]["odds_drop"] if w else None
        is_drop = (w_pct <= -15.0) or (p_pct <= -15.0) or (w_drop_flag is not None and w_drop_flag >= 20)
        if not is_drop:
            continue
        w_txt = f"{w[0]['odds']:.1f}→{w[-1]['odds']:.1f} ({w_pct:+.1f}%)" if w else "—"
        p_txt = f"{p[0]['odds']:.1f}→{p[-1]['odds']:.1f} ({p_pct:+.1f}%)" if p else "—"
        win_pool = latest_win_pool.get(rno)
        win_est = f"~{win_pool * 0.825 / w[-1]['odds']:,.0f}" if (win_pool and w and w[-1]["odds"]) else "—"
        pos = f"第{m['final_position']}名" if m["final_position"] else "—"
        hkjc_drop = f"{w_drop_flag:.0f}%" if w_drop_flag is not None else "—"
        fav = " 🔥" if (w and w[-1]["hot_fav"]) else ""
        row_md = f"| R{rno} | #{hno} {m['name_ch'] or ''}{fav} | {m['draw'] or '-'} | {m['jockey_ch'] or '-'} / {m['trainer_ch'] or '-'} | {w_txt} | {p_txt} | {win_est} | {hkjc_drop} | {pos} |"
        movers.append((min(w_pct, p_pct), row_md))

    lines.append("### 顯著落飛焦點（獨贏或位置開飛至今跌幅 ≥ 15% 或 HKJC 提示 ≥ 20%）")
    lines.append("")
    if movers:
        lines.append("| 場次 | 馬匹 | 檔 | 騎/練 | 獨贏走勢 | 位置走勢 | 獨贏存量估算 (HK$) | HKJC跌幅 | 名次 |")
        lines.append("| :--- | :--- | :---: | :--- | :--- | :--- | ---: | :---: | :---: |")
        for _, row_md in sorted(movers, key=lambda x: x[0])[:40]:
            lines.append(row_md)
    else:
        lines.append("暫未出現顯著落飛（跌幅 ≥ 15%）嘅馬匹。")
    lines.append("")
    return "\n".join(lines)


def write_github_output(kv: dict[str, Any]) -> None:
    out_file = os.environ.get("GITHUB_OUTPUT")
    if not out_file:
        return
    with open(out_file, "a", encoding="utf-8") as f:
        for k, v in kv.items():
            f.write(f"{k}={v}\n")


def run_once(
    conn: sqlite3.Connection,
    dates: list[str],
    venues: list[str],
    pools: list[str],
) -> dict[str, Any]:
    meetings = discover_local_meetings(dates, venues)
    ts = now_hkt_iso()
    total_inserted = 0
    total_polls_changed = 0
    total_pt_inserted = 0
    meeting_changed_any = False
    meeting_labels: list[str] = []

    for m in meetings:
        m_changed, _ = upsert_meeting_and_runners(conn, m, ts)
        if m_changed:
            meeting_changed_any = True
        rdate, venue = m["race_date"], m["venue"]
        meeting_labels.append(f"{rdate}_{venue}({len(m['races'])}R)")
        for race in m["races"]:
            rno = _to_int(race.get("no"))
            if not rno:
                continue
            payload = gql_post(
                ODDS_QUERY,
                {"date": rdate, "venueCode": venue, "raceNo": rno, "oddsTypes": pools},
            )
            rms = (payload.get("data") or {}).get("raceMeetings") or []
            if rms:
                pm_pools = rms[0].get("pmPools") or []
                ins, p_chg = store_pool_odds(conn, rdate, venue, rno, pm_pools, ts)
                total_inserted += ins
                total_polls_changed += p_chg

            pool_payload = gql_post(
                POOL_QUERY,
                {"date": rdate, "venueCode": venue, "raceNo": rno, "oddsTypes": pools},
            )
            p_rms = (pool_payload.get("data") or {}).get("raceMeetings") or []
            if p_rms:
                pool_invs = p_rms[0].get("poolInvs") or []
                total_pt_inserted += store_pool_totals(conn, rdate, venue, rno, pool_invs, ts)

    conn.commit()
    total_snaps = conn.execute("SELECT COUNT(*) FROM odds_snapshots").fetchone()[0]
    total_meetings = conn.execute("SELECT COUNT(*) FROM meetings").fetchone()[0]
    total_pt_rows = conn.execute("SELECT COUNT(*) FROM pool_totals").fetchone()[0]
    changed = bool(total_inserted > 0 or total_pt_inserted > 0 or meeting_changed_any or total_polls_changed > 0)
    return {
        "ok": True,
        "snapshotAt": ts,
        "meetingsFound": meeting_labels,
        "oddsInserted": total_inserted,
        "poolTotalsInserted": total_pt_inserted,
        "pollsChanged": total_polls_changed,
        "meetingChanged": meeting_changed_any,
        "changed": changed,
        "totalSnapshots": total_snaps,
        "totalPoolTotals": total_pt_rows,
        "totalMeetings": total_meetings,
    }


def self_test() -> None:
    """Offline unit tests covering validation, fallback rejection, dedup, pool totals, CSV, and summary."""
    # 1. Valid local HK card
    valid_meeting = {
        "status": "DEFINED",
        "totalInvestment": 123456,
        "races": [
            {
                "no": 1,
                "status": "DEFINED",
                "runners": [
                    {
                        "id": "20261223HV01H447",
                        "no": 1,
                        "name_ch": "測試駿馬",
                        "name_en": "TEST HORSE",
                        "horse": {"id": "HK_2022_H447", "code": "H447"},
                        "barrierDrawNumber": "6",
                        "handicapWeight": "130",
                        "allowance": "0",
                        "currentWeight": "1105",
                        "currentRating": "60",
                        "gearInfo": "B1",
                        "jockey": {"name_ch": "潘頓"},
                        "trainer": {"name_ch": "姚本輝"},
                        "status": "Declared",
                        "last6run": "1/2/3",
                        "finalPosition": None,
                        "winOdds": "",
                    }
                ],
            }
        ],
    }
    parsed = extract_local_meeting(valid_meeting)
    assert parsed is not None and parsed[0] == "2026-12-23" and parsed[1] == "HV"

    # 2. Reject overseas simulcast card
    sim_meeting = json.loads(json.dumps(valid_meeting))
    sim_meeting["races"][0]["runners"][0]["horse"]["id"] = "S1_2026_001"
    assert extract_local_meeting(sim_meeting) is None

    # 3. DB dedup + pool_totals + movement summary + CSV export
    with tempfile.TemporaryDirectory() as tmp:
        db_p = Path(tmp) / "t.sqlite"
        csv_p = Path(tmp) / "t.csv"
        conn = init_db(db_p)
        m = {
            "race_date": "2026-12-23",
            "venue": "HV",
            "status": "DEFINED",
            "total_investment": 500000.0,
            "races": valid_meeting["races"],
        }
        changed1, rcnt = upsert_meeting_and_runners(conn, m, "2026-12-22T12:00:00+08:00")
        assert changed1 and rcnt == 1

        pool_t1 = [
            {
                "oddsType": "WIN", "status": "DEFINED", "sellStatus": "SELLING",
                "lastUpdateTime": "2026-12-22T12:00:00+08:00",
                "oddsNodes": [{"combString": "1", "oddsValue": "10.0", "hotFavourite": False, "oddsDropValue": None}],
            },
            {
                "oddsType": "PLA", "status": "DEFINED", "sellStatus": "SELLING",
                "lastUpdateTime": "2026-12-22T12:00:00+08:00",
                "oddsNodes": [{"combString": "1", "oddsValue": "3.0", "hotFavourite": False, "oddsDropValue": None}],
            },
        ]
        ins1, _ = store_pool_odds(conn, "2026-12-23", "HV", 1, pool_t1, "2026-12-22T12:00:00+08:00")
        pt1 = store_pool_totals(conn, "2026-12-23", "HV", 1, [
            {"oddsType": "WIN", "investment": "100000", "sellStatus": "SELLING", "lastUpdateTime": "2026-12-22T12:00:00+08:00"},
            {"oddsType": "PLA", "investment": "80000", "sellStatus": "SELLING", "lastUpdateTime": "2026-12-22T12:00:00+08:00"},
        ], "2026-12-22T12:00:00+08:00")
        assert ins1 == 2 and pt1 == 2

        # Same odds & pool total with new lastUpdateTime -> should NOT insert duplicate rows
        pool_t2_same = json.loads(json.dumps(pool_t1))
        pool_t2_same[0]["lastUpdateTime"] = "2026-12-22T12:10:00+08:00"
        ins2, p2 = store_pool_odds(conn, "2026-12-23", "HV", 1, pool_t2_same, "2026-12-22T12:10:00+08:00")
        pt2 = store_pool_totals(conn, "2026-12-23", "HV", 1, [
            {"oddsType": "WIN", "investment": "100000", "sellStatus": "SELLING", "lastUpdateTime": "2026-12-22T12:10:00+08:00"},
        ], "2026-12-22T12:10:00+08:00")
        assert ins2 == 0 and p2 == 1 and pt2 == 0

        # Odds drop >= 20% + pool inflow -> inserts and appears in summary with carryover CSV pool_total_hkd
        pool_t3_drop = [
            {
                "oddsType": "WIN", "status": "DEFINED", "sellStatus": "SELLING",
                "lastUpdateTime": "2026-12-22T18:30:00+08:00",
                "oddsNodes": [{"combString": "1", "oddsValue": "7.2", "hotFavourite": True, "oddsDropValue": "28"}],
            },
            {
                "oddsType": "PLA", "status": "DEFINED", "sellStatus": "SELLING",
                "lastUpdateTime": "2026-12-22T18:30:00+08:00",
                "oddsNodes": [{"combString": "1", "oddsValue": "2.2", "hotFavourite": False, "oddsDropValue": "26"}],
            },
        ]
        ins3, _ = store_pool_odds(conn, "2026-12-23", "HV", 1, pool_t3_drop, "2026-12-22T18:30:00+08:00")
        pt3 = store_pool_totals(conn, "2026-12-23", "HV", 1, [
            {"oddsType": "WIN", "investment": "200000", "sellStatus": "SELLING", "lastUpdateTime": "2026-12-22T18:30:00+08:00"},
        ], "2026-12-22T18:30:00+08:00")
        assert ins3 == 2 and pt3 == 1

        conn.commit()
        n_csv = export_csv(conn, csv_p)
        csv_txt = csv_p.read_text(encoding="utf-8-sig")
        assert n_csv == 4 and "pool_total_hkd" in csv_txt and ",200000" in csv_txt and ",80000" in csv_txt
        md = build_summary_md(conn)
        assert "測試駿馬" in md and "10.0→7.2 (-28.0%)" in md and "3.0→2.2 (-26.7%)" in md
        assert "200,000 (+100,000)" in md and "~22,917" in md
        conn.close()
    print("self-test passed!")


def main() -> int:
    ap = argparse.ArgumentParser(description="Record HKJC public live WIN/PLACE odds snapshots into SQLite.")
    ap.add_argument("--db", default="research/data/wp_trends.sqlite", help="SQLite DB path")
    ap.add_argument("--pools", default="WIN,PLA", help="Comma-separated pool types (default: WIN,PLA)")
    ap.add_argument("--dates", default="", help="Comma-separated YYYY-MM-DD dates (default: HK today,+1,+2)")
    ap.add_argument("--venues", default="ST,HV", help="Comma-separated venue codes (default: ST,HV)")
    ap.add_argument("--rounds", type=int, default=1, help="Number of poll cycles")
    ap.add_argument("--interval", type=int, default=60, help="Seconds between poll cycles")
    ap.add_argument("--stop-if-idle", action="store_true", help="Exit multi-round loop early when no active (non-CLOSED) meetings exist")
    ap.add_argument("--export-csv", default="", help="Optional CSV export path")
    ap.add_argument("--summary-md", default="", help="Optional Markdown summary output path")
    ap.add_argument("--json-summary", action="store_true", help="Print JSON summary to stdout")
    ap.add_argument("--self-test", action="store_true", help="Run offline unit tests and exit")
    args = ap.parse_args()

    if args.self_test:
        self_test()
        return 0

    pools = [p.strip().upper() for p in args.pools.split(",") if p.strip()]
    venues = [v.strip().upper() for v in args.venues.split(",") if v.strip()]
    if args.dates.strip():
        dates = [d.strip() for d in args.dates.split(",") if d.strip()]
    else:
        today_hk = dt.datetime.now(HK_TZ).date()
        dates = [(today_hk + dt.timedelta(days=i)).isoformat() for i in range(3)]

    conn = init_db(Path(args.db))
    any_changed = False
    total_inserted = 0
    total_polls_changed = 0
    last_res: dict[str, Any] = {}
    try:
        for i in range(max(1, args.rounds)):
            last_res = run_once(conn, dates, venues, pools)
            if last_res["changed"]:
                any_changed = True
            total_inserted += int(last_res.get("oddsInserted", 0))
            total_polls_changed += int(last_res.get("pollsChanged", 0))
            if args.stop_if_idle and args.rounds > 1:
                ph = ",".join("?" for _ in dates)
                active_cnt = conn.execute(
                    f"SELECT COUNT(*) FROM meetings WHERE race_date IN ({ph}) AND UPPER(COALESCE(status,'')) NOT IN ('CLOSED','ABANDONED','CANCELLED')",
                    dates,
                ).fetchone()[0]
                if not last_res.get("meetingsFound") or active_cnt == 0:
                    print(f"[wp-odds] stop-if-idle after round {i + 1}: active_meetings={active_cnt}", file=sys.stderr)
                    break
            if i < args.rounds - 1:
                time.sleep(max(1, args.interval))

        csv_rows = 0
        if args.export_csv:
            csv_rows = export_csv(conn, Path(args.export_csv))
            last_res["csvRows"] = csv_rows

        if args.summary_md:
            out_md = Path(args.summary_md)
            out_md.parent.mkdir(parents=True, exist_ok=True)
            out_md.write_text(build_summary_md(conn), encoding="utf-8")
    finally:
        conn.close()

    last_res["changed"] = any_changed
    last_res["oddsInserted"] = total_inserted
    last_res["pollsChanged"] = total_polls_changed
    write_github_output({
        "changed": "true" if any_changed else "false",
        "odds_inserted": total_inserted,
        "total_snapshots": last_res.get("totalSnapshots", 0),
        "total_meetings": last_res.get("totalMeetings", 0),
        "meetings": ",".join(last_res.get("meetingsFound", [])),
    })
    if args.json_summary:
        print(json.dumps(last_res, ensure_ascii=False))
    else:
        print(
            f"[wp-odds] meetings={last_res.get('meetingsFound')} "
            f"inserted={total_inserted} polls_changed={total_polls_changed} "
            f"total_snaps={last_res.get('totalSnapshots')} changed={any_changed}"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
