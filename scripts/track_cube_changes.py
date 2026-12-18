"""
Record changes to the current season's cube (run weekly and after cube edits).

Usage:
  uv run python scripts/track_cube_changes.py              # update this season's log
  uv run python scripts/track_cube_changes.py --backfill   # rebuild every season's log

The log is rebuilt from the cube's CubeCobra changelog. If that fails, the
current cube is compared with the log instead, the log is still written, and
the script exits with code 1 so the GitHub Actions run fails (and emails).
"""

import argparse
import datetime as dt
import os
import sys

from manacore.cardbase.cube_tracker import (
    DEFAULT_LOG, cube_from_log, load_log, rebuild_season, save_log, track,
)
from manacore.config.get_seasons import get_season_for_date, load_season_config
from manacore.statistics.statistics_calculator import load_card_names

CARD_DB = "data/cards/scryfall_filtered_cards.json.gz"


def season_start(season):
    return dt.datetime.strptime(season["date_range"][:8], "%Y%m%d").date().isoformat()


def card_names():
    return load_card_names(os.path.dirname(CARD_DB)) if os.path.exists(CARD_DB) else {}


def report_error(title, message):
    """Shown as an error on the GitHub Actions run (a plain line elsewhere)."""
    print(f"::error title={title}::{message}")


def backfill(config):
    """Rebuild each season's log from its cube's changelog."""
    log, names = load_log(DEFAULT_LOG), card_names()
    for season_id, season in config.items():
        start = season_start(season)
        try:
            log, _ = rebuild_season(log, season_id, season["cube_id"], start, names)
        except ValueError as e:
            print(f"{season_id}: skipped, {e}")
            continue
        rows = log[log["season_id"] == season_id]
        print(f"{season_id}: {len(cube_from_log(log, season_id, on_date=start))} cards at season start, "
              f"{(rows['date'] > start).sum()} changes since")
    save_log(log)


def update(season_id, season, today):
    """Rebuild the season from the changelog; fall back to comparing the cube.

    Returns the new rows and whether the changelog worked.
    """
    log = load_log(DEFAULT_LOG)
    try:
        log, new_rows = rebuild_season(log, season_id, season["cube_id"], season_start(season), card_names())
        save_log(log)
        return new_rows, True
    except Exception as e:
        report_error("Cube changelog unavailable",
                     f"{season_id}: could not use the CubeCobra changelog ({type(e).__name__}: {e}). "
                     "Compared the current cube with the log instead and saved that; "
                     "removed cards are dated by the cube's last edit.")
        return track(season_id, season["cube_id"], DEFAULT_LOG, today), False


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--backfill", action="store_true",
                        help="rebuild every season's log from its CubeCobra changelog")
    args = parser.parse_args()

    config = load_season_config()
    if args.backfill:
        backfill(config)
        return 0

    # Each season has its own cube; seasons.json says which one is current.
    today = dt.date.today()
    season_id = get_season_for_date(today, config)
    if season_id not in config:
        report_error("No season configured",
                     f"No season covers {today}; add the new season and its cube_id to manacore/config/seasons.json.")
        return 1

    new_rows, changelog_ok = update(season_id, config[season_id], today.isoformat())
    if not new_rows:
        print(f"{season_id}: no cube changes since the last check.")
    else:
        added = sum(r["change"] == "added" for r in new_rows)
        print(f"{season_id}: {added} added, {len(new_rows) - added} removed -> {DEFAULT_LOG}")
        for r in new_rows[:50]:
            print(f"  {r['date']}  {r['change']:7s}  {r['card_name'] or r['scryfallId']}")
        if len(new_rows) > 50:
            print(f"  ... and {len(new_rows) - 50} more")
    return 0 if changelog_ok else 1


if __name__ == "__main__":
    sys.exit(main())
