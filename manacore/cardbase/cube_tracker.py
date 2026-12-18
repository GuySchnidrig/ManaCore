"""
Track changes to the current season's cube on CubeCobra.

Normally a season's log is rebuilt from the cube's CubeCobra changelog
(`rebuild_season`), which dates every add and remove exactly.

If the changelog cannot be read or does not match the cube, `track` compares
the current cube with the state the log describes and appends the difference:

- Adds are dated with CubeCobra's own per-card `addedTmsp`, so they are exact.
- Removes are dated with the cube's `dateLastUpdated` (its most recent edit),
  so a card may have left a little earlier than that.

The next successful rebuild replaces those rows with the changelog's.

Every season has its own cube on CubeCobra (cube_id in seasons.json), so the
log is kept per season_id.

The log (data/raw/cube_changes.csv) is an input to the pipeline, so it lives
in data/raw.
"""

import datetime as dt
import os
from collections import Counter
from typing import Dict, List, Optional, Tuple

import pandas as pd
import requests

LOG_COLUMNS = ["season_id", "date", "change", "scryfallId", "card_name", "detected_on", "cube_version"]
DEFAULT_LOG = "data/raw/cube_changes.csv"


def parse_cube_date(value) -> Optional[str]:
    """CubeCobra dates come as epoch milliseconds (int or digit string) or ISO strings."""
    if value in (None, ""):
        return None
    text = str(value)
    if text.isdigit():
        return dt.datetime.fromtimestamp(int(text) / 1000, dt.timezone.utc).date().isoformat()
    return text[:10]


def fetch_cube(cube_id: str) -> Dict:
    """Current mainboard of a cube: version, date of the last edit, and its cards."""
    resp = requests.get(f"https://cubecobra.com/cube/api/cubeJSON/{cube_id}", timeout=60)
    resp.raise_for_status()
    data = resp.json()
    cards = {}
    for card in data["cards"]["mainboard"]:
        cards[card["cardID"]] = {
            "card_name": (card.get("details") or {}).get("name"),
            "added": parse_cube_date(card.get("addedTmsp")),
        }
    return {
        "version": data.get("version"),
        "last_updated": parse_cube_date(data.get("dateLastUpdated")),
        "cards": cards,
    }


def load_log(path: str = DEFAULT_LOG) -> pd.DataFrame:
    if os.path.exists(path):
        return pd.read_csv(path, dtype=str)
    return pd.DataFrame(columns=LOG_COLUMNS)


def cube_from_log(log: pd.DataFrame, season_id: str, on_date: Optional[str] = None) -> set:
    """Cards in the season's cube according to the log, optionally as of a date (inclusive)."""
    rows = log[log["season_id"] == season_id]
    if on_date is not None:
        rows = rows[rows["date"] <= on_date]
    # Count copies: a cube can briefly hold a card twice, and removing one copy
    # leaves the other. Stable sort keeps the log's order for same-day changes.
    copies = Counter()
    for row in rows.sort_values("date", kind="stable").itertuples():
        if row.change == "added":
            copies[row.scryfallId] += 1
        elif copies[row.scryfallId] > 0:
            copies[row.scryfallId] -= 1
    return {card for card, n in copies.items() if n > 0}


def diff_cube(season_id: str, previous: set, current: Dict, today: str) -> List[Dict]:
    """Log rows for what changed between the logged state and the fetched cube."""
    rows = []
    for card_id in sorted(set(current["cards"]) - previous):
        card = current["cards"][card_id]
        rows.append({
            "season_id": season_id, "date": card["added"] or today, "change": "added",
            "scryfallId": card_id, "card_name": card["card_name"],
            "detected_on": today, "cube_version": current["version"],
        })
    for card_id in sorted(previous - set(current["cards"])):
        rows.append({
            "season_id": season_id, "date": current["last_updated"] or today, "change": "removed",
            "scryfallId": card_id, "card_name": None,
            "detected_on": today, "cube_version": current["version"],
        })
    return rows


def fetch_changelog(cube_id: str) -> List[Dict]:
    """All changelog posts of a cube, oldest first.

    This is the endpoint CubeCobra's own changelog page uses; it is not a
    documented API, so it may change.
    """
    posts, key = [], None
    while True:
        resp = requests.post("https://cubecobra.com/cube/getmorechangelogs",
                             json={"cubeId": cube_id, "lastKey": key}, timeout=60)
        resp.raise_for_status()
        data = resp.json()
        posts += data.get("posts") or []
        key = data.get("lastKey")
        if not key:
            break
    return sorted(posts, key=lambda p: p["date"])


def changelog_events(post: Dict) -> List[Tuple[str, str]]:
    """(change, cardID) for one changelog post's mainboard, removals first.

    A swap, or an edit that changes the printing (and so the cardID), is the old
    card leaving and the new one arriving.
    """
    board = (post.get("changelog") or {}).get("mainboard") or {}
    removed = [r["oldCard"]["cardID"] for r in board.get("removes") or []]
    added = [a["cardID"] for a in board.get("adds") or []]
    for swap in board.get("swaps") or []:
        removed.append(swap["oldCard"]["cardID"])
        added.append(swap["card"]["cardID"])
    for edit in board.get("edits") or []:
        if edit["oldCard"]["cardID"] != edit["newCard"]["cardID"]:
            removed.append(edit["oldCard"]["cardID"])
            added.append(edit["newCard"]["cardID"])
    return [("removed", c) for c in removed] + [("added", c) for c in added]


def log_from_changelog(season_id: str, current: Dict, posts: List[Dict],
                       start_date: str) -> Tuple[List[Dict], int]:
    """A season's full log: the cube before its first logged change, then every change.

    The starting cube is found by undoing the changelog from the current cube,
    newest first (a cloned or imported cube starts with cards the changelog
    never added). Returns the rows and how many changes did not fit the cube
    they were undone from (0 when the changelog is consistent).
    """
    copies, mismatches = Counter(current["cards"].keys()), 0
    for post in reversed(posts):
        for change, card in reversed(changelog_events(post)):
            if change == "added":
                if copies[card] == 0:
                    mismatches += 1  # added, yet not in the cube afterwards
                copies[card] = max(copies[card] - 1, 0)
            else:
                copies[card] += 1

    # detected_on and cube_version are only set by `track`; leaving them empty
    # here keeps a rebuild identical when nothing changed, so it commits nothing.
    def row(date, change, card):
        return {"season_id": season_id, "date": date, "change": change, "scryfallId": card,
                "card_name": None, "detected_on": None, "cube_version": None}

    dates = [parse_cube_date(p["date"]) for p in posts]
    first = min([start_date] + dates)
    rows = [row(first, "added", c) for c in sorted(copies) for _ in range(copies[c])]
    for post, date in zip(posts, dates):
        rows += [row(date, change, card) for change, card in changelog_events(post)]
    return rows, mismatches


def replace_season(log: pd.DataFrame, season_id: str, rows: List[Dict]) -> pd.DataFrame:
    """The log with one season's rows replaced by `rows`."""
    kept = log[log["season_id"] != season_id]
    return pd.concat([kept, pd.DataFrame(rows, columns=LOG_COLUMNS)], ignore_index=True)


def save_log(log: pd.DataFrame, path: str = DEFAULT_LOG) -> None:
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    log.to_csv(path, index=False)


def rebuild_season(log: pd.DataFrame, season_id: str, cube_id: str, start_date: str,
                   names: Optional[Dict] = None, fetch=fetch_cube,
                   fetch_log=fetch_changelog) -> Tuple[pd.DataFrame, List[Dict]]:
    """The log with the season rebuilt from its changelog, and the rows that are new.

    Raises on network errors, and ValueError if the changelog does not match
    the cube; the log is not changed in either case.
    """
    current = fetch(cube_id)
    rows, mismatches = log_from_changelog(season_id, current, fetch_log(cube_id), start_date)
    if mismatches:
        raise ValueError(f"{mismatches} changelog entries do not match the cube")

    # Names: the cube for current cards, then the log, then the card database.
    known = log.dropna(subset=["card_name"]).drop_duplicates("scryfallId", keep="last")
    known = known.set_index("scryfallId")["card_name"].to_dict()
    for row in rows:
        card = current["cards"].get(row["scryfallId"])
        row["card_name"] = ((card and card["card_name"]) or known.get(row["scryfallId"])
                            or (names or {}).get(row["scryfallId"]))

    old = log[log["season_id"] == season_id]
    seen = Counter(zip(old["date"], old["change"], old["scryfallId"]))
    new_rows = []
    for row in rows:
        key = (row["date"], row["change"], row["scryfallId"])
        if seen[key]:
            seen[key] -= 1
        else:
            new_rows.append(row)
    return replace_season(log, season_id, rows), new_rows


def track(season_id: str, cube_id: str, log_path: str = DEFAULT_LOG,
          today: Optional[str] = None, fetch=fetch_cube) -> List[Dict]:
    """Fetch the cube, append any changes to the log, and return the new rows."""
    today = today or dt.date.today().isoformat()
    log = load_log(log_path)
    current = fetch(cube_id)
    new_rows = diff_cube(season_id, cube_from_log(log, season_id), current, today)

    # Removed cards are gone from CubeCobra, so take their names from the log.
    names = log.dropna(subset=["card_name"]).drop_duplicates("scryfallId", keep="last")
    names = names.set_index("scryfallId")["card_name"].to_dict()
    for row in new_rows:
        row["card_name"] = row["card_name"] or names.get(row["scryfallId"])

    if new_rows:
        log = pd.concat([log, pd.DataFrame(new_rows, columns=LOG_COLUMNS)], ignore_index=True)
        save_log(log, log_path)
    return new_rows
