import uuid

import pandas as pd
import pytest

from manacore.loader import validation as v

DRAFT = "20250301"
SEASONS = {"S1": {"date_range": "20240901-20250731"}}
ZIP = "2025_03_01_tournament_export.zip"
CSVS = ["2025_03_01_matches.csv", "2025_03_01_drafted_decks.csv"]


def good_decks():
    rows = []
    for player in ("Ann", "Bob", "Cid", "Dee"):
        rows += [{"player": player, "archetype": "Aggro", "decktype": "Red Deck Wins",
                  "scryfallId": str(uuid.uuid4()), "quantity": 1, "tournament": "x"} for _ in range(20)]
    return pd.DataFrame(rows)


def good_matches():
    date = "2025-02-28T23:00:00Z"  # midnight 1 March in Zurich
    return pd.DataFrame([
        {"round": 1, "player1": "Ann", "player2": "Bob", "player1Wins": 2, "player2Wins": 1, "draws": 0, "tournamentDate": date},
        {"round": 1, "player1": "Cid", "player2": "Dee", "player1Wins": 0, "player2Wins": 2, "draws": 0, "tournamentDate": date},
        {"round": 2, "player1": "Ann", "player2": "Missing Player", "player1Wins": 2, "player2Wins": 0, "draws": 0, "tournamentDate": date},
    ])


def problems(matches=None, decks=None, zip_name=ZIP, csvs=CSVS, draft=DRAFT, seasons=SEASONS):
    matches = good_matches() if matches is None else matches
    decks = good_decks() if decks is None else decks
    return v.validate_export(zip_name, csvs, draft, matches, decks, seasons)


def test_valid_export_passes():
    assert problems() == []


def with_match(**changes):
    m = good_matches()
    for col, value in changes.items():
        m.loc[0, col] = value
    return m


@pytest.mark.parametrize("matches, expected", [
    (with_match(player1Wins=3), "player1Wins must be 0, 1 or 2, got 3"),
    (with_match(draws=2), "draws must be 0 or 1, got 2"),
    (with_match(round=0), "round must be 1 or higher, got 0"),
    (with_match(player2="Ann"), "round 1 (Ann vs Ann): a player is paired against themselves"),
    (with_match(player2="Zed"), "round 1 (Ann vs Zed): a player has no deck in this draft"),
    (with_match(tournamentDate="2025-03-01T23:00:00Z"), "must be 20250301 in Zurich time"),
    (with_match(player2="Cid"), "Cid vs Dee): a player has more than one match in this round"),
    (pd.concat([good_matches(), good_matches().iloc[[0]]], ignore_index=True), "the same pairing appears more than once"),
])
def test_bad_matches_are_reported(matches, expected):
    found = problems(matches=matches)
    assert any(expected in p for p in found), found


def test_bad_decks_are_reported():
    d = good_decks()
    d.loc[0, "archetype"] = "Midrange"
    d.loc[1, "scryfallId"] = "not-a-uuid"
    d.loc[2, "decktype"] = "Burn"
    d.loc[20, "scryfallId"] = d.loc[40, "scryfallId"]  # Bob and Cid drafted the same card
    found = "\n".join(problems(decks=d))
    for expected in ("Ann (card", "not a known archetype, got 'Midrange'".replace(", got", " (add new ones to ARCHETYPES), got"),
                     "is not a valid Scryfall ID, got 'not-a-uuid'",
                     "decks, Ann: deck has more than one archetype or decktype",
                     "the cube is singleton"):
        assert expected in found, found


def test_deck_too_small():
    d = good_decks()
    d = d[~((d.player == "Dee") & (d.index % 20 >= 10))]  # Dee keeps 10 cards
    assert "2025_03_01_tournament_export.zip: decks, Dee: deck has fewer than 15 or more than 45 cards" in problems(decks=d)


def test_known_duplicate_card_is_allowed(monkeypatch):
    d = good_decks()
    d.loc[20, "scryfallId"] = d.loc[40, "scryfallId"]
    monkeypatch.setattr(v, "KNOWN_DUPLICATE_CARDS", {(DRAFT, d.loc[40, "scryfallId"])})
    assert problems(decks=d) == []


def test_zip_level_problems():
    found = "\n".join(problems(zip_name="export.zip", csvs=["2025_03_01_matches.csv"], draft="20260301"))
    assert "file name must be YYYY_MM_DD_tournament_export.zip" in found
    assert "must contain exactly one *_drafted_decks.csv, found 0" in found
    assert "draft date 20260301 falls in no season" in found


def test_season_config():
    assert v.validate_season_config({"S": {"date_range": "2025-01-01"}})
    assert v.validate_season_config({"S": {"date_range": "20250201-20250101"}})
    assert v.validate_season_config(SEASONS) == []
    overlapping = {"A": {"date_range": "20240101-20241231"}, "B": {"date_range": "20241201-20251130"}}
    assert v.validate_season_config(overlapping) == ["seasons.json: A overlaps B"]


def test_report_groups_problems_by_file():
    with pytest.raises(v.DataValidationError) as err:
        v.raise_if_problems(["a.zip: matches, round 1 (X vs Y): bad", "a.zip: decks, X: worse", "seasons.json: overlap"])
    report = str(err.value)
    assert report.startswith("DATA VALIDATION FAILED: 3 problems in 2 files.")
    assert "a.zip\n  - matches, round 1 (X vs Y): bad\n  - decks, X: worse\n" in report
    assert "seasons.json\n  - overlap\n" in report
    assert "How to fix" in report


def test_no_problems_does_not_raise():
    v.raise_if_problems([])
