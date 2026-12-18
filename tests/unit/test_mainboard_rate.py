import pandas as pd

from manacore.statistics.statistics_calculator import (
    build_card_availability_map,
    calculate_card_mainboard_rate_per_season,
)


def with_players(decks, players=12):
    """Give every draft `players` players (12 opens the whole cube)."""
    decks = decks.assign(player="p0")
    filler = [(s, d, f"p{i}", "basic") for (s, d) in decks[["season_id", "draft_id"]].drop_duplicates().values
              for i in range(1, players)]
    return pd.concat([decks, pd.DataFrame(filler, columns=["season_id", "draft_id", "player", "scryfallId"])],
                     ignore_index=True)


# Season S1 has 2 drafts, S2 has 1. "lotus" is in the cube both seasons,
# "titan" only joins in S2.
DRAFTS = pd.DataFrame([
    ("S1", 1), ("S1", 2), ("S2", 3),
], columns=["season_id", "draft_id"])

DECKS = with_players(pd.DataFrame([
    ("S1", 1, "lotus"),
    ("S1", 1, "lotus"),  # duplicate rows must not double count
    ("S1", 2, "lotus"),
    ("S2", 3, "lotus"),
    ("S2", 3, "titan"),
], columns=["season_id", "draft_id", "scryfallId"]))

AVAILABILITY = {"S1": {"lotus"}, "S2": {"lotus", "titan"}}


def rows():
    df = calculate_card_mainboard_rate_per_season(DECKS, DRAFTS, AVAILABILITY)
    return {(r.season_id, r.scryfallId): r for r in df.itertuples()}


def test_per_season_rate():
    r = rows()
    assert (r[("S1", "lotus")].drafts_with_card, r[("S1", "lotus")].total_drafts_in_season) == (2, 2)
    assert r[("S2", "titan")].mainboard_rate == 1.0
    assert ("S1", "titan") not in r


def test_season_all_only_counts_drafts_the_card_was_in_the_cube():
    r = rows()
    titan = r[("Season-All", "titan")]
    # One draft available, played in it: 100%, not 1 / 3 drafts overall.
    assert (titan.drafts_with_card, titan.total_drafts_in_season) == (1, 1)
    assert titan.mainboard_rate == 1.0

    lotus = r[("Season-All", "lotus")]
    assert (lotus.drafts_with_card, lotus.total_drafts_in_season, lotus.mainboard_rate) == (3, 3, 1.0)


def test_card_played_but_missing_from_cube_snapshot_counts_as_available():
    # The snapshot for S1 misses "bolt" (added mid-season), but it was played.
    decks = pd.concat([DECKS, pd.DataFrame([("S1", 2, "p0", "bolt")], columns=["season_id", "draft_id", "player", "scryfallId"])])
    df = calculate_card_mainboard_rate_per_season(decks, DRAFTS, AVAILABILITY)
    r = {(x.season_id, x.scryfallId): x for x in df.itertuples()}
    assert (r[("S1", "bolt")].drafts_with_card, r[("S1", "bolt")].total_drafts_in_season) == (1, 2)
    assert r[("Season-All", "bolt")].drafts_with_card == 1


def test_cube_change_log_gives_exact_drafts_per_card():
    # Season S6: four drafts. "new" is added after draft 2, "late" after the
    # last draft. "gone" is not in the log (removed before tracking began);
    # its last play was draft 1, so it left at the first change after that.
    drafts = pd.DataFrame({
        "season_id": ["S6"] * 4,
        "draft_id": [1, 2, 3, 4],
        "timestamp": pd.to_datetime(["2026-07-01", "2026-08-01", "2026-09-01", "2026-10-01"]),
    })
    decks = with_players(pd.DataFrame({
        "season_id": ["S6"] * 4,
        "draft_id": [1, 3, 4, 1],
        "scryfallId": ["lotus", "new", "new", "gone"],
    }))
    log = pd.DataFrame([
        ("S6", "2025-01-01", "added", "lotus"),
        ("S6", "2026-08-15", "added", "new"),
        ("S6", "2026-11-01", "added", "late"),
    ], columns=["season_id", "date", "change", "scryfallId"])
    availability = {"S6": {"lotus", "new", "late"}}

    df = calculate_card_mainboard_rate_per_season(decks, drafts, availability, log)
    r = {(x.season_id, x.scryfallId): x for x in df.itertuples()}
    assert (r[("S6", "lotus")].drafts_with_card, r[("S6", "lotus")].total_drafts_in_season) == (1, 4)
    assert (r[("S6", "new")].drafts_with_card, r[("S6", "new")].total_drafts_in_season) == (2, 2)
    assert (r[("S6", "gone")].drafts_with_card, r[("S6", "gone")].total_drafts_in_season) == (1, 2)
    assert ("S6", "late") not in r

    # Without the log, every card counts every draft of the season.
    plain = calculate_card_mainboard_rate_per_season(decks, drafts, availability)
    p = {(x.season_id, x.scryfallId): x for x in plain.itertuples()}
    assert p[("S6", "new")].total_drafts_in_season == 4


def test_small_drafts_count_only_the_share_of_the_cube_opened():
    # Draft 1 has 8 players (opens 360 of 540 cards, 2/3), draft 2 has 12.
    drafts = pd.DataFrame([("S1", 1), ("S1", 2)], columns=["season_id", "draft_id"])
    eight = with_players(pd.DataFrame([("S1", 1, "lotus"), ("S1", 1, "always")],
                                      columns=["season_id", "draft_id", "scryfallId"]), players=8)
    twelve = with_players(pd.DataFrame([("S1", 2, "always")], columns=["season_id", "draft_id", "scryfallId"]))
    df = calculate_card_mainboard_rate_per_season(pd.concat([eight, twelve]), drafts, {"S1": {"lotus", "always"}})
    r = {(x.season_id, x.scryfallId): x for x in df.itertuples()}

    lotus = r[("S1", "lotus")]
    assert lotus.total_drafts_in_season == 2
    assert abs(lotus.drafts_opened - 5 / 3) < 1e-9
    assert abs(lotus.mainboard_rate - 0.6) < 1e-9  # 1 / (2/3 + 1)
    # Played in both drafts: 2 / (5/3) would be 1.2, capped at 100%.
    assert r[("S1", "always")].mainboard_rate == 1.0
    assert r[("Season-All", "always")].mainboard_rate == 1.0


def test_availability_map_adds_cards_played_but_missing_from_snapshot():
    mainboard = pd.DataFrame({"season_id": ["S1"], "scryfallId": ["lotus"]})
    history = pd.DataFrame({"season_id": ["S2"], "scryfallId": ["titan"]})
    decks = pd.DataFrame({"season_id": ["S1", "S1"], "scryfallId": ["lotus", "bolt"]})

    without_decks = build_card_availability_map(DRAFTS, mainboard, history)
    assert without_decks["S1"] == {"lotus"}

    with_decks = build_card_availability_map(DRAFTS, mainboard, history, decks)
    assert with_decks["S1"] == {"lotus", "bolt"}
