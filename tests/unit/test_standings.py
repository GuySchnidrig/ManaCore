import pandas as pd
import pytest

from manacore.standings.standings_calculator import (
    build_standings_dataframe,
    compute_match_stats,
    compute_tiebreaks,
)

SEASONS = {"S1": {"date_range": "20240101-20241231"}}


def match(p1, p2, w1, w2, draws=0, draft_id=20240601, **extra):
    return {"player1": p1, "player2": p2, "player1Wins": w1, "player2Wins": w2,
            "draws": draws, "draft_id": draft_id, **extra}


def stats_for(*matches):
    return compute_match_stats(pd.DataFrame(list(matches)), SEASONS)


def test_win_gives_three_match_points_and_game_points():
    stats = stats_for(match("Ann", "Bob", 2, 1))
    ann, bob = stats[("Ann", 20240601)], stats[("Bob", 20240601)]
    assert (ann["match_points"], ann["game_points"], ann["games_played"]) == (3, 6, 3)
    assert (bob["match_points"], bob["game_points"], bob["games_played"]) == (0, 3, 3)
    assert ann["season_id"] == "S1"


def test_draw_gives_one_match_point_each():
    stats = stats_for(match("Ann", "Bob", 1, 1, draws=1))
    assert stats[("Ann", 20240601)]["match_points"] == 1
    assert stats[("Bob", 20240601)]["match_points"] == 1


def test_bye_counts_as_two_zero_win():
    stats = stats_for(match("Ann", "BYE", 0, 0, player1Bye=True))
    ann = stats[("Ann", 20240601)]
    assert (ann["match_points"], ann["game_points"], ann["byes"]) == (3, 6, 1)


def test_same_player_in_two_drafts_is_tracked_separately():
    stats = stats_for(match("Ann", "Bob", 2, 0), match("Ann", "Bob", 0, 2, draft_id=20240701))
    assert stats[("Ann", 20240601)]["match_points"] == 3
    assert stats[("Ann", 20240701)]["match_points"] == 0


def test_opponent_win_rate_is_floored_at_33_percent():
    # Bob loses everything (0% MWP) but counts as 33% toward Ann's OMP
    results = compute_tiebreaks(stats_for(match("Ann", "Bob", 2, 0)))
    ann = next(r for r in results if r["player"] == "Ann")
    assert ann["MWP"] == 100
    assert ann["OMP"] == pytest.approx(33)


def test_standings_rank_by_match_points():
    results = compute_tiebreaks(stats_for(
        match("Ann", "Bob", 2, 0),
        match("Cid", "Dee", 2, 1),
        match("Ann", "Cid", 2, 0),
        match("Bob", "Dee", 2, 0),
    ))
    df = build_standings_dataframe(results).set_index("player")
    assert df.loc["Ann", "standing"] == 1
    assert df.loc["Dee", "standing"] == 4
    assert sorted(df["standing"]) == [1, 2, 3, 4]
