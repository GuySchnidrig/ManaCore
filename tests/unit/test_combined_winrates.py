import pandas as pd

from manacore.statistics.statistics_calculator import calculate_combined_winrates_per_season

MATCHES = pd.DataFrame([
    # season, draft, p1, p2, p1 wins, p2 wins, draws
    ("S1", 1, "Ann", "Bob", 2, 1, 0),
    ("S1", 1, "Ann", "Cid", 0, 0, 1),  # intentional draw with no games won
    ("S2", 2, "Bob", "Ann", 2, 0, 0),
], columns=["season_id", "draft_id", "player1", "player2", "player1Wins", "player2Wins", "draws"])

DECKS = pd.DataFrame([
    ("Ann", 1, "bolt"),
    ("Ann", 1, "bolt"),  # duplicate rows must not double count
    ("Ann", 2, "bolt"),
    ("Bob", 2, "counterspell"),
], columns=["player", "draft_id", "scryfallId"])


def rows():
    df = calculate_combined_winrates_per_season(MATCHES, DECKS)
    return {(r.player, r.scryfallId, r.season_id): r for r in df.itertuples()}


def test_counts_per_season_and_all():
    r = rows()
    s1 = r[("Ann", "bolt", "S1")]
    assert (s1.matches_played, s1.matches_won, s1.matches_drawn, s1.matches_lost) == (2, 1, 1, 0)
    assert (s1.games_played, s1.games_won, s1.games_drawn, s1.games_lost) == (3, 2, 1, 1)

    total = r[("Ann", "bolt", "Season-All")]
    assert (total.matches_played, total.matches_won, total.matches_lost) == (3, 1, 1)
    assert total.num_drafts_with_card == 2


def test_card_only_counts_drafts_where_player_had_it():
    bob = rows()[("Bob", "counterspell", "S2")]
    assert (bob.matches_played, bob.matches_won) == (1, 1)
    assert ("Bob", "counterspell", "S1") not in rows()


def test_rates_are_zero_instead_of_dividing_by_zero():
    r = calculate_combined_winrates_per_season(
        MATCHES.iloc[[1]], DECKS[DECKS.draft_id == 1]
    ).iloc[0]
    assert r.games_played == 0
    assert r.game_win_rate == 0.0 and r.game_draw_rate == 0.0
    assert r.match_draw_rate == 1.0


def test_output_order_is_pair_then_season_then_all():
    df = calculate_combined_winrates_per_season(MATCHES, DECKS)
    assert list(zip(df.player, df.season_id)) == [
        ("Ann", "S1"), ("Ann", "S2"), ("Ann", "Season-All"),
        ("Bob", "S2"), ("Bob", "Season-All"),
    ]
