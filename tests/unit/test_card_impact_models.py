import numpy as np
import pandas as pd

from manacore.glm.card_impact_analysis import paule_mandel_tau2
from manacore.glm.player_effects import PlayerEffectModel, difference_matrix, one_row_per_game


def test_paule_mandel_equal_variances_is_sample_variance_minus_v():
    # With equal sampling variances, Q(tau2) = k - 1 solves to s^2 - v.
    y = np.array([0.1, -0.3, 0.5, 0.2, -0.1])
    v = np.full(5, 0.01)
    assert np.isclose(paule_mandel_tau2(y, v), np.var(y, ddof=1) - 0.01, rtol=1e-6)


def test_paule_mandel_is_zero_when_spread_is_only_noise():
    y = np.array([0.0, 0.01, -0.01])
    v = np.full(3, 1.0)
    assert paule_mandel_tau2(y, v) == 0.0


def test_difference_matrix_signs():
    z, levels = difference_matrix(pd.Series(["a", "b"]), pd.Series(["b", "c"]))
    assert levels == ["a", "b", "c"]
    assert z.tolist() == [[1, -1, 0], [0, 1, -1]]


def mirrored_games(n_games=400, seed=0):
    """Mirrored game rows like prepare_data_for_card_impact_analysis builds them."""
    rng = np.random.default_rng(seed)
    players = [f"p{i}" for i in range(8)]
    skill = dict(zip(players, rng.normal(0, 0.8, len(players))))
    rows = []
    for g in range(n_games):
        draft = g // 50
        a, b = rng.choice(players, 2, replace=False)
        deck = lambda p: ["strong"] if (players.index(p) + draft) % 3 == 0 else []
        p_win = 1 / (1 + np.exp(-(skill[a] - skill[b] + 0.8 * (len(deck(a)) - len(deck(b))))))
        win = int(rng.random() < p_win)
        for p, o, w in ((a, b, win), (b, a, 1 - win)):
            rows.append({"win": w, "player_name": p, "opponent_name": o, "elo_diff": 0.0,
                         "archetype": "Aggro", "archetype_opponent": "Aggro",
                         "draft_id": draft, "cards": deck(p)})
    return pd.DataFrame(rows)


def test_one_row_per_game_halves_mirrored_rows():
    games = mirrored_games()
    assert len(one_row_per_game(games)) * 2 == len(games)


def test_v3_finds_player_spread_and_card_effect():
    model = PlayerEffectModel(mirrored_games(n_games=3000))
    assert 0.3 < np.sqrt(model.sigma2) < 1.5
    fit = model.fit_card("strong")
    assert 0.4 < fit["coef"] < 1.2
    assert fit["se"] > 0
    assert model.fit_card("not in any deck") is None
