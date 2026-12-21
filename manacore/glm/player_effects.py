"""
Model v3: v2 plus a random effect for player skill (a logistic mixed model).

Elo is a single running number per player; it reacts slowly and treats every
match the same. v3 keeps elo_diff and adds a skill term for every player,
estimated from all games at once.

v0-v2 use two rows per game (one from each player's side). v3 uses each game
once, written as "player A vs player B" with every term a difference between
the two sides (a Bradley-Terry model):

    logit P(A beats B) = beta * (card in A's deck - card in B's deck)
                       + gamma * (Elo_A - Elo_B)
                       + archetype[A's deck] - archetype[B's deck]
                       + skill[A] - skill[B],        skill ~ Normal(0, sigma^2)

Counting each game once matters for the skills: with both rows, every
player-vs-player result is counted twice and the skill spread comes out too
large. With the difference form a card informs the estimate whichever side
played it, and there is no intercept: two identical sides are 50/50.

Fitting:
  1. sigma^2 (how much players differ beyond Elo) is estimated once, on the
     model without any card, by maximising the Laplace approximation of the
     marginal likelihood (as lme4::glmer does).
  2. Each card is fitted with sigma^2 fixed: penalised logistic regression in
     which the skills get the Normal(0, sigma^2) penalty. The card's standard
     error comes from the inverse penalised Hessian, so it includes the
     uncertainty in the skills. One card barely changes how much players
     differ, so fixing sigma^2 is a standard approximation, and it keeps 500+
     fits fast and deterministic.
"""

from typing import Dict, Optional, Tuple

import numpy as np
import pandas as pd
from scipy.optimize import minimize_scalar
from scipy.special import expit

# Tiny ridge on the fixed effects. The archetype differences sum to zero, so
# one direction is not identified; this pins it without moving real estimates.
FIXED_RIDGE = 1e-4


def one_row_per_game(games_df: pd.DataFrame) -> pd.DataFrame:
    """Keep one of the two mirrored rows of every game (the side whose player sorts first)."""
    return games_df[games_df['player_name'] < games_df['opponent_name']].reset_index(drop=True)


def difference_matrix(a: pd.Series, b: pd.Series) -> Tuple[np.ndarray, list]:
    """+1 in a's column and -1 in b's column, one row per game."""
    levels = sorted(set(a) | set(b))
    index = {v: i for i, v in enumerate(levels)}
    out = np.zeros((len(a), len(levels)))
    rows = np.arange(len(a))
    out[rows, a.map(index).to_numpy()] += 1
    out[rows, b.map(index).to_numpy()] -= 1
    return out, levels


def penalised_logit(x: np.ndarray, y: np.ndarray, penalty: np.ndarray,
                    max_iter: int = 100, tol: float = 1e-8):
    """
    Maximise sum(loglik) - 0.5 * sum(penalty * beta^2) by Newton's method.
    Returns (beta, covariance = inverse penalised Hessian, loglik, ok).
    """
    beta = np.zeros(x.shape[1])
    for _ in range(max_iter):
        p = expit(x @ beta)
        w = p * (1 - p)
        grad = x.T @ (y - p) - penalty * beta
        hess = (x * w[:, None]).T @ x + np.diag(penalty)
        step = np.linalg.solve(hess, grad)
        beta += step
        if np.max(np.abs(step)) < tol:
            break
    p = np.clip(expit(x @ beta), 1e-12, 1 - 1e-12)
    w = p * (1 - p)
    hess = (x * w[:, None]).T @ x + np.diag(penalty)
    loglik = float(np.sum(y * np.log(p) + (1 - y) * np.log(1 - p)))
    ok = bool(np.all(np.isfinite(beta)))
    return beta, np.linalg.inv(hess), loglik, ok


def estimate_player_variance(x: np.ndarray, z: np.ndarray, y: np.ndarray) -> float:
    """sigma^2 of player skill by Laplace-approximate maximum likelihood."""
    k, q = x.shape[1], z.shape[1]
    xz = np.hstack([x, z])

    def neg_marginal(log_sigma: float) -> float:
        s2 = np.exp(2 * log_sigma)
        penalty = np.r_[np.full(k, FIXED_RIDGE), np.full(q, 1 / s2)]
        beta, _, loglik, ok = penalised_logit(xz, y, penalty)
        if not ok:
            return np.inf
        u = beta[k:]
        p = expit(xz @ beta)
        w = p * (1 - p)
        # log det(I + s2 * Z' W Z): the curvature term of the Laplace approximation
        _, logdet = np.linalg.slogdet(np.eye(q) + s2 * (z * w[:, None]).T @ z)
        return -(loglik - 0.5 * u @ u / s2 - 0.5 * logdet)

    # The likelihood is flat for small sigma, which can stall a plain bounded
    # search there. Scan a grid first, then refine around the best point.
    grid = np.linspace(np.log(1e-3), np.log(3.0), 25)
    values = [neg_marginal(s) for s in grid]
    best = int(np.argmin(values))
    lo, hi = grid[max(best - 1, 0)], grid[min(best + 1, len(grid) - 1)]
    res = minimize_scalar(neg_marginal, bounds=(lo, hi), method='bounded')
    return float(np.exp(2 * res.x))


class PlayerEffectModel:
    """Shared design for the v3 fits: built once, then one fit per card."""

    def __init__(self, games_df: pd.DataFrame):
        games = one_row_per_game(games_df)
        if len(games) * 2 != len(games_df):
            raise ValueError("v3 expects every game as two mirrored rows")

        # Each player's deck in each draft, to find the opponent's cards.
        decks = games_df.drop_duplicates(['draft_id', 'player_name'])
        deck_of = dict(zip(zip(decks['draft_id'], decks['player_name']), decks['cards']))
        self.own_cards = list(games['cards'])
        self.opp_cards = [deck_of[(d, o)] for d, o in zip(games['draft_id'], games['opponent_name'])]

        arch, _ = difference_matrix(games['archetype'], games['archetype_opponent'])
        elo = games['elo_diff'].to_numpy(dtype=float)[:, None] / 100  # per 100 points
        self.x = np.hstack([elo, arch])
        self.z, self.players = difference_matrix(games['player_name'], games['opponent_name'])
        self.y = games['win'].to_numpy(dtype=float)
        self.sigma2 = estimate_player_variance(self.x, self.z, self.y)

    def card_difference(self, card) -> np.ndarray:
        """+1 if the card is in A's deck, -1 if in B's, 0 otherwise (singleton cube: never both)."""
        return np.array([(card in own) - (card in opp)
                         for own, opp in zip(self.own_cards, self.opp_cards)], dtype=float)

    def fit_card(self, card) -> Optional[Dict[str, float]]:
        """v3 estimate for one card: coefficient, standard error and win-rate lift."""
        c = self.card_difference(card)
        if not np.any(c):
            return None
        xz = np.column_stack([c, self.x, self.z])
        k = 1 + self.x.shape[1]
        penalty = np.r_[np.full(k, FIXED_RIDGE), np.full(self.z.shape[1], 1 / self.sigma2)]
        try:
            beta, cov, _, ok = penalised_logit(xz, self.y, penalty)
        except np.linalg.LinAlgError:
            return None
        if not ok:
            return None
        est, se = float(beta[0]), float(np.sqrt(cov[0, 0]))
        # Lift against an equal opponent (a 50% game): the model has no intercept,
        # so this is the same at every "average" game.
        lift = float(expit(est) - 0.5)
        return {'coef': est, 'se': se, 'win_rate_lift_prob': lift,
                'win_rate_lift_mean_prob': lift}
