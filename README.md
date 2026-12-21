# ManaCore

[![Pipeline](https://img.shields.io/github/actions/workflow/status/GuySchnidrig/ManaCore/data_pipeline_clean.yml?branch=main&style=flat-square&logo=githubactions&logoColor=white&label=pipeline)](https://github.com/GuySchnidrig/ManaCore/actions/workflows/data_pipeline_clean.yml)
[![Card impact](https://img.shields.io/github/actions/workflow/status/GuySchnidrig/ManaCore/card_impact_analysis.yml?branch=main&style=flat-square&logo=githubactions&logoColor=white&label=card%20impact)](https://github.com/GuySchnidrig/ManaCore/actions/workflows/card_impact_analysis.yml)
[![Last commit](https://img.shields.io/github/last-commit/GuySchnidrig/ManaCore?style=flat-square&logo=git&logoColor=white)](https://github.com/GuySchnidrig/ManaCore/commits/main)
<br>
[![Python](https://img.shields.io/badge/python-3.11%2B-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/downloads/)
[![uv](https://img.shields.io/badge/uv-managed-DE5FE9?style=flat-square&logo=uv&logoColor=white)](https://docs.astral.sh/uv/)
[![pytest](https://img.shields.io/badge/tested%20with-pytest-0A9EDC?style=flat-square&logo=pytest&logoColor=white)](https://docs.pytest.org/)
[![Scryfall](https://img.shields.io/badge/data-Scryfall%20%C2%B7%20CubeCobra-F5A623?style=flat-square)](https://scryfall.com/)
[![License](https://img.shields.io/badge/license-CC%20BY--ND%204.0-lightgrey?style=flat-square&logo=creativecommons&logoColor=white)](https://creativecommons.org/licenses/by-nd/4.0/)

Data pipeline for our cube draft league. It turns tournament exports into standings, Elo ratings and card/deck statistics, which are synced to [ManaDash](https://github.com/GuySchnidrig/ManaDash).

## Quick start

```bash
uv sync                                   # install dependencies
uv run python services/run_pipeline.py    # build everything in data/processed
uv run pytest                             # run tests
```

## Input requirements

| Input | Location | Contents |
| --- | --- | --- |
| Tournament export | `data/raw/YYYY_MM_DD_tournament_export.zip` | One zip per draft night. The date in the file name becomes the `draft_id` and decides the season. |
| ↳ `*_matches.csv` | inside the zip | `player1, player2, player1Wins, player2Wins, draws, round, tournamentDate` |
| ↳ `*_drafted_decks.csv` | inside the zip | `player, archetype, decktype, scryfallId, quantity, tournament` (one row per card) |
| Seasons | `manacore/config/seasons.json` | Date range (`YYYYMMDD-YYYYMMDD`) and CubeCobra cube ID per season |
| Elo settings | `manacore/elo/elo_config.json` | Starting Elo (1000) and K-factor (32) |
| Elo before Season 4 | `data/raw/elo_history.csv` | Historic ratings, used as the starting point |
| Cube changes | `data/raw/cube_changes.csv` | Written automatically (see below): when each card entered or left the current season's cube |
| Card groups | `data/processed/card_categories.csv` | `Category, Card Name` (e.g. Fetchlands) for the group analysis |

Fetched automatically: the cube list, card tags and change history from **CubeCobra**, and card data (names, colours) from **Scryfall**, only for cards that appear in the cube or in decks.

Pushing a new zip to `data/raw/` on `main` triggers the whole chain in GitHub Actions: pipeline → card impact analysis → sync to ManaDash.

### Cube changes during a season

The cube owner sometimes swaps cards mid-season. The **Track Cube Changes** action reads the current season's CubeCobra changelog and writes every card added or removed, with its exact date, to `data/raw/cube_changes.csv`. It runs every Monday on its own.

**Cube owner: to update right after changing the cube, go to GitHub → Actions → "ManaCore Track Cube Changes" → "Run workflow".** The dates are exact either way; running it by hand only makes the update show up sooner.

The changelog is read through the request CubeCobra's own changelog page makes, not an official API, so it may break. If it does, the run fails ("Cube changelog unavailable", so GitHub sends an email), but first compares the current cube with the log and commits that instead: added cards are still dated exactly, removed cards get the date of the cube's last edit. Once the changelog works again, the next run replaces those dates with exact ones.

Each season has its own cube on CubeCobra. At the start of a new season, add it with its `cube_id` to `manacore/config/seasons.json`; the action tracks whichever season today falls in.

The history before tracking started was rebuilt once from each cube's CubeCobra changelog (`uv run python scripts/track_cube_changes.py --backfill`, Seasons 2–6; Season 1's changelog does not add up and is skipped). Rerunning it rebuilds every season's history from the changelog again.

Every zip is validated before processing (valid scores, one match per player per round, a card drafted only once per draft, and more). Any problem stops the pipeline with a report of every failing row. See [docs/data-model.md](docs/data-model.md) for the data model and all rules.

## Calculations

The pipeline (`services/run_pipeline.py`) runs these steps in order. All outputs are CSVs in `data/processed/`.

1. **Load data**: validates every zip, then merges them into `matches.csv`, `drafted_decks.csv` and `drafts.csv`, tagged with draft and season.
2. **Standings**, per draft (`standings.csv`):
   - Win = 3 match points, draw = 1. Game points = 3 per game won + 1 per drawn game. A bye counts as a 2–0 win.
   - Tiebreakers in order: match points → opponents' match win % (OMP) → game win % (GWP) → opponents' game win % (OGP). Opponent percentages are floored at 33%.
3. **Cube**: downloads the current cube and its history from CubeCobra (`cube_mainboard.csv`, `cube_history.csv`), so each season knows which cards were available.
4. **Elo** (`elo_development.csv`): standard Elo with K = 32, expected score `1 / (1 + 10^((Rb − Ra) / 400))`. A 2–1 result moves ratings by only 67% of a 2–0 result. Players who skip a draft keep their rating.
5. **Deck colours**: every colour with at least 4 cards in a deck (lands ignored) counts as a deck colour. Multicolour cards are split into their colours using Scryfall.
6. **Statistics**, per season and for `Season-All`:
   - Match and game win rates by player, head-to-head, archetype, deck type, colour and colour pair.
   - Per card: **play rate when opened** (`mainboard_rate`: drafts in which the card was played ÷ `drafts_opened`, capped at 100%), plus match and game win rate of decks playing it. Each player opens 3 packs of 15, so a draft with 12 players opens the whole 540-card cube and one with 8 players only two thirds of it. `drafts_opened` adds up that share over the drafts the card was in the cube for: the number of drafts it was expected to be opened in. `total_drafts_in_season` is the plain count of those drafts. Seasons covered by the cube change log use the exact drafts each card was in the cube for; earlier seasons count every draft of the season. A played card always counts as in the cube for that draft.
   - Season ranking, most-played cards and power pieces per player.
7. **Card names**: fills in readable card names. Cards from Universes Within sets use the name printed on the card, so names match CubeCobra.

### Card impact analysis

Runs after the pipeline (`manacore/glm/`). For each card played in at least 6 decks (half a season of drafts; the cube is singleton, so at most one deck per draft) it fits logistic regressions on game results. Drawn games are left out.

| Model | Formula | Controls for |
| --- | --- | --- |
| V0 | `win ~ has_card + elo_diff` | Player skill |
| V1 | `… + archetype` | + own archetype |
| V2 | `… + archetype + archetype_opponent` | + opponent's archetype (no matchup interaction) |
| V3 | V2 + random effect for player skill | + each player's skill beyond Elo (mixed model) |

`elo_diff` uses each player's Elo *before* the draft, so a draft's results never feed into its own control.

V0–V2 use two rows per game (one from each player's side). V3 (`manacore/glm/player_effects.py`) uses each game once, as "A vs B" with every term a difference between the sides (Bradley–Terry form): card in A's deck minus card in B's, Elo difference, archetype of A minus archetype of B, and skill of A minus skill of B, with skills drawn from Normal(0, σ²). Counting each game once matters: with both rows every result is counted twice and σ comes out too large. σ² is estimated once, by Laplace-approximate maximum likelihood on the model without cards, and each card is then fitted as a penalised logistic regression with σ² fixed. With player skill in the model, Elo's own effect is close to zero: the skills take over what Elo measured.

Main outputs in `output.csv`:

- **Odds ratio** (`v*_or`): above 1 means the card is associated with winning more.
- **Win-rate lift** (`v*_win_rate_lift_pct`): change in win probability, in percentage points.
- **p-values**, raw and FDR-corrected (Benjamini–Hochberg).
- **`n_decks`** and **`n_games`**: how much evidence there is. Decks are the better measure: a deck plays about 9 games.
- **Shrunk estimate** (`shrunk_*`): the V3 estimate pulled towards the card's group average (or the overall average if the card is in no group). The spread of true card effects (τ²) is estimated by Paule–Mandel, the recommended alternative to DerSimonian–Laird (Veroniki et al. 2016). Noisy cards are pulled hard, well-measured cards keep more of their own result (`shrinkage_weight`). This is the best single number for ranking cards. `shrunk_lift_pct` is in percentage points at a 50% baseline.
- **Ridge** (`ridge_coef`, `ridge_or`, only in `output.csv`): a penalised logistic regression with all cards in one model, so each card is adjusted for the cards it is played with. A cross-check on the shrunk ranking.

Card groups (e.g. Fetchlands) are analysed two ways:

- `output_group_analysis.csv`: the V0–V2 models per group with "has any card of the group" as the input.
- `output_group_joint.csv`: one model with all groups together, using the *number* of group cards in the deck, plus Elo, both archetypes and the deck's colour count. The effect is per extra card (`win_rate_lift_per_card_pct`). This is the more reliable of the two.

An archetype strength estimate goes to `output_archetype_strength_empirical.csv`.
