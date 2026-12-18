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
| Card groups | `data/processed/card_categories.csv` | `Category, Card Name` (e.g. Fetchlands) for the group analysis |

Fetched automatically: the cube list, card tags and change history from **CubeCobra**, and card data (names, colours) from **Scryfall**, only for cards that appear in the cube or in decks.

Pushing a new zip to `data/raw/` on `main` triggers the whole chain in GitHub Actions: pipeline → card impact analysis → sync to ManaDash.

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
   - Per card: **mainboard rate** (drafts in which the card was played ÷ drafts in which it was in the cube), plus match and game win rate of decks playing it.
   - Season ranking, most-played cards and power pieces per player.
7. **Card names**: fills in readable card names. Cards from Universes Within sets use the name printed on the card, so names match CubeCobra.

### Card impact analysis

Runs after the pipeline (`manacore/glm/`). For each card played in at least 17 games it fits logistic regressions on game results:

| Model | Formula | Controls for |
| --- | --- | --- |
| V0 | `win ~ has_card + elo_diff` | Player skill |
| V1 | `… + archetype` | + own archetype |
| V2 | `… + archetype + archetype_opponent` | + matchup |

Main outputs in `output.csv`:

- **Odds ratio** (`v*_or`): above 1 means the card is associated with winning more.
- **Win-rate lift** (`v*_win_rate_lift_pct`): change in win probability, in percentage points.
- **p-values**, raw and FDR-corrected (Benjamini–Hochberg).
- **`confidence`** (high/medium/low): based on the V2 corrected p-value, its standard error, and how stable the odds ratio is across V0–V2.

The same models run on card groups (e.g. "has any fetchland") in `output_group_analysis.csv`, and an archetype strength estimate goes to `output_archetype_strength_empirical.csv`.
