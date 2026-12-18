# Data model and input validation

The rules below are enforced by `manacore/loader/validation.py` (Pandera) when the zips are loaded. Any problem stops the pipeline, with one report listing every problem.

## Entities

```mermaid
erDiagram
    SEASON ||--o{ DRAFT : contains
    SEASON ||--|| CUBE : "uses (cube_id)"
    DRAFT ||--o{ MATCH : has
    DRAFT ||--o{ DECK : has
    PLAYER ||--o{ DECK : builds
    PLAYER ||--o{ MATCH : "plays (player1 / player2)"
    DECK ||--|{ DECK_CARD : contains
    CARD ||--o{ DECK_CARD : "appears in"
    CUBE ||--o{ CARD : lists

    SEASON { string season_id PK "Season-N"
             date start
             date end
             string cube_id }
    DRAFT  { int draft_id PK "YYYYMMDD, from zip name"
             string season_id FK }
    PLAYER { string player PK "display name"
             int player_id }
    DECK   { int deck_id PK
             int draft_id FK
             string player FK
             string archetype
             string decktype }
    DECK_CARD { int deck_id FK
                uuid scryfallId FK
                int quantity }
    MATCH  { string match_id PK
             int draft_id FK
             int round
             string player1 FK
             string player2 FK
             int player1Wins
             int player2Wins
             int draws }
    CARD   { uuid scryfallId PK
             string name "printed name"
             list colors }
```

Natural keys:

- A **deck** is (draft_id, player).
- A **match** is (draft_id, round, player1, player2).

## Validation rules for the raw input

One zip per draft: `data/raw/YYYY_MM_DD_tournament_export.zip`.

| Table | Rule | Today |
| --- | --- | --- |
| zip | File name matches `YYYY_MM_DD_tournament_export.zip` and holds exactly one `*_matches.csv` and one `*_drafted_decks.csv` | ok |
| zip | Draft date falls in exactly one season in `seasons.json` | ok |
| matches | Required columns present, no nulls | ok |
| matches | `player1Wins`, `player2Wins` ∈ {0, 1, 2}; `draws` ∈ {0, 1}; `round` ≥ 1 | ok |
| matches | `player1 ≠ player2`; each (round, player1, player2) appears once | ok |
| matches | `tournamentDate`, converted to Europe/Zurich, equals the date in the zip name | ok (stored as UTC, e.g. `2024-09-21T22:00:00Z`) |
| matches | Each player plays at most once per round | ok |
| matches | Every player in a match has a deck in the same draft, except the placeholder `Missing Player` (allowed) | ok |
| decks | Required columns present, no nulls; `scryfallId` is a UUID | ok |
| decks | `archetype` is one of the 7 known values | ok |
| decks | A card is drafted at most once per draft (singleton cube) | ⚠ 6 known duplicates, allowed via `KNOWN_DUPLICATE_CARDS` |
| decks | `quantity` | not checked; ignored by the pipeline (3 rows with 2: 2025_07_12 Filipe Llanowar Elves, 2025_10_26 Sili Malevolent Rumble, 2025_11_08 Zoel Ponder) |
| decks | One archetype and decktype per (draft, player) | ok |
| decks | Deck size within 15–45 cards (rows, not quantity) | ok (18–37) |
| decks | Every `scryfallId` is known to Scryfall | ok (reported by the card download, not enforced here) |
| configs | `seasons.json`: ranges are `YYYYMMDD-YYYYMMDD`, start ≤ end | ok |
| configs | `seasons.json`: no overlapping ranges | ok (Season-1 shortened to end 20220831, see below) |
| configs | `elo_config.json`: `default` > 0, `k_factor` > 0 | ok |

Known archetypes: Aggro, Combo, Control, Aggro-Combo, Aggro-Control (Tempo), Combo-Control, Control-Aggro (Midrange).

Seasons: Season-1 used to run until 2024-08-31 because no match data was recorded in that period. That range contained Seasons 2 and 3, so it now ends 2022-08-31. Recorded data starts in Season 4 (2024-09-22), so this changed no outputs. Each new season must start the day after the previous one ends.
