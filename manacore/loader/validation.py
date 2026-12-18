"""Checks for the raw tournament exports, run before anything is processed.

The rules are listed in docs/data-model.md. Every problem in every zip is collected,
then the load step fails with one report, so a bad export never reaches the outputs.
"""
import json
import re

import pandas as pd
import pandera.pandas as pa
from pandera.errors import SchemaErrors

ZIP_NAME = re.compile(r"^\d{4}_\d{2}_\d{2}_tournament_export\.zip$")
UUID = r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"
TIMEZONE = "Europe/Zurich"
DECK_SIZE = (15, 45)

ARCHETYPES = [
    "Aggro", "Combo", "Control",
    "Aggro-Combo", "Aggro-Control (Tempo)", "Combo-Control", "Control-Aggro (Midrange)",
]

# Stands in for a player who left; allowed to play without a deck.
PLACEHOLDER_PLAYERS = {"Missing Player"}

# The cube is singleton, so a card can only be drafted once per draft.
# These existing exports break that rule and are accepted as they are for now.
KNOWN_DUPLICATE_CARDS = {
    ("20260517", "377cee38-e769-47b0-abd5-0f528600f36a"),  # Badlands: Matthias, Tinu
    ("20260822", "aeb4612c-758b-4492-ba03-eb6741b4176e"),  # Sear: Matthias, Andrin
    ("20261025", "07313dd3-d0dc-40ca-98a3-fa4d39e5bcae"),  # Oust: Matthias, Tony
    ("20261025", "85d22d5d-3875-42ff-b51e-c6e21db201f5"),  # Generous Ent: Ivo, Tobi
    ("20261212", "d53b20b0-67bc-4587-817b-efbf21cb2512"),  # Land Tax: Kaspar, Yannik
    ("20261212", "f9246b68-580f-4f53-883d-7900880e4b0d"),  # Six: Kaspar, Tony
}


class DataValidationError(ValueError):
    pass


# -----------------------
# Table schemas
# -----------------------
def _local_date(timestamps: pd.Series) -> pd.Series:
    return pd.to_datetime(timestamps, utc=True).dt.tz_convert(TIMEZONE).dt.strftime("%Y%m%d")


def _one_match_per_round(df: pd.DataFrame) -> pd.Series:
    seats = pd.concat([
        df[["round", "player1"]].set_axis(["round", "player"], axis=1),
        df[["round", "player2"]].set_axis(["round", "player"], axis=1),
    ])
    repeated = seats.duplicated(keep=False).to_numpy()
    n = len(df)
    return pd.Series(~(repeated[:n] | repeated[n:]), index=df.index)


def matches_schema(draft_id: str, deck_players: set) -> pa.DataFrameSchema:
    allowed_players = deck_players | PLACEHOLDER_PLAYERS
    wins = pa.Check.isin([0, 1, 2], error="must be 0, 1 or 2")
    return pa.DataFrameSchema(
        {
            "player1": pa.Column(nullable=False),
            "player2": pa.Column(nullable=False),
            "player1Wins": pa.Column("int64", wins),
            "player2Wins": pa.Column("int64", wins),
            "draws": pa.Column("int64", pa.Check.isin([0, 1], error="must be 0 or 1")),
            "round": pa.Column("int64", pa.Check.ge(1, error="must be 1 or higher")),
            "tournamentDate": pa.Column(
                nullable=False,
                checks=pa.Check(lambda s: _local_date(s) == draft_id,
                                error=f"must be {draft_id} in Zurich time (the date in the zip name)"),
            ),
        },
        checks=[
            pa.Check(lambda df: df["player1"] != df["player2"],
                     error="a player is paired against themselves"),
            pa.Check(_one_match_per_round,
                     error="a player has more than one match in this round"),
            pa.Check(lambda df: df["player1"].isin(allowed_players) & df["player2"].isin(allowed_players),
                     error="a player has no deck in this draft"),
        ],
        unique=["round", "player1", "player2"],
    )


def decks_schema(draft_id: str) -> pa.DataFrameSchema:
    def singleton(df: pd.DataFrame) -> pd.Series:
        known = df["scryfallId"].map(lambda card: (draft_id, card) in KNOWN_DUPLICATE_CARDS)
        return ~df.duplicated("scryfallId", keep=False) | known

    def one_archetype_per_deck(df: pd.DataFrame) -> pd.Series:
        return df.groupby("player")[["archetype", "decktype"]].transform("nunique").max(axis=1) == 1

    def deck_size(df: pd.DataFrame) -> pd.Series:
        return df.groupby("player")["player"].transform("size").between(*DECK_SIZE)

    return pa.DataFrameSchema(
        {
            "player": pa.Column(nullable=False),
            "archetype": pa.Column(checks=pa.Check.isin(
                ARCHETYPES, error="is not a known archetype (add new ones to ARCHETYPES)")),
            "decktype": pa.Column(nullable=False),
            "scryfallId": pa.Column(checks=pa.Check.str_matches(UUID, error="is not a valid Scryfall ID")),
        },
        checks=[
            pa.Check(singleton, error="card is drafted more than once in this draft (the cube is singleton)"),
            pa.Check(one_archetype_per_deck, error="deck has more than one archetype or decktype"),
            pa.Check(deck_size, error=f"deck has fewer than {DECK_SIZE[0]} or more than {DECK_SIZE[1]} cards"),
        ],
    )


def _describe(case, column_check: bool) -> str:
    """Turn one Pandera failure into a sentence."""
    check, column, value = str(case.check), case.column, case.failure_case
    if check == "column_in_dataframe":
        return f"column '{value}' is missing"
    if check == "not_nullable":
        return f"{column} is empty"
    if check.startswith("dtype("):
        return f"{column} must contain whole numbers only (found {value} values)"
    if check == "multiple_fields_uniqueness":
        return "the same pairing appears more than once in this round"
    if column_check:
        return f"{column} {check}, got {value!r}"
    return check


def _run(schema: pa.DataFrameSchema, df: pd.DataFrame, where: str, label) -> list:
    """Validate df; return one 'where, row label: problem' line per problem."""
    try:
        schema.validate(df, lazy=True)
        return []
    except SchemaErrors as err:
        problems = []
        for case in err.failure_cases.itertuples():
            text = _describe(case, column_check=case.schema_context == "Column")
            if pd.notna(case.index) and case.index in df.index:
                problems.append(f"{where}, {label(df.loc[case.index], text)}: {text}")
            else:
                problems.append(f"{where}: {text}")
        # Whole-table checks are reported once per column; keep one line each
        return list(dict.fromkeys(problems))


def _match_label(row, text: str) -> str:
    return f"round {row.get('round')} ({row.get('player1')} vs {row.get('player2')})"


def _deck_label(row, text: str) -> str:
    if text.startswith("deck "):  # about the whole deck, so name the player only (reported once)
        return str(row.get("player"))
    return f"{row.get('player')} (card {row.get('scryfallId')})"


# -----------------------
# Config checks
# -----------------------
def _season_ranges(season_config: dict) -> dict:
    ranges = {}
    for season, data in season_config.items():
        start, end = (int(x) for x in data["date_range"].split("-"))
        ranges[season] = (start, end)
    return ranges


def validate_season_config(season_config: dict) -> list:
    problems = []
    for season, data in season_config.items():
        date_range = str(data.get("date_range", ""))
        if not re.fullmatch(r"\d{8}-\d{8}", date_range):
            problems.append(f"seasons.json: {season} date_range '{date_range}' is not YYYYMMDD-YYYYMMDD")
            continue
        start, end = date_range.split("-")
        if start > end:
            problems.append(f"seasons.json: {season} starts after it ends ({date_range})")
    if problems:
        return problems

    ranges = sorted(_season_ranges(season_config).items(), key=lambda kv: kv[1])
    for i, (season, (_, end)) in enumerate(ranges):
        for other, (other_start, _) in ranges[i + 1:]:
            if other_start <= end:
                problems.append(f"seasons.json: {season} overlaps {other}")
    return problems


def validate_elo_config(path: str = "manacore/elo/elo_config.json") -> list:
    with open(path, encoding="utf-8") as f:
        elo = json.load(f)["elo"]
    return [f"elo_config.json: {key} must be > 0, is {elo.get(key)}"
            for key in ("default", "k_factor") if not elo.get(key, 0) > 0]


# -----------------------
# Per-export check
# -----------------------
def validate_export(zip_name: str, csv_names: list, draft_id: str,
                    matches: pd.DataFrame | None, decks: pd.DataFrame | None,
                    season_config: dict) -> list:
    problems = []
    if not ZIP_NAME.match(zip_name):
        problems.append(f"{zip_name}: file name must be YYYY_MM_DD_tournament_export.zip")

    for kind in ("matches", "drafted_decks"):
        count = sum(kind in name.lower() for name in csv_names)
        if count != 1:
            problems.append(f"{zip_name}: must contain exactly one *_{kind}.csv, found {count}")

    seasons = [s for s, (start, end) in _season_ranges(season_config).items()
               if draft_id.isdigit() and start <= int(draft_id) <= end]
    if len(seasons) != 1:
        where = "no season" if not seasons else "several seasons (" + ", ".join(seasons) + ")"
        problems.append(f"{zip_name}: draft date {draft_id} falls in {where}; "
                        "add or fix the season in manacore/config/seasons.json")

    if matches is None or decks is None:
        return problems

    problems += _run(decks_schema(draft_id), decks, f"{zip_name}: decks", _deck_label)
    problems += _run(matches_schema(draft_id, set(decks["player"].dropna())), matches,
                     f"{zip_name}: matches", _match_label)
    return problems


def format_report(problems: list) -> str:
    """Problems grouped by file, with what to do next."""
    groups = {}
    for problem in problems:
        source, _, text = problem.partition(": ")
        groups.setdefault(source, []).append(text)

    noun = "problem" if len(problems) == 1 else "problems"
    files = "file" if len(groups) == 1 else "files"
    lines = [f"DATA VALIDATION FAILED: {len(problems)} {noun} in {len(groups)} {files}.",
             "Nothing was processed and the existing outputs were not changed.", ""]
    for source, texts in groups.items():
        lines.append(source)
        lines += [f"  - {text}" for text in texts]
        lines.append("")
    lines += ["How to fix: correct the file(s) above and run again or push again.",
              "If the data is correct, add an exception in manacore/loader/validation.py",
              "(see docs/data-model.md)."]
    return "\n".join(lines)


def raise_if_problems(problems: list):
    if problems:
        raise DataValidationError(format_report(problems))
