import json
from datetime import date
from pathlib import Path

import pytest

from manacore.config.get_seasons import get_season_for_date

SEASONS = {
    "Season-A": {"date_range": "20240901-20250731"},
    "Season-B": {"date_range": "20250801-20260630"},
}


@pytest.mark.parametrize(
    "date_input, expected",
    [
        ("20241015", "Season-A"),
        (date(2025, 9, 1), "Season-B"),
        ("20240901", "Season-A"),  # first day is inclusive
        ("20250731", "Season-A"),  # last day is inclusive
        ("20250801", "Season-B"),
        ("20200101", "Unknown Season"),
    ],
)
def test_get_season_for_date(date_input, expected):
    assert get_season_for_date(date_input, SEASONS) == expected


@pytest.mark.xfail(reason="Season-1 (20210901-20240831) overlaps Season-2 and Season-3", strict=True)
def test_real_season_ranges_do_not_overlap():
    config = json.loads(Path("manacore/config/seasons.json").read_text())
    ranges = sorted(tuple(map(int, s["date_range"].split("-"))) for s in config.values())
    for (_, prev_end), (next_start, _) in zip(ranges, ranges[1:]):
        assert prev_end < next_start
