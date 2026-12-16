import pytest

from manacore.loader.processed_reader import load_match_data
from manacore.loader.source_reader import extract_date_from_filename


def test_load_match_data_reads_csv(tmp_path):
    (tmp_path / "matches.csv").write_text("player1,player2\nAnn,Bob\n")
    df = load_match_data(str(tmp_path))
    assert df.to_dict("records") == [{"player1": "Ann", "player2": "Bob"}]


def test_load_match_data_missing_file_raises(tmp_path):
    with pytest.raises(FileNotFoundError):
        load_match_data(str(tmp_path))


@pytest.mark.parametrize(
    "filename, expected",
    [
        ("2026_08_22_tournament_export.zip", "20260822"),
        ("data/raw/2024_07_18.zip", "20240718"),
        ("no_date_here.zip", "unknown_date"),
    ],
)
def test_extract_date_from_filename(filename, expected):
    assert extract_date_from_filename(filename) == expected
