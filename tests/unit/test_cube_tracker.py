import pandas as pd

from manacore.cardbase.cube_tracker import (
    LOG_COLUMNS, cube_from_log, log_from_changelog, parse_cube_date, track,
)


def ms(date):
    return int(pd.Timestamp(date, tz="UTC").timestamp() * 1000)


def test_log_from_changelog_rebuilds_cube_over_time():
    # Cube was cloned with {a, b, dup}; dup briefly held twice. Current cube: {a, c, d, dup2}.
    posts = [
        {"date": ms("2026-03-01"), "changelog": {"mainboard": {"adds": [{"cardID": "dup"}]}}},
        {"date": ms("2026-03-02"), "changelog": {"mainboard": {"removes": [{"oldCard": {"cardID": "dup"}}]}}},
        {"date": ms("2026-08-01"), "changelog": {"mainboard": {
            "swaps": [{"oldCard": {"cardID": "b"}, "card": {"cardID": "c"}}],
            "adds": [{"cardID": "d"}],
            "removes": [],
        }}},
        {"date": ms("2026-09-01"), "changelog": {"mainboard": {"edits": [
            {"oldCard": {"cardID": "dup"}, "newCard": {"cardID": "dup2"}},  # new printing
            {"oldCard": {"cardID": "a"}, "newCard": {"cardID": "a"}},  # tag edit, ignored
        ]}}},
    ]
    current = {"cards": {c: {} for c in ["a", "c", "d", "dup2"]}}
    rows, mismatches = log_from_changelog("S6", current, posts, "2026-07-01")
    assert mismatches == 0
    log = pd.DataFrame(rows, columns=LOG_COLUMNS)
    assert cube_from_log(log, "S6", on_date="2026-03-01") == {"a", "b", "dup"}  # dup held twice
    assert cube_from_log(log, "S6", on_date="2026-07-15") == {"a", "b", "dup"}
    assert cube_from_log(log, "S6", on_date="2026-08-01") == {"a", "c", "d", "dup"}
    assert cube_from_log(log, "S6") == {"a", "c", "d", "dup2"}


def test_log_from_changelog_counts_mismatches():
    # The changelog adds "x", but "x" is not in the cube and was never removed.
    posts = [{"date": ms("2026-08-01"), "changelog": {"mainboard": {"adds": [{"cardID": "x"}]}}}]
    _, mismatches = log_from_changelog("S6", {"cards": {"a": {}}}, posts, "2026-07-01")
    assert mismatches == 1


def test_rebuild_season_reports_only_new_rows_and_keeps_other_seasons():
    import pytest
    from manacore.cardbase.cube_tracker import rebuild_season

    cube = lambda ids: (lambda cube_id: {"cards": {c: {"card_name": c.upper()} for c in ids}})
    swap = {"date": ms("2026-08-01"), "changelog": {"mainboard": {
        "swaps": [{"oldCard": {"cardID": "b"}, "card": {"cardID": "c"}}]}}}
    other = pd.DataFrame([("S5", "2025-07-01", "added", "z", "Z", None, None)], columns=LOG_COLUMNS)

    # First rebuild: everything is new.
    log, new = rebuild_season(other, "S6", "id", "2026-07-01", fetch=cube({"a", "b"}), fetch_log=lambda c: [])
    assert len(new) == 2
    # The owner swaps b for c: only the swap is new, and b keeps its name.
    log, new = rebuild_season(log, "S6", "id", "2026-07-01", fetch=cube({"a", "c"}), fetch_log=lambda c: [swap])
    assert [(r["change"], r["scryfallId"], r["card_name"]) for r in new] == [("removed", "b", "B"), ("added", "c", "C")]
    assert cube_from_log(log, "S6", on_date="2026-07-31") == {"a", "b"}
    assert cube_from_log(log, "S5") == {"z"}
    # Nothing changed: nothing new.
    _, new = rebuild_season(log, "S6", "id", "2026-07-01", fetch=cube({"a", "c"}), fetch_log=lambda c: [swap])
    assert new == []
    # A changelog that does not fit the cube raises, so the caller can fall back.
    with pytest.raises(ValueError):
        rebuild_season(log, "S6", "id", "2026-07-01", fetch=cube({"a"}), fetch_log=lambda c: [swap])


def fake_cube(version, last_updated, cards):
    """cards: {id: (name, added_date)}"""
    return lambda cube_id: {
        "version": version,
        "last_updated": last_updated,
        "cards": {cid: {"card_name": n, "added": a} for cid, (n, a) in cards.items()},
    }


def test_parse_cube_date_handles_both_formats():
    assert parse_cube_date("1753191624637") == "2025-07-22"
    assert parse_cube_date(1753191624637) == "2025-07-22"
    assert parse_cube_date("2025-10-22T13:24:01.279Z") == "2025-10-22"
    assert parse_cube_date(None) is None


def test_first_run_logs_every_card_with_its_add_date(tmp_path):
    log = tmp_path / "cube_changes.csv"
    rows = track("S6", "cube", str(log), "2026-12-01",
                 fetch=fake_cube(1, "2026-11-13", {"a": ("Lotus", "2026-07-01"), "b": ("Titan", "2026-11-13")}))
    assert {(r["scryfallId"], r["change"], r["date"]) for r in rows} == {
        ("a", "added", "2026-07-01"), ("b", "added", "2026-11-13")}
    assert len(pd.read_csv(log)) == 2


def test_no_change_appends_nothing(tmp_path):
    log = tmp_path / "cube_changes.csv"
    cube = fake_cube(1, "2026-11-13", {"a": ("Lotus", "2026-07-01")})
    track("S6", "cube", str(log), "2026-12-01", fetch=cube)
    assert track("S6", "cube", str(log), "2026-12-08", fetch=cube) == []
    assert len(pd.read_csv(log)) == 1


def test_swap_is_logged_with_dates_and_names(tmp_path):
    log = tmp_path / "cube_changes.csv"
    track("S6", "cube", str(log), "2026-12-01",
          fetch=fake_cube(1, "2026-07-01", {"a": ("Lotus", "2026-07-01"), "b": ("Titan", "2026-07-01")}))
    rows = track("S6", "cube", str(log), "2026-12-08",
                 fetch=fake_cube(2, "2026-12-05", {"a": ("Lotus", "2026-07-01"), "c": ("Bolt", "2026-12-05")}))
    by_id = {r["scryfallId"]: r for r in rows}
    assert (by_id["c"]["change"], by_id["c"]["date"]) == ("added", "2026-12-05")
    # Removal: dated by the cube's last edit, name kept from the log.
    assert (by_id["b"]["change"], by_id["b"]["date"], by_id["b"]["card_name"]) == ("removed", "2026-12-05", "Titan")

    full = pd.read_csv(log, dtype=str)
    assert cube_from_log(full, "S6") == {"a", "c"}
    assert cube_from_log(full, "S6", on_date="2026-12-04") == {"a", "b"}
    assert cube_from_log(full, "S5") == set()
