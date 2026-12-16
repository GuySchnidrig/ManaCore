from manacore.cardbase.card_names import display_name


def test_universes_within_printing_uses_printed_name():
    card = {"name": "Cosmic Spider-Man", "printed_name": "Scions of the Ur-Spider", "lang": "en"}
    assert display_name(card) == "Scions of the Ur-Spider"


def test_regular_card_uses_name():
    assert display_name({"name": "Lightning Bolt", "lang": "en"}) == "Lightning Bolt"


def test_non_english_printing_keeps_english_name():
    card = {"name": "Lightning Bolt", "printed_name": "Blitzschlag", "lang": "de"}
    assert display_name(card) == "Lightning Bolt"
