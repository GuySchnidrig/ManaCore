def display_name(card: dict) -> str:
    """Name as printed on the card, matching CubeCobra.

    Universes Within printings (e.g. Through the Omenpaths) carry the in-universe
    name in `printed_name`, while Scryfall's `name` is the Universes Beyond name.
    Non-English cards also have `printed_name` (in their language), so only English counts.
    """
    if card.get("lang", "en") == "en" and card.get("printed_name"):
        return card["printed_name"]
    return card["name"]
