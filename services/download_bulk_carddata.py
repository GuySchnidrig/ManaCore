import argparse
import gzip
import json
import os
import time

import pandas as pd
import requests

# -----------------------
# Configuration
# -----------------------
SCRYFALL_COLLECTION_URL = "https://api.scryfall.com/cards/collection"
BATCH_SIZE = 75  # Scryfall's max identifiers per collection request
REQUEST_DELAY = 0.1  # Scryfall asks for 50-100 ms between requests
DRAFTED_DECKS_PATH = "data/processed/drafted_decks.csv"
CUBE_MAINBOARD_PATH = "data/processed/cube_mainboard.csv"
OUTPUT_DIR = "data/cards"
OUTPUT_FILE = os.path.join(OUTPUT_DIR, "scryfall_filtered_cards.json.gz")

SCRYFALL_HEADERS = {
    "User-Agent": "ManaCore/1.0",
    "Accept": "application/json;q=0.9,*/*;q=0.8",
}


# -----------------------
# Helper Functions
# -----------------------
def load_needed_ids() -> set:
    """All Scryfall IDs used in drafted decks or the cube mainboard."""
    ids = set()
    for path in (DRAFTED_DECKS_PATH, CUBE_MAINBOARD_PATH):
        ids |= set(pd.read_csv(path)["scryfallId"].dropna().unique())
    return ids


def load_cached_cards(path: str) -> dict:
    """Existing cards keyed by id, or {} if there is no file yet."""
    if not os.path.exists(path):
        return {}
    with gzip.open(path, "rt", encoding="utf-8") as f:
        return {card["id"]: card for card in json.load(f)}


def fetch_cards(ids: list) -> tuple[list, list]:
    """Fetch cards by id via /cards/collection. Returns (cards, not_found_ids)."""
    cards, not_found = [], []
    with requests.Session() as session:
        session.headers.update(SCRYFALL_HEADERS)
        for i in range(0, len(ids), BATCH_SIZE):
            if i:
                time.sleep(REQUEST_DELAY)
            batch = ids[i:i + BATCH_SIZE]
            response = session.post(
                SCRYFALL_COLLECTION_URL,
                json={"identifiers": [{"id": card_id} for card_id in batch]},
            )
            response.raise_for_status()
            body = response.json()
            cards.extend(body["data"])
            not_found.extend(ident["id"] for ident in body.get("not_found", []))
    return cards, not_found


def save_cards(cards: dict, path: str):
    with gzip.open(path, "wt", encoding="utf-8") as f:
        json.dump(sorted(cards.values(), key=lambda c: c["id"]), f)


# -----------------------
# Main Script
# -----------------------
if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Fetch Scryfall data for cards used in the cube.")
    parser.add_argument("--refresh", action="store_true",
                        help="Re-fetch every card instead of only new ones.")
    args = parser.parse_args()

    os.makedirs(OUTPUT_DIR, exist_ok=True)

    needed_ids = load_needed_ids()
    print(f"Found {len(needed_ids)} unique card IDs.")

    cached = {} if args.refresh else load_cached_cards(OUTPUT_FILE)
    cards = {cid: card for cid, card in cached.items() if cid in needed_ids}
    removed = len(cached) - len(cards)
    missing = sorted(needed_ids - cards.keys())

    if missing:
        print(f"Fetching {len(missing)} card(s) from Scryfall...")
        fetched, not_found = fetch_cards(missing)
        cards.update({card["id"]: card for card in fetched})
        if not_found:
            print(f"WARNING: {len(not_found)} ID(s) not found on Scryfall: {not_found}")

    if missing or removed:
        save_cards(cards, OUTPUT_FILE)
        print(f"Saved {len(cards)} cards to {OUTPUT_FILE} "
              f"({len(missing)} requested, {removed} removed).")
    else:
        print("Card data is up to date. Nothing to fetch.")
