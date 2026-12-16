import services.download_bulk_carddata as dl


class FakeSession:
    """Stands in for requests.Session: answers /cards/collection from a fixed set of known ids."""

    def __init__(self, known_ids):
        self.known_ids = known_ids
        self.headers = {}
        self.batches = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def post(self, url, json):
        ids = [ident["id"] for ident in json["identifiers"]]
        self.batches.append(ids)
        body = {
            "data": [{"id": i, "name": f"card {i}"} for i in ids if i in self.known_ids],
            "not_found": [{"id": i} for i in ids if i not in self.known_ids],
        }
        return FakeResponse(body)


class FakeResponse:
    def __init__(self, body):
        self.body = body

    def raise_for_status(self):
        pass

    def json(self):
        return self.body


def test_fetch_cards_batches_and_reports_not_found(monkeypatch):
    ids = [f"id{i}" for i in range(160)]
    session = FakeSession(known_ids=set(ids) - {"id5"})
    monkeypatch.setattr(dl.requests, "Session", lambda: session)
    monkeypatch.setattr(dl.time, "sleep", lambda s: None)

    cards, not_found = dl.fetch_cards(ids)

    assert [len(b) for b in session.batches] == [75, 75, 10]
    assert len(cards) == 159
    assert not_found == ["id5"]


def test_cards_round_trip_through_cache_file(tmp_path):
    path = str(tmp_path / "cards.json.gz")
    cards = {"b": {"id": "b", "name": "Bolt"}, "a": {"id": "a", "name": "Ancestral"}}
    dl.save_cards(cards, path)
    assert dl.load_cached_cards(path) == cards


def test_missing_cache_file_is_empty(tmp_path):
    assert dl.load_cached_cards(str(tmp_path / "nope.json.gz")) == {}
