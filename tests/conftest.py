"""Fake Firestore client: just enough of the firebase_admin surface that
Database uses (collections/documents/stream/where/batch/transactions/
Increment), in-memory, so tests need no Firebase credentials.
"""
import copy
import itertools
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))


def _is_increment(value):
    return type(value).__name__ == "Increment" and hasattr(value, "_value")


def _merge_into(target, updates):
    for key, value in updates.items():
        if _is_increment(value):
            target[key] = target.get(key, 0) + value._value
        elif isinstance(value, dict):
            node = target.get(key)
            if not isinstance(node, dict):
                node = target[key] = {}
            _merge_into(node, value)
        else:
            target[key] = copy.deepcopy(value)
    return target


class FakeSnapshot:
    def __init__(self, ref, data):
        self.reference = ref
        self.id = ref.id
        self._data = copy.deepcopy(data) if data is not None else None

    @property
    def exists(self):
        return self._data is not None

    def to_dict(self):
        return copy.deepcopy(self._data)


class FakeDocRef:
    def __init__(self, client, collection, doc_id):
        self.client = client
        self.collection_name = collection
        self.id = str(doc_id)

    @property
    def _store(self):
        return self.client.data.setdefault(self.collection_name, {})

    def get(self, transaction=None):
        # doc_reads counts single-doc reads separately from `reads`
        # (stream calls) so perf tests can assert per-civ read counts.
        self.client.doc_reads += 1
        return FakeSnapshot(self, self._store.get(self.id))

    def set(self, data, merge=False):
        if merge and self.id in self._store:
            _merge_into(self._store[self.id], data)
        else:
            self._store[self.id] = _merge_into({}, data)
        self.client.writes += 1

    def update(self, data):
        if self.id not in self._store:
            raise KeyError(f"No document to update: {self.collection_name}/{self.id}")
        # support dotted keys like "union.name"
        for key, value in data.items():
            if "." in key:
                head, rest = key.split(".", 1)
                node = self._store[self.id].setdefault(head, {})
                _merge_into(node, {rest: value})
            else:
                _merge_into(self._store[self.id], {key: value})
        self.client.writes += 1

    def delete(self):
        self._store.pop(self.id, None)
        self.client.writes += 1

    def collection(self, name):
        return FakeCollectionRef(
            self.client, f"{self.collection_name}/{self.id}/{name}")


class FakeQuery:
    def __init__(self, client, collection, filters=(), limit_n=None,
                 order=None):
        self.client = client
        self.collection_name = collection
        self.filters = filters
        self.limit_n = limit_n
        self.order = order  # (field, descending)

    def where(self, field, op, value):
        return FakeQuery(self.client, self.collection_name,
                         self.filters + ((field, op, value),), self.limit_n,
                         self.order)

    def limit(self, n):
        return FakeQuery(self.client, self.collection_name, self.filters, n,
                         self.order)

    def order_by(self, field, direction=None):
        descending = str(direction).upper().endswith("DESCENDING")
        return FakeQuery(self.client, self.collection_name, self.filters,
                         self.limit_n, (field, descending))

    def stream(self):
        self.client.reads += 1
        docs = []
        store = self.client.data.get(self.collection_name, {})
        for doc_id, data in list(store.items()):
            ok = True
            for field, op, value in self.filters:
                actual = data.get(field)
                if op == "==" and actual != value:
                    ok = False
                elif op == "array_contains" and value not in (actual or []):
                    ok = False
                elif op in (">=", "<=", ">", "<"):
                    if actual is None:
                        ok = False
                    elif op == ">=" and not actual >= value:
                        ok = False
                    elif op == "<=" and not actual <= value:
                        ok = False
                    elif op == ">" and not actual > value:
                        ok = False
                    elif op == "<" and not actual < value:
                        ok = False
            if ok:
                ref = FakeDocRef(self.client, self.collection_name, doc_id)
                docs.append(FakeSnapshot(ref, data))
        if self.order is not None:
            field, descending = self.order
            docs.sort(key=lambda d: str((d.to_dict() or {}).get(field) or ""),
                      reverse=descending)
        if self.limit_n is not None:
            docs = docs[:self.limit_n]
        self.client.stream_docs += len(docs)
        return iter(docs)


class FakeCollectionRef(FakeQuery):
    def document(self, doc_id=None):
        if doc_id is None:
            doc_id = f"auto{next(self.client._ids)}"
        return FakeDocRef(self.client, self.collection_name, doc_id)

    def add(self, data):
        ref = self.document()
        ref.set(data)
        return None, ref


class FakeBatch:
    def __init__(self, client):
        self.client = client
        self.ops = []

    def set(self, ref, data, merge=False):
        self.ops.append(lambda: ref.set(data, merge=merge))

    def update(self, ref, data):
        self.ops.append(lambda: ref.update(data))

    def delete(self, ref):
        self.ops.append(lambda: ref.delete())

    def commit(self):
        for op in self.ops:
            op()
        self.ops.clear()


class FakeTransaction:
    """Applies writes immediately; sequential tests still verify the
    claim-once / balance-check logic that runs inside the transaction."""

    def set(self, ref, data, merge=False):
        ref.set(data, merge=merge)

    def update(self, ref, data):
        ref.update(data)

    def delete(self, ref):
        ref.delete()


class FakeFirestoreClient:
    def __init__(self):
        self.data = {}
        self.reads = 0       # stream() calls
        self.doc_reads = 0   # single-doc get() calls
        self.stream_docs = 0  # documents returned by streams
        self.writes = 0
        self._ids = itertools.count(1)

    def collection(self, name):
        return FakeCollectionRef(self, name)

    def batch(self):
        return FakeBatch(self)

    def run_transaction(self, fn):
        return fn(FakeTransaction())

    # test helper
    def seed(self, collection, doc_id, data):
        self.data.setdefault(collection, {})[str(doc_id)] = copy.deepcopy(data)


@pytest.fixture
def fake_client():
    return FakeFirestoreClient()


@pytest.fixture
def db(fake_client):
    from bot.database import Database
    return Database(client=fake_client, cache_ttl=12)
