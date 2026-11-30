"""Faithful async in-memory test doubles for MongoDB (Motor) and Redis."""

from __future__ import annotations

import asyncio
import copy
import time
from datetime import datetime
from typing import Any

from bson import ObjectId
from pymongo import DESCENDING, ReturnDocument
from pymongo.errors import DuplicateKeyError
from redis.exceptions import ConnectionError as RedisConnectionError


def _get_nested(doc: dict[str, Any], dotted_key: str) -> Any:
    curr: Any = doc
    for part in dotted_key.split("."):
        if not isinstance(curr, dict) or part not in curr:
            return _MISSING
        curr = curr[part]
    return curr


def _set_nested(doc: dict[str, Any], dotted_key: str, value: Any) -> None:
    parts = dotted_key.split(".")
    curr = doc
    for part in parts[:-1]:
        if part not in curr or not isinstance(curr[part], dict):
            curr[part] = {}
        curr = curr[part]
    curr[parts[-1]] = copy.deepcopy(value)


def _inc_nested(doc: dict[str, Any], dotted_key: str, delta: int | float) -> None:
    current = _get_nested(doc, dotted_key)
    if current is _MISSING:
        _set_nested(doc, dotted_key, delta)
    else:
        _set_nested(doc, dotted_key, current + delta)


class _MissingType:
    pass


_MISSING = _MissingType()


def _matches_filter(doc: dict[str, Any], flt: dict[str, Any]) -> bool:
    for key, expected in flt.items():
        if key == "$or":
            if not any(_matches_filter(doc, branch) for branch in expected):
                return False
            continue
        actual = _get_nested(doc, key)
        if isinstance(expected, dict):
            for op, val in expected.items():
                if op == "$in":
                    if actual is _MISSING or actual not in val:
                        return False
                elif op == "$nin":
                    if actual is not _MISSING and actual in val:
                        return False
                elif op == "$lt":
                    if actual is _MISSING or actual is None or not (actual < val):
                        return False
                elif op == "$type":
                    if val == "string" and not isinstance(actual, str):
                        return False
                else:
                    raise NotImplementedError(f"Unsupported filter operator: {op}")
        else:
            if actual is _MISSING or actual != expected:
                return False
    return True


def _apply_projection(doc: dict[str, Any], projection: dict[str, int] | None) -> dict[str, Any]:
    copied = copy.deepcopy(doc)
    if not projection:
        return copied
    result: dict[str, Any] = {}
    if projection.get("_id", 1) != 0 and "_id" in copied:
        result["_id"] = copied["_id"]
    for key, include in projection.items():
        if key == "_id" or not include:
            continue
        if key in copied:
            result[key] = copied[key]
    return result


class _InsertOneResult:
    def __init__(self, inserted_id: ObjectId) -> None:
        self.inserted_id = inserted_id


class FakeCursor:
    def __init__(self, docs: list[dict[str, Any]]) -> None:
        self._docs = docs
        self._sort_spec: list[tuple[str, int]] = []
        self._skip = 0
        self._limit: int | None = None

    def sort(self, spec: list[tuple[str, int]]) -> "FakeCursor":
        self._sort_spec = list(spec)
        return self

    def skip(self, count: int) -> "FakeCursor":
        self._skip = count
        return self

    def limit(self, count: int) -> "FakeCursor":
        self._limit = count
        return self

    async def to_list(self, length: int | None = None) -> list[dict[str, Any]]:
        docs = list(self._docs)
        for field, direction in reversed(self._sort_spec):
            docs.sort(
                key=lambda d: d.get(field),
                reverse=(direction == DESCENDING),
            )
        docs = docs[self._skip :]
        cap = self._limit if self._limit is not None else length
        if cap is not None:
            docs = docs[:cap]
        return [copy.deepcopy(d) for d in docs]


class FakeCollection:
    """In-memory MongoDB collection enforcing atomic single-doc locking and unique partial index."""

    def __init__(self) -> None:
        self._docs: list[dict[str, Any]] = []
        self._lock = asyncio.Lock()
        self.indexes: list[Any] = []

    async def create_indexes(self, indexes: list[Any]) -> list[str]:
        self.indexes = list(indexes)
        return [idx.document["name"] for idx in indexes]

    def _check_unique_constraints(
        self, candidate: dict[str, Any], exclude_id: ObjectId | None = None
    ) -> None:
        ref = candidate.get("client_doc_ref")
        if isinstance(ref, str):
            for existing in self._docs:
                if exclude_id is not None and existing["_id"] == exclude_id:
                    continue
                if existing.get("client_doc_ref") == ref:
                    raise DuplicateKeyError(f"E11000 duplicate key error on client_doc_ref: {ref}")

    async def insert_one(self, doc: dict[str, Any]) -> _InsertOneResult:
        async with self._lock:
            to_insert = copy.deepcopy(doc)
            to_insert.setdefault("_id", ObjectId())
            self._check_unique_constraints(to_insert)
            self._docs.append(to_insert)
            return _InsertOneResult(to_insert["_id"])

    async def find_one(
        self, flt: dict[str, Any], projection: dict[str, int] | None = None
    ) -> dict[str, Any] | None:
        async with self._lock:
            for doc in self._docs:
                if _matches_filter(doc, flt):
                    return _apply_projection(doc, projection)
            return None

    async def count_documents(self, flt: dict[str, Any]) -> int:
        async with self._lock:
            return sum(1 for doc in self._docs if _matches_filter(doc, flt))

    def find(self, flt: dict[str, Any]) -> FakeCursor:
        matched = [copy.deepcopy(doc) for doc in self._docs if _matches_filter(doc, flt)]
        return FakeCursor(matched)

    async def find_one_and_update(
        self,
        flt: dict[str, Any],
        update: dict[str, Any],
        *,
        return_document: ReturnDocument = ReturnDocument.BEFORE,
    ) -> dict[str, Any] | None:
        async with self._lock:
            for idx, doc in enumerate(self._docs):
                if _matches_filter(doc, flt):
                    before = copy.deepcopy(doc)
                    updated = copy.deepcopy(doc)
                    for k, v in update.get("$set", {}).items():
                        _set_nested(updated, k, v)
                    for k, v in update.get("$inc", {}).items():
                        _inc_nested(updated, k, v)
                    self._check_unique_constraints(updated, exclude_id=updated["_id"])
                    self._docs[idx] = updated
                    return copy.deepcopy(
                        updated if return_document == ReturnDocument.AFTER else before
                    )
            return None

    async def update_many(self, flt: dict[str, Any], update: dict[str, Any]) -> int:
        async with self._lock:
            count = 0
            for idx, doc in enumerate(self._docs):
                if _matches_filter(doc, flt):
                    updated = copy.deepcopy(doc)
                    for k, v in update.get("$set", {}).items():
                        _set_nested(updated, k, v)
                    self._docs[idx] = updated
                    count += 1
            return count


class FakeMongoManager:
    def __init__(self) -> None:
        self.documents = FakeCollection()
        self.fail_ping = False

    async def ensure_indexes(self) -> None:
        from app.db.mongo import build_document_indexes

        await self.documents.create_indexes(build_document_indexes())

    async def ping(self) -> bool:
        if self.fail_ping:
            raise RuntimeError("Simulated MongoDB outage")
        return True

    async def close(self) -> None:
        return None


class FakeRedisClient:
    """In-memory async Redis double supporting get, set with TTL, eval rate scripts, and outage mode."""

    def __init__(self) -> None:
        self._store: dict[str, tuple[str, float | None]] = {}
        self._lock = asyncio.Lock()
        self.fail_commands = False

    def _evict_if_expired(self, key: str) -> None:
        entry = self._store.get(key)
        if entry is not None and entry[1] is not None and time.monotonic() >= entry[1]:
            del self._store[key]

    async def ping(self) -> bool:
        if self.fail_commands:
            raise RedisConnectionError("Simulated Redis outage")
        return True

    async def get(self, key: str) -> str | None:
        if self.fail_commands:
            raise RedisConnectionError("Simulated Redis outage")
        async with self._lock:
            self._evict_if_expired(key)
            entry = self._store.get(key)
            return entry[0] if entry is not None else None

    async def set(self, key: str, value: str, ex: int | None = None) -> bool:
        if self.fail_commands:
            raise RedisConnectionError("Simulated Redis outage")
        async with self._lock:
            expires_at = (time.monotonic() + ex) if ex is not None else None
            self._store[key] = (value, expires_at)
            return True

    async def eval(self, script: str, numkeys: int, *keys_and_args: str) -> int:
        if self.fail_commands:
            raise RedisConnectionError("Simulated Redis outage")
        assert numkeys == 1
        key = keys_and_args[0]
        args = keys_and_args[1:]

        async with self._lock:
            self._evict_if_expired(key)
            current = int(self._store[key][0]) if key in self._store else 0
            if "INCR" in script:
                max_active = int(args[0])
                ttl = int(args[1])
                if current >= max_active:
                    return -1
                nxt = current + 1
                self._store[key] = (str(nxt), time.monotonic() + ttl)
                return nxt
            if "DECR" in script:
                ttl = int(args[0])
                if current <= 0:
                    self._store.pop(key, None)
                    return 0
                nxt = current - 1
                if nxt <= 0:
                    self._store.pop(key, None)
                    return 0
                self._store[key] = (str(nxt), time.monotonic() + ttl)
                return nxt
            raise NotImplementedError("Unsupported Lua script in FakeRedisClient")

    async def aclose(self) -> None:
        return None


class FakeRedisManager:
    def __init__(self) -> None:
        self.client = FakeRedisClient()

    async def ping(self) -> bool:
        return await self.client.ping()

    async def close(self) -> None:
        await self.client.aclose()
