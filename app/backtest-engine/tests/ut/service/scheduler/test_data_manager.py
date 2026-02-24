"""Unit tests for DataManagerActor.

All Ray imports are mocked so these tests run without a Ray installation.
Tests the underlying logic of the actor class directly (not via Ray).
"""

import time
from unittest.mock import MagicMock, patch

import pytest

# ---------------------------------------------------------------------------
# Module-level patch: mock `ray` before DataManagerActor is imported.
# ---------------------------------------------------------------------------

import sys
import types

# Get or create the fake ray module (may already exist from other test files).
if "ray" in sys.modules:
    _fake_ray = sys.modules["ray"]
else:
    _fake_ray = types.ModuleType("ray")
    sys.modules["ray"] = _fake_ray

# Ensure all required attributes are present.
if not hasattr(_fake_ray, "remote") or not callable(getattr(_fake_ray, "remote", None)):
    _fake_ray.remote = lambda *a, **kw: (lambda cls: cls)
# Use a counter to produce unique refs from ray.put().
_put_counter = [0]

def _unique_put(df):
    _put_counter[0] += 1
    return MagicMock(name=f"ref_{_put_counter[0]}")

_fake_ray.put = MagicMock(side_effect=_unique_put)

# Remove any stub that earlier test files may have installed so we import
# the *real* DataManagerActor class (which @ray.remote is a no-op on).
_dm_mod_key = "backtest_engine.service.scheduler.executor.data_manager"
sys.modules.pop(_dm_mod_key, None)

from backtest_engine.service.scheduler.executor.data_manager import (  # noqa: E402
    DataManagerActor,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

_FAKE_DF = MagicMock(name="DataFrame")
_FAKE_DF.__len__ = MagicMock(return_value=100)


@pytest.fixture(autouse=True)
def _restore_ray_put():
    """Ensure ray.put returns unique refs for every call in this module.

    Other test modules may overwrite _fake_ray.put at module level, so we
    restore it before each test.
    """
    _fake_ray.put = MagicMock(side_effect=_unique_put)
    yield


def _make_manager(ttl: int = 3600, max_entries: int = 50) -> DataManagerActor:
    return DataManagerActor(
        data_dir="/fake/data",
        ttl_seconds=ttl,
        max_entries=max_entries,
    )


# ---------------------------------------------------------------------------
# Cache hit / miss
# ---------------------------------------------------------------------------


class TestCacheHitMiss:
    def test_cache_miss_loads_and_caches(self):
        dm = _make_manager()
        _fake_ray.put.reset_mock()

        with patch(
            "backtest_engine.service.engine.data_loader.load_parquet",
            return_value=_FAKE_DF,
        ):
            ref1 = dm.get_or_load(["600519"], "2020-01-01", "2020-12-31")

        assert ref1 is not None
        _fake_ray.put.assert_called_once_with(_FAKE_DF)

    def test_cache_hit_returns_same_ref(self):
        dm = _make_manager()
        _fake_ray.put.reset_mock()

        with patch(
            "backtest_engine.service.engine.data_loader.load_parquet",
            return_value=_FAKE_DF,
        ):
            ref1 = dm.get_or_load(["600519"], "2020-01-01", "2020-12-31")
            ref2 = dm.get_or_load(["600519"], "2020-01-01", "2020-12-31")

        assert ref1 is ref2
        # load_parquet should only be called once (cache hit on second call).
        assert _fake_ray.put.call_count == 1

    def test_different_keys_produce_different_refs(self):
        dm = _make_manager()
        _fake_ray.put.reset_mock()

        with patch(
            "backtest_engine.service.engine.data_loader.load_parquet",
            return_value=_FAKE_DF,
        ):
            ref1 = dm.get_or_load(["600519"], "2020-01-01", "2020-12-31")
            ref2 = dm.get_or_load(["000858"], "2020-01-01", "2020-12-31")

        assert _fake_ray.put.call_count == 2

    def test_code_order_irrelevant(self):
        """frozenset makes (A,B) and (B,A) the same key."""
        dm = _make_manager()
        _fake_ray.put.reset_mock()

        with patch(
            "backtest_engine.service.engine.data_loader.load_parquet",
            return_value=_FAKE_DF,
        ):
            ref1 = dm.get_or_load(["A", "B"], "2020-01-01", "2020-12-31")
            ref2 = dm.get_or_load(["B", "A"], "2020-01-01", "2020-12-31")

        assert ref1 is ref2
        assert _fake_ray.put.call_count == 1


# ---------------------------------------------------------------------------
# TTL expiration
# ---------------------------------------------------------------------------


class TestTTL:
    def test_expired_entry_is_reloaded(self):
        dm = _make_manager(ttl=1)  # 1 second TTL
        _fake_ray.put.reset_mock()

        with patch(
            "backtest_engine.service.engine.data_loader.load_parquet",
            return_value=_FAKE_DF,
        ):
            ref1 = dm.get_or_load(["600519"], "2020-01-01", "2020-12-31")

            # Manually expire the entry.
            key = dm._make_key(["600519"], "2020-01-01", "2020-12-31")
            old_ref, _, access = dm._cache[key]
            dm._cache[key] = (old_ref, time.time() - 10, access)  # created 10s ago

            ref2 = dm.get_or_load(["600519"], "2020-01-01", "2020-12-31")

        assert ref1 is not ref2
        assert _fake_ray.put.call_count == 2


# ---------------------------------------------------------------------------
# LRU eviction
# ---------------------------------------------------------------------------


class TestLRU:
    def test_evicts_oldest_when_full(self):
        dm = _make_manager(max_entries=2)
        _fake_ray.put.reset_mock()

        with patch(
            "backtest_engine.service.engine.data_loader.load_parquet",
            return_value=_FAKE_DF,
        ):
            dm.get_or_load(["A"], "2020-01-01", "2020-12-31")
            dm.get_or_load(["B"], "2020-01-01", "2020-12-31")
            # This should evict the oldest (A).
            dm.get_or_load(["C"], "2020-01-01", "2020-12-31")

        stats = dm.cache_stats()
        assert stats["entries"] == 2

        # A should have been evicted.
        key_a = dm._make_key(["A"], "2020-01-01", "2020-12-31")
        assert key_a not in dm._cache

    def test_access_updates_lru_order(self):
        dm = _make_manager(max_entries=2)
        _fake_ray.put.reset_mock()

        with patch(
            "backtest_engine.service.engine.data_loader.load_parquet",
            return_value=_FAKE_DF,
        ):
            dm.get_or_load(["A"], "2020-01-01", "2020-12-31")
            dm.get_or_load(["B"], "2020-01-01", "2020-12-31")
            # Touch A to make it recent.
            dm.get_or_load(["A"], "2020-01-01", "2020-12-31")
            # Now add C — B should be evicted (oldest access).
            dm.get_or_load(["C"], "2020-01-01", "2020-12-31")

        key_a = dm._make_key(["A"], "2020-01-01", "2020-12-31")
        key_b = dm._make_key(["B"], "2020-01-01", "2020-12-31")
        assert key_a in dm._cache
        assert key_b not in dm._cache


# ---------------------------------------------------------------------------
# evict / clear_cache / cache_stats
# ---------------------------------------------------------------------------


class TestManagement:
    def test_evict_existing_key(self):
        dm = _make_manager()
        with patch(
            "backtest_engine.service.engine.data_loader.load_parquet",
            return_value=_FAKE_DF,
        ):
            dm.get_or_load(["600519"], "2020-01-01", "2020-12-31")

        result = dm.evict(["600519"], "2020-01-01", "2020-12-31")
        assert result is True
        assert dm.cache_stats()["entries"] == 0

    def test_evict_nonexistent_key(self):
        dm = _make_manager()
        result = dm.evict(["XXXXX"], "2020-01-01", "2020-12-31")
        assert result is False

    def test_clear_cache(self):
        dm = _make_manager()
        with patch(
            "backtest_engine.service.engine.data_loader.load_parquet",
            return_value=_FAKE_DF,
        ):
            dm.get_or_load(["A"], "2020-01-01", "2020-12-31")
            dm.get_or_load(["B"], "2020-01-01", "2020-12-31")

        count = dm.clear_cache()
        assert count == 2
        assert dm.cache_stats()["entries"] == 0

    def test_cache_stats(self):
        dm = _make_manager(ttl=999, max_entries=42)
        stats = dm.cache_stats()
        assert stats["entries"] == 0
        assert stats["max_entries"] == 42
        assert stats["ttl_seconds"] == 999
