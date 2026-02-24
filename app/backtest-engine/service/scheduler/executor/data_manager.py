"""DataManagerActor — Object Store data caching for Ray workers.

A singleton Ray actor that loads Parquet data once and stores the
resulting DataFrame in the Ray Object Store via ``ray.put()``.
Subsequent requests for the same (codes, start_date, end_date) key
return the cached ``ObjectRef``, enabling zero-copy reads on workers
co-located on the same node.

The actor is created with ``num_cpus=0`` because it performs pure I/O
and should not block compute slots.
"""

import logging
import time

import ray

logger = logging.getLogger(__name__)


@ray.remote(num_cpus=0)
class DataManagerActor:
    """Caches loaded DataFrames in the Ray Object Store.

    Args:
        data_dir: Path to the directory containing ``{code}.parquet`` files.
        ttl_seconds: Time-to-live for cache entries (seconds).
        max_entries: Maximum number of cached entries (LRU eviction).
    """

    def __init__(
        self,
        data_dir: str = "../../data/parquet",
        ttl_seconds: int = 3600,
        max_entries: int = 50,
    ) -> None:
        self._data_dir = data_dir
        self._ttl_seconds = ttl_seconds
        self._max_entries = max_entries

        # Cache: key → (ObjectRef, timestamp, access_time)
        self._cache: dict[tuple, tuple] = {}

        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        )

    def get_or_load(
        self,
        codes: list[str],
        start_date: str,
        end_date: str,
    ) -> object:
        """Return an ObjectRef for the requested data.

        On cache hit, returns the existing ObjectRef immediately.
        On cache miss, loads from Parquet, puts into the Object Store,
        and caches the reference.

        Args:
            codes: Stock code list.
            start_date: Inclusive start date (YYYY-MM-DD).
            end_date: Inclusive end date (YYYY-MM-DD).

        Returns:
            A ``ray.ObjectRef`` pointing to the loaded DataFrame.
        """
        key = self._make_key(codes, start_date, end_date)
        now = time.time()

        # Check cache.
        if key in self._cache:
            ref, created_at, _ = self._cache[key]
            if now - created_at < self._ttl_seconds:
                # Update access time for LRU.
                self._cache[key] = (ref, created_at, now)
                logger.debug("Cache hit for key %s", key)
                return ref
            else:
                # TTL expired.
                logger.debug("Cache expired for key %s", key)
                del self._cache[key]

        # Evict LRU if at capacity.
        self._evict_if_full()

        # Load from disk.
        from backtest_engine.service.engine.data_loader import load_parquet

        logger.info(
            "Loading data for codes=%s, range=%s~%s",
            codes, start_date, end_date,
        )
        df = load_parquet(codes, start_date, end_date, self._data_dir)

        # Put into Object Store.
        obj_ref = ray.put(df)
        self._cache[key] = (obj_ref, now, now)

        logger.info(
            "Cached data: %d rows, key=%s (entries=%d/%d)",
            len(df), key, len(self._cache), self._max_entries,
        )
        return obj_ref

    def evict(self, codes: list[str], start_date: str, end_date: str) -> bool:
        """Manually evict a specific cache entry.

        Returns:
            True if the entry was found and removed, False otherwise.
        """
        key = self._make_key(codes, start_date, end_date)
        if key in self._cache:
            del self._cache[key]
            logger.info("Evicted cache entry: %s", key)
            return True
        return False

    def clear_cache(self) -> int:
        """Remove all cache entries.

        Returns:
            Number of entries cleared.
        """
        count = len(self._cache)
        self._cache.clear()
        logger.info("Cleared %d cache entries", count)
        return count

    def cache_stats(self) -> dict:
        """Return cache statistics.

        Returns:
            Dict with ``entries``, ``max_entries``, and ``ttl_seconds``.
        """
        return {
            "entries": len(self._cache),
            "max_entries": self._max_entries,
            "ttl_seconds": self._ttl_seconds,
        }

    # -- Internal helpers --------------------------------------------------

    @staticmethod
    def _make_key(
        codes: list[str], start_date: str, end_date: str
    ) -> tuple:
        """Build a hashable cache key."""
        return (frozenset(codes), start_date, end_date)

    def _evict_if_full(self) -> None:
        """Evict the least-recently-accessed entry if at capacity."""
        while len(self._cache) >= self._max_entries:
            # Find the entry with the oldest access time.
            oldest_key = min(
                self._cache,
                key=lambda k: self._cache[k][2],  # access_time
            )
            del self._cache[oldest_key]
            logger.debug("LRU evicted cache entry: %s", oldest_key)
