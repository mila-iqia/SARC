"""`sync_cluster_end_times` — the cache scan that repairs the cluster end times.

This is the backfill path: it walks the jobs and prometheus caches backwards to
find the latest entry per cluster, and never moves a field backwards.
"""

from datetime import UTC, datetime

from sqlmodel import Session, select

from sarc.cache import Cache
from sarc.db import sync_cluster_end_times
from sarc.db.cluster import SlurmClusterDB

# Every cluster of the test config with a prometheus URL. The other two
# clusters of the DB, "local" and "raisin_no_prometheus", never appear in the
# prometheus cache, and their names cannot appear in a jobs cache key: the
# scan splits those on "_".
_PROM_CLUSTERS = ["fromage", "gerudo", "hyrule", "mila", "patate", "raisin"]

# A cache entry can only ever be as fresh as its own timestamp, so the
# sacct keys below are read as "data up to here, fetched at that time".
_NEWEST = datetime(2024, 6, 2, tzinfo=UTC)
_MIDDLE = datetime(2024, 6, 1, tzinfo=UTC)
_OLDEST = datetime(2024, 5, 31, tzinfo=UTC)


def _jobs_key(cluster: str, up_to: str) -> str:
    return f"{cluster}_2024-05-01T00:00_{up_to}"


def _fill_jobs_cache() -> None:
    cache = Cache("jobs")
    with cache.create_entry(_NEWEST) as ce:
        ce.add_value(_jobs_key("mila", "2024-06-01T00:00"), b"")
        ce.add_value(_jobs_key("local", "2024-05-20T00:00"), b"")
    with cache.create_entry(_MIDDLE) as ce:
        for cluster in _PROM_CLUSTERS:
            # Includes mila again, with an older end: the scan must keep the
            # newer one.
            ce.add_value(_jobs_key(cluster, "2024-04-01T00:00"), b"")
        # A cluster that is not in the DB at all. Note that the scan splits the
        # key on "_", so only underscore-free cluster names can appear here.
        ce.add_value(_jobs_key("nosuchcluster", "2024-04-01T00:00"), b"")
    with cache.create_entry(_OLDEST) as ce:
        # Nothing is pending by then: this entry is never even opened.
        ce.add_value(_jobs_key("mila", "2024-01-01T00:00"), b"")


def _fill_prometheus_cache() -> None:
    cache = Cache("prometheus")
    with cache.create_entry(_NEWEST) as ce:
        ce.add_value("mila$1$2024-06-01T00:00:00", b"")
        ce.add_value("fromage$2$2024-06-01T00:00:00", b"")
    with cache.create_entry(_MIDDLE) as ce:
        for cluster in _PROM_CLUSTERS:
            ce.add_value(f"{cluster}$3$2024-05-15T00:00:00", b"")
        # A cluster without a prometheus URL, and an unknown one: both ignored.
        ce.add_value("local$4$2024-05-15T00:00:00", b"")
        ce.add_value("nosuchcluster$5$2024-05-15T00:00:00", b"")
    with cache.create_entry(_OLDEST) as ce:
        ce.add_value("mila$6$2024-01-01T00:00:00", b"")


def _end_times(sess: Session) -> dict[str, SlurmClusterDB]:
    sess.expire_all()
    return {c.name: c for c in sess.exec(select(SlurmClusterDB)).all()}


def _start_of(cluster: SlurmClusterDB) -> datetime:
    """What the scan falls back to: the cluster's start date, at midnight UTC."""
    return datetime.combine(cluster.start_date, datetime.min.time(), tzinfo=UTC)


def test_sync_cluster_end_times_from_cache(enabled_cache, empty_read_write_db):
    sess = empty_read_write_db
    clusters = _end_times(sess)
    for cluster in clusters.values():
        cluster.end_time_sacct = None
        cluster.end_time_prometheus = None
    # A prometheus end that is already ahead must not regress...
    clusters["mila"].end_time_prometheus = datetime(2030, 1, 1, tzinfo=UTC)
    # ... and one behind must be brought forward.
    clusters["fromage"].end_time_prometheus = datetime(2020, 1, 1, tzinfo=UTC)
    sess.commit()

    _fill_jobs_cache()
    _fill_prometheus_cache()

    sync_cluster_end_times(sess)
    sess.commit()

    after = _end_times(sess)
    # Jobs: the most recent entry per cluster wins.
    assert after["mila"].end_time_sacct == datetime(2024, 6, 1, tzinfo=UTC)
    assert after["local"].end_time_sacct == datetime(2024, 5, 20, tzinfo=UTC)
    assert after["fromage"].end_time_sacct == datetime(2024, 4, 1, tzinfo=UTC)

    # Prometheus: the fetch time of the entry, not the time in the key.
    assert after["fromage"].end_time_prometheus == _NEWEST
    assert after["gerudo"].end_time_prometheus == _MIDDLE
    # Never moved backwards.
    assert after["mila"].end_time_prometheus == datetime(2030, 1, 1, tzinfo=UTC)
    # A cluster without a prometheus URL has no prometheus entries at all, so
    # it falls back to its start date.
    assert after["local"].end_time_prometheus == _start_of(after["local"])
    assert after["raisin_no_prometheus"].end_time_prometheus == _start_of(
        after["raisin_no_prometheus"]
    )


def test_sync_cluster_end_times_without_cache(disabled_cache, empty_read_write_db):
    """No cache configured: nothing to scan, nothing is touched."""
    sess = empty_read_write_db
    before = {
        name: (c.end_time_sacct, c.end_time_prometheus)
        for name, c in _end_times(sess).items()
    }

    sync_cluster_end_times(sess)

    assert {
        name: (c.end_time_sacct, c.end_time_prometheus)
        for name, c in _end_times(sess).items()
    } == before


def test_sync_cluster_end_times_with_an_empty_cache(enabled_cache, empty_read_write_db):
    sess = empty_read_write_db
    sync_cluster_end_times(sess)
    sess.commit()

    # Every cluster falls back to its start date.
    for cluster in _end_times(sess).values():
        assert cluster.end_time_sacct == _start_of(cluster)
        assert cluster.end_time_prometheus == _start_of(cluster)
