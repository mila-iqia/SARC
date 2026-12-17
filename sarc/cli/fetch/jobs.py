import logging
from typing import Annotated

from cyclopts import Parameter

from sarc.cli.common import ClusterNames
from sarc.config import config
from sarc.scraping.jobs import fetch_jobs as scrape_jobs

logger = logging.getLogger(__name__)


def fetch_jobs(
    cluster_names: ClusterNames = (),
    intervals: Annotated[
        list[str] | None,
        Parameter(
            name=["--intervals", "-i"],
            consume_multiple=True,
            help=(
                "Acquire jobs in these intervals. "
                "Expected format for each interval: `<date-from>-<date-to>`, "
                "with `<date-from>` and `<date-to>` in format: YYYY-MM-DDTHH:mm "
                "(e.g.: 2020-01-01T17:05-2020-01-01T18:00). "
                "Dates will be interpreted as UTC. "
                "Mutually exclusive with --auto-interval."
            ),
        ),
    ] = None,
    auto_interval: Annotated[
        int | None,
        Parameter(
            name=["--auto-interval", "-a"],
            help=(
                "Acquire jobs every <auto_interval> minutes "
                "since latest scraping date until now. "
                "If <= 0, use only one interval since latest scraping date until now. "
                "Mutually exclusive with --intervals."
            ),
        ),
    ] = None,
    max_intervals: Annotated[
        int | None,
        Parameter(help="Only fetch this many intervals worth of jobs at maximum"),
    ] = None,
) -> int:
    """Acquire the jobs from the configured clusters into the cache."""
    if intervals is not None and auto_interval is not None:
        logger.error(
            "Parameters mutually exclusive: either --intervals or --auto_interval, not both"
        )
        return -1

    clusters_cfg = config.clusters
    assert clusters_cfg is not None

    assert config.cache is not None

    scrape_jobs(
        list(cluster_names),
        clusters_cfg,
        list(intervals) if intervals is not None else None,
        auto_interval,
        max_intervals,
    )
    return 0
