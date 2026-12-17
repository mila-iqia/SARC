import logging
from datetime import UTC, datetime
from typing import Annotated

from cyclopts import Parameter

from sarc.cli.common import ClusterNames
from sarc.config import config
from sarc.scraping.prometheus import fetch_prometheus as scrape_prometheus
from sarc.traces import using_trace

logger = logging.getLogger(__name__)


def fetch_prometheus(
    cluster_names: ClusterNames = (),
    after: Annotated[
        str | None, Parameter(help="Only fetch data for jobs after this date")
    ] = None,
    max_jobs: Annotated[
        int | None, Parameter(help="Max number of jobs to fetch")
    ] = None,
) -> int:
    """Acquire Prometheus metrics for the jobs of the configured clusters."""
    after_ts = None
    if after is not None:
        after_ts = datetime.fromisoformat(after).astimezone(UTC)

    clusters_configs = config.clusters

    for cluster_name in cluster_names:
        cluster = clusters_configs[cluster_name]
        if not cluster.prometheus_url:
            logger.error(
                f"No prometheus URL for cluster: {cluster_name}, cannot get Prometheus metrics."
            )
            continue
        try:
            with using_trace(
                "FetchPrometheus", "fetch_prometheus_metrics", exception_types=()
            ) as span:
                span.set_attribute("cluster_name", cluster_name)
                logger.info(
                    f"Acquire Prometheus metrics on {cluster_name} for jobs after {after_ts}"
                )
                with config.db.session() as sess:
                    scrape_prometheus(sess, cluster, after_ts, max_jobs)

        except Exception as e:
            logger.error(
                f"Error while acquiring Prometheus metrics on {cluster_name}: "
                f"{type(e).__name__}: {e} ; skipping cluster."
            )
            # Continue to next cluster.
            continue
    return 0
