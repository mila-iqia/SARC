import logging
from datetime import datetime

from sarc.cache import Cache
from sarc.cli.common import ClusterNames
from sarc.config import UTC, ClusterConfig, config
from sarc.errors import FetchTimeout

logger = logging.getLogger(__name__)


def fetch_slurmconfig(cluster_names: ClusterNames = ()) -> int:
    """Download slurm.conf file for given cluster at current time."""
    cache = Cache(subdirectory="slurm_conf")

    with cache.create_entry(datetime.now(UTC)) as ce:
        for cluster_name in cluster_names:
            try:
                file_content = _download_slurm_conf_file(config.clusters[cluster_name])
                ce.add_value(cluster_name, file_content.encode("utf-8"))
            except FetchTimeout as e:
                logger.error(
                    "Timeout exceeded while fetching slurm.conf on %s: %s ; skipping cluster.",
                    cluster_name,
                    e,
                )
            except Exception as e:
                logger.exception("Skipping cluster %s", cluster_name, exc_info=e)

    return 0


def _download_slurm_conf_file(cluster: ClusterConfig) -> str:
    """Download slurm.conf file for given cluster."""
    cmd = f"cat {cluster.slurm_conf_host_path}"
    return cluster.ssh_run(cmd).stdout
