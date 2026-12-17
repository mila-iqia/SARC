import logging
from datetime import UTC, datetime

from sarc.cache import Cache
from sarc.cli.common import ClusterNames
from sarc.config import config
from sarc.scraping.diskusage import get_diskusage_scraper

logger = logging.getLogger(__name__)


def fetch_diskusage(cluster_names: ClusterNames = ()) -> int:
    """Acquire the diskusage report from the configured clusters."""
    cache = Cache("disk_usage")

    with cache.create_entry(datetime.now(UTC)) as ce:
        for cluster_name in cluster_names:
            logger.info(f"Acquiring {cluster_name} storages report...")

            cluster = config.clusters[cluster_name]
            diskusage_configs = cluster.diskusage
            if diskusage_configs is None:
                continue

            # Process each diskusage configuration
            for diskusage_config in diskusage_configs:
                try:
                    scraper = get_diskusage_scraper(diskusage_config.name)
                except KeyError as ke:
                    logger.exception(
                        "Invalid or absent diskusage scraper name: %s",
                        diskusage_config.name,
                        exc_info=ke,
                    )
                    continue
                try:
                    disk_config = scraper.validate_config(diskusage_config.params)
                except Exception as e:
                    logger.exception(
                        "Could not parse config for: %s",
                        diskusage_config.name,
                        exc_info=e,
                    )
                    continue
                try:
                    data = scraper.get_diskusage_report(
                        cluster.ssh, cluster_name, disk_config
                    )
                except Exception as e:
                    logger.exception(
                        "Could not fetch data for: %s",
                        diskusage_config.name,
                        exc_info=e,
                    )
                    continue
                ce.add_value(key=f"{diskusage_config.name}", value=data)

    return 0
