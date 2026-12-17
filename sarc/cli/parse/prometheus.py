from datetime import UTC, datetime

from sarc.cli.common import SinceParsedDate, UpdateParsedDate
from sarc.scraping.prometheus import parse_prometheus as parse_prometheus_cache


def parse_prometheus(
    since: SinceParsedDate = None, update_parsed_date: UpdateParsedDate = True
) -> int:
    """Parse the Prometheus cache entries into the database."""
    _since = None
    if since is not None:
        _since = datetime.fromisoformat(since).astimezone(UTC)
    parse_prometheus_cache(_since, update_parsed_date)
    return 0
