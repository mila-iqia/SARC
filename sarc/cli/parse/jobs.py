from datetime import datetime

from sqlmodel import Session

from sarc.cache import UTC
from sarc.cli.common import SinceParsedDate, UpdateParsedDate
from sarc.config import config
from sarc.patch import declare_patch
from sarc.scraping.jobs import parse_jobs as parse_jobs_cache


@declare_patch
def patch_jobs(sess: Session) -> None:
    pass


def parse_jobs(
    since: SinceParsedDate = None, update_parsed_date: UpdateParsedDate = True
) -> int:
    """Parse the jobs cache entries into the database."""
    clusters_cfg = config.clusters
    assert clusters_cfg is not None
    _since = None
    if since is not None:
        _since = datetime.fromisoformat(since).astimezone(UTC)
    parse_jobs_cache(clusters_cfg, _since, update_parsed_date)
    # Reapply the manual corrections the cache contradicts
    with config.db.session() as sess:
        patch_jobs(sess)
        sess.commit()
    return 0
