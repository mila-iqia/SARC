import logging
from datetime import UTC, datetime

from sarc.cache import Cache
from sarc.cli.common import SinceParsedDate, UpdateParsedDate
from sarc.config import config
from sarc.db.runstate import get_parsed_date, set_parsed_date
from sarc.scraping.users import parse_ce, update_user

logger = logging.getLogger(__name__)


def parse_users(
    since: SinceParsedDate = None, update_parsed_date: UpdateParsedDate = True
) -> int:
    """Parse the users cache entries into the database."""
    cache = Cache(subdirectory="users")
    _since = None
    if since is not None:
        _since = datetime.fromisoformat(since).astimezone(UTC)

    with config.db.session() as sess:
        if _since is None:
            _since = get_parsed_date(sess, "users")
            if _since is None:
                _since = cache.oldest_year()

        for ce in cache.read_from(from_time=_since):
            for um in parse_ce(ce):
                update_user(sess, um)
                sess.flush()
            if update_parsed_date:
                logger.info(f"Set parsed_dates for users to {ce.get_entry_datetime()}.")
                set_parsed_date(sess, "users", ce.get_entry_datetime())
                sess.flush()
            sess.commit()

    return 0
