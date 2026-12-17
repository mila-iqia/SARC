from sarc.config import config
from sarc.scraping.users import fetch_users as scrape_users


def fetch_users() -> int:
    """Acquire the users from the configured scrapers into the cache."""
    users_cfg = config.users
    assert users_cfg is not None

    scrape_users(list(users_cfg.scrapers.items()))
    return 0
