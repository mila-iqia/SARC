import logging
from collections.abc import Sequence
from pathlib import Path
from typing import Annotated

import gifnoc
from cyclopts import Parameter
from sqlmodel import Session

from sarc.alerts.common import CheckStatus, HealthMonitorConfig
from sarc.config import config
from sarc.db.healthcheck import HealthCheckStateDB
from sarc.models.healthcheck_state import HealthCheckState

logger = logging.getLogger(__name__)


def health_run(
    config: Path | None = None,
    check: Annotated[
        Sequence[str] | None,
        Parameter(
            consume_multiple=True,
            help="Names of health checks to run. Mutually exclusive with --all",
        ),
    ] = None,
    all: Annotated[
        bool, Parameter(help="Run all health checks. Mutually exclusive with --check")
    ] = False,
    dry_run: Annotated[
        bool,
        Parameter(
            help="Run checks and log results without persisting state changes to the database"
        ),
    ] = False,
) -> int:
    """Execute health checks.

    This is an alternative to the daemon-based `health check` command,
    designed for environments where long-running processes are costly (e.g., GCP).
    """
    if config is None:
        return _exec(check=check, all=all, dry_run=dry_run)
    with gifnoc.use(config):
        return _exec(check=check, all=all, dry_run=dry_run)


def _exec(*, check: Sequence[str] | None, all: bool, dry_run: bool) -> int:
    hcfg = config.health_monitor

    if hcfg is None:
        logger.error("No health_monitor configuration found")
        return -1

    if not check and not all:
        logger.error("No health checks to run. Use either --all or --check")
        return -1
    if check and all:
        logger.error("Arguments mutually exclusive: --all | --check")
        return -1

    if check:
        check_names = [check_name for check_name in check if check_name in hcfg.checks]
        logger.debug(f"Running {len(check_names)} health checks: {check_names}")
    else:
        check_names = list(hcfg.checks.keys())
        logger.debug(f"Running all {len(check_names)} health checks")

    checks_run = 0
    checks_skipped = 0

    with config.db.session() as sess:
        for name in check_names:
            # Get check state
            state = _get_state(name=name, hcfg=hcfg, sess=sess, dry_run=dry_run)
            assert state is not None
            state_check = state.check

            # Skip inactive checks
            if not state_check.active:
                logger.debug(f"Skipping '{name}': inactive")
                checks_skipped += 1
                continue

            # Check dependencies
            deps_ok = True
            for dep in state_check.depends:
                dep_state = HealthCheckStateDB.get_state(sess, dep)
                if (
                    dep_state is None
                    or dep_state.last_result is None
                    or dep_state.last_result.status != CheckStatus.OK
                ):
                    logger.warning(f"Skipping '{name}': dependency '{dep}' not OK")
                    deps_ok = False
                    break

            if not deps_ok:
                checks_skipped += 1
                continue

            # Execute the check
            logger.debug(f"Running check: '{name}'")
            result = state_check.wrapped_check()
            checks_run += 1
            # Log the result
            message = result.log_result()
            # Update DB state
            state.last_result = result
            state.last_message = message
            if not dry_run:
                sess.merge(state)
                sess.commit()

    logger.info(f"Check complete: {checks_run} checks run, {checks_skipped} skipped")
    return 0


def _get_state(
    name: str, hcfg: HealthMonitorConfig, sess: Session, dry_run: bool = False
) -> HealthCheckStateDB | None:
    """
    Get health check state, or None if not found.

    NB: If config check exists, a state will be created in database if not exists,
    and state check will be set with config check. Skipped when `dry_run` is True.
    """
    check = hcfg.checks.get(name, None)
    db_state = HealthCheckStateDB.get_state(sess, name)
    if dry_run and db_state is not None:
        # Detach it: the caller stores the run's results on the state, and a
        # session-attached instance gets autoflushed by the next query, which
        # would write to the database despite the dry run.
        sess.expunge(db_state)
    if check:
        if db_state:
            # Check parameters from config file have priority
            db_state.check = check
            if not dry_run:
                sess.merge(db_state)
        elif dry_run:
            db_state = HealthCheckStateDB.from_state(HealthCheckState(check=check))
        else:
            db_state = HealthCheckStateDB.get_or_create(
                sess, HealthCheckState(check=check)
            )
        if not dry_run:
            sess.commit()
    return db_state
