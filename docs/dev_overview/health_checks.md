# Writing a health check

A health check is a Python class that looks for a problem in SARC's data. The
[Health checks](../admin_docs/health_checks.md) page explains how to run and
configure the checks. It also describes the existing checks.

To write a new check:

1. Create a module in `sarc/alerts/usage_alerts/`. In it, write a dataclass
   that inherits from `HealthCheck` (`sarc/alerts/common.py`). The fields of
   the class are the parameters of the check. Each field must have a default
   value: Python requires it, because the last fields of `HealthCheck` have
   default values. For a required parameter, use an empty default value, and
   make `check()` fail when the value is empty, like `gpu_type` in
   `NodeGpuUsageCheck`.
2. Write the `check()` method. For each problem found, log an alert with
   `logger.error`, and name the cluster or the object concerned. At the end,
   return `self.fail()` if a problem was found, `self.ok()` otherwise. If
   `check()` raises an exception, the result is ERROR, and the traceback is
   saved.
3. Import `sarc.config` inside `check()`, not at the top of the module.
   Loading the config imports the check classes: if a check module imported
   `sarc.config` at the top, the two imports would loop.
4. Add the check to the config, with its `$class` and `active: true` (see the
   Configuration section of the [Health checks](../admin_docs/health_checks.md)
   page). The code needs no other change: there is no list of checks to
   update.
5. Test the check. Add it to `tests/functional/usage_alerts/health-test.yaml`.
   Then write a test in the same folder that runs it with
   `cli_main(["health", "run", "--check", name])` and verifies the alerts
   logged. `test_harmonized_gpu_types.py` is an example.
6. Describe the check on the [Health checks](../admin_docs/health_checks.md) page.

Example of a check:

```python
import logging
from dataclasses import dataclass

from sqlmodel import col, func, select

from sarc.alerts.common import CheckResult, HealthCheck
from sarc.db.users import UserDB

logger = logging.getLogger(__name__)


@dataclass
class UserCountCheck(HealthCheck):
    """Fails when the users table holds fewer than `minimum` users."""

    minimum: int = 1

    def check(self) -> CheckResult:
        from sarc.config import config

        with config.db.session() as sess:
            count = sess.exec(select(func.count(col(UserDB.id)))).one()
        if count < self.minimum:
            logger.error(f"{count} users in database, minimum required: {self.minimum}")
            return self.fail()
        return self.ok()
```
