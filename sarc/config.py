import os
import re
import time
import zoneinfo
from dataclasses import dataclass, field
from datetime import date, timedelta
from functools import cached_property
from pathlib import Path
from typing import TYPE_CHECKING, cast

import gifnoc
from easy_oauth import OAuthManager
from hostlist import expand_hostlist
from paramiko import PKey
from serieux.features.encrypt import Secret
from sqlmodel import Session

from .alerts.common import HealthMonitorConfig
from .errors import FetchTimeout

# Imported for its side effect: registers the serieux deserializer that keeps
# `datetime_utc` config fields in UTC. Must happen before any config is read.
from .validators import datetime_utc as _datetime_utc  # noqa: F401

type JSON = list[JSON] | dict[str, JSON] | int | str | float | bool | None

if TYPE_CHECKING:
    from fabric import Connection
    from invoke.runners import Result
    from prometheus_api_client.prometheus_connect import PrometheusConnect
    from sqlalchemy import Engine


UTC = zoneinfo.ZoneInfo("UTC")


MIG_FLAG = "__MIG_FLAG__"
DEFAULTS_FLAG = "__DEFAULTS__"


class ConfigurationError(Exception):
    pass


@dataclass
class DiskUsageConfig:
    name: str
    params: JSON = field(default_factory=dict)


@dataclass
class PrivateKeyInfo:
    file: Path
    password: Secret[str]


@dataclass
class OTPInfo:
    otp_secret: Secret[str]


@dataclass
class StaticInfo:
    selector: str


@dataclass
class ClusterConfig:
    # pylint: disable=too-many-instance-attributes
    host: str
    private_key: PrivateKeyInfo
    # Name of user account domain (e.g: "mila", "drac")
    # Used to find user associated account for the cluster in
    # UserData.associated_accounts field
    user_domain: str
    password: OTPInfo | StaticInfo | None = None
    timezone: zoneinfo.ZoneInfo | None = None
    prometheus_url: str | None = None
    prometheus_headers: dict[str, Secret[str]] = field(default_factory=dict)
    prometheus_check_ssl: bool = True
    name: str | None = None
    sacct_bin: str = "sacct"
    sacct_states_filter: bool = False
    ignore_tz_utc: bool = False
    accounts: list[str] | None = None
    diskusage: list[DiskUsageConfig] | None = None
    start_date: date = date(2022, 4, 1)
    slurm_conf_host_path: Path = Path("/etc/slurm/slurm.conf")
    # Maximum time allowed for each command run on this cluster to fetch
    # data (each sacct call for jobs, slurm.conf download).
    # When exceeded, the cluster is skipped with an error.
    # Format: e.g. "10m", "1h30m", "90s".
    timeout: timedelta = timedelta(minutes=10)
    # Maximum time allowed to establish the SSH connection to this cluster.
    # When exceeded, the cluster is skipped with an error.
    timeout_ssh: timedelta = timedelta(seconds=90)

    # Tell if billing (in job's requested|allocated field) is number of GPUs (True) or RGU (False)
    billing_is_gpu: bool = False
    # Dictionary mapping a node name -> gpu type -> IGUANE gpu name
    gpus_per_nodes: dict[str, dict[str, str]] = field(default_factory=dict)

    def __post_init__(self):
        # Convert node list to node names with `expand_hostlist`
        self.gpus_per_nodes = {
            node: {
                gpu_type.lower().replace(" ", "-"): gpu_desc
                for gpu_type, gpu_desc in gpu_to_desc.items()
            }
            for node_list, gpu_to_desc in self.gpus_per_nodes.items()
            for node in expand_hostlist(node_list)
        }

    def harmonize_gpu(self, nodename: str | None, gpu_type: str) -> str | None:
        """
        Actual utility method to get a GPU name from given node and gpu type.

        Return None if GPU name cannot be inferred.
        """
        gpu_type = gpu_type.lower().replace(" ", "-")
        if gpu_type.startswith("gpu:"):
            gpu_type = gpu_type.split(":")[1]

        # Try to get harmonized GPU from nodename mapping
        harmonized_gpu = self.gpus_per_nodes.get(cast(str, nodename), {}).get(gpu_type)

        # Otherwise, try to get harmonized GPU from default mapping
        if harmonized_gpu is None:
            harmonized_gpu = self.gpus_per_nodes.get(DEFAULTS_FLAG, {}).get(gpu_type)

        # If harmonized name starts with "$", then we must recursively harmonize again.
        if harmonized_gpu and harmonized_gpu.startswith("$"):
            harmonized_gpu = self.harmonize_gpu(nodename, harmonized_gpu[1:])

        # For MIG GPUs, use this method recursively and append MIG name.
        if harmonized_gpu and harmonized_gpu.startswith(MIG_FLAG):
            # We expect a specific MIG name format, like "1g.5gb"
            if not re.fullmatch(r"^(([0-9]+)g\.([0-9]+)gb)$", gpu_type):
                raise ValueError(f"Unrecognized harmonized GPU type: {gpu_type}")

            harmonized_gpu = self.harmonize_gpu(
                nodename, harmonized_gpu[len(MIG_FLAG) :]
            )
            harmonized_gpu = f"{harmonized_gpu} : {gpu_type}"

        return harmonized_gpu

    def harmonize_gpu_from_nodes(self, nodes: list[str], gpu_type: str) -> str | None:
        """
        Get a GPU name from given multiple nodes and GPU type.

        Return None if GPU name cannot be inferred.
        """
        # Collect harmonized names for given nodes
        # NB: If `nodes` is empty, we harmonize using "",
        # so that harmonization function will check __DEFAULTS__
        # harmonized names if available.
        harmonized_gpu_names = {
            self.harmonize_gpu(nodename, gpu_type) for nodename in (nodes or [""])
        }
        # If present, remove None from GPU names
        harmonized_gpu_names.discard(None)
        # If we got 1 GPU name, use it.
        # Otherwise, return None.
        return harmonized_gpu_names.pop() if len(harmonized_gpu_names) == 1 else None

    @cached_property
    def ssh(self) -> Connection:
        from fabric import Config as FabricConfig
        from fabric import Connection

        fconfig = FabricConfig()
        fconfig["run"]["pty"] = False
        fconfig["run"]["in_stream"] = False
        extra_args = {}
        if isinstance(self.password, StaticInfo):
            extra_args["password"] = self.password.selector
        elif isinstance(self.password, OTPInfo):
            import pyotp

            totp = pyotp.TOTP(self.password.otp_secret)
            extra_args["password"] = totp.now()
        else:
            assert self.password is None
        return Connection(
            self.host,
            config=fconfig,
            connect_kwargs={
                "pkey": PKey.from_path(
                    # PKey.from_path has the wrong type annotation, the password must be bytes if provided directly
                    self.private_key.file,
                    self.private_key.password.encode("ascii"),  # ty:ignore[invalid-argument-type]
                ),
                **extra_args,
            },
        )

    def ssh_run(self, cmd: str) -> Result:
        """Run `cmd` on the cluster through SSH, with time limits.

        Opening the SSH connection, if not already open, is limited by
        `timeout_ssh`, and running the command by `timeout`.
        Raise FetchTimeout if either is exceeded.
        """
        from invoke.exceptions import CommandTimedOut

        ssh = self.ssh

        if not ssh.is_connected:
            timeout_ssh = self.timeout_ssh.total_seconds()
            # `timeout` bounds TCP connect, SSH banner and key exchange;
            # the others bound authentication and session channel opening,
            # which paramiko measures separately.
            ssh.connect_timeout = timeout_ssh
            ssh.connect_kwargs = {
                **(ssh.connect_kwargs or {}),
                "banner_timeout": timeout_ssh,
                "auth_timeout": timeout_ssh,
                "channel_timeout": timeout_ssh,
            }
            start = time.monotonic()
            try:
                ssh.open()
            except Exception as e:
                # paramiko reports timeouts with various exception types
                # (TimeoutError, SSHException, AuthenticationException...).
                if (
                    isinstance(e, TimeoutError)
                    or "timeout" in str(e).lower()
                    or "timed out" in str(e).lower()
                    or time.monotonic() - start >= timeout_ssh
                ):
                    raise FetchTimeout(
                        f"SSH connection to {self.host} timed out after {self.timeout_ssh}"
                    ) from e
                raise

        try:
            return ssh.run(cmd, hide=True, timeout=self.timeout.total_seconds())
        except CommandTimedOut as e:
            raise FetchTimeout(
                f"`{cmd}` on {self.name} timed out after {self.timeout}"
            ) from e

    @cached_property
    def prometheus(self) -> PrometheusConnect:
        from prometheus_api_client.prometheus_connect import PrometheusConnect

        if self.prometheus_url is None:
            raise ConfigurationError(
                f"No prometheus config provided for cluster '{self.name}'"
            )

        return PrometheusConnect(
            url=self.prometheus_url,
            headers=self.prometheus_headers,
            disable_ssl=not self.prometheus_check_ssl,
        )


def get_db_user() -> str:
    import getpass
    import os

    db_user = os.getenv("PGUSER")
    if db_user is None:
        db_user = getpass.getuser()
    return db_user


@dataclass
class DbConfig:
    host: str
    name: str
    user: str | None = None
    port: int | None = None

    @cached_property
    def engine(self) -> Engine:

        from sqlmodel import create_engine

        if ":" in self.host:
            # NB: `port` is not used here, since Google Cloud connector
            # explicitly drops the port argument and uses its own parameters:
            # https://github.com/GoogleCloudPlatform/cloud-sql-python-connector/blob/v1.20.3/google/cloud/sql/connector/connector.py#L376

            import google.auth
            import google.auth.transport.requests
            from google.cloud.sql.connector import Connector, IPTypes

            if self.user is None:
                credentials, _ = google.auth.default()
                request = google.auth.transport.requests.Request()
                credentials.refresh(request)
                sa_email: str = credentials.service_account_email
                db_user = sa_email.removesuffix(".gserviceaccount.com")
            else:
                db_user = self.user
            connector = Connector(
                ip_type=IPTypes.PRIVATE, refresh_strategy="LAZY", enable_iam_auth=True
            )

            def getconn():
                return connector.connect(
                    self.host, "pg8000", db=self.name, user=db_user
                )

            engine = create_engine("postgresql+pg8000://", creator=getconn)

        else:
            db_user = self.user
            if db_user is None:
                db_user = get_db_user()
            hostname = self.host
            if self.port is not None:
                hostname = f"{hostname}:{self.port}"
            engine = create_engine(
                f"postgresql+pg8000://{db_user}@{hostname}/{self.name}"
            )

        from sarc.logging import tracing_enabled

        if tracing_enabled():
            import warnings

            from opentelemetry.instrumentation.sqlalchemy import SQLAlchemyInstrumentor

            SQLAlchemyInstrumentor().instrument(engine=engine)
            # This filters out the warning that otherwise spams the logs
            warnings.filterwarnings(
                "ignore",
                category=UserWarning,
                message=r".*DB-API extension cursor\.connection used.*",
            )

        return engine

    def session(self) -> Session:
        return Session(self.engine)


@dataclass
class SlackConfig:
    description: str
    token: Secret[str]
    channel: str
    signing_secret: Secret[str] | None = None
    """The Slack app's signing secret, required to verify interactivity
    requests (ack buttons, SARC-802). Only apps whose messages carry
    interactive elements need it."""


@dataclass
class UsageNotifyUnitConfig:
    unit: str
    """Short unit label"""
    unit_long: str
    """Long unit label"""
    hours_per_unit: float = 1.0


@dataclass
class UsageNotifyConfig:
    # Required bot scopes: chat:write, im:write, users:read.email
    slack_underusage: SlackConfig
    """Slack workspace/channel credentials used to deliver underusage-report
    DMs and the admin digest channel post."""

    # Required bot scopes: chat:write, im:write, users:read.email
    slack_usage: SlackConfig
    """Slack workspace/channel credentials used to deliver usage-report DMs."""

    underusage_report_template: str
    """``.format()``-able template for the per-user underusage report body.
    Placeholders: ``{name}``, ``{window_weeks}``, ``{window_range}``,
    ``{rgu_allocated}``, ``{user_allocated}``, ``{rgu_wasted}``,
    ``{user_wasted}``, ``{avg_utilization}``, ``{rgu_unit}``, ``{user_unit}``,
    ``{bottom_jobs_count}``, ``{bottom_jobs_section}``, ``{dashboard_url}``,
    ``{send_date}`` (run date, ``YYYY-MM-DD``)."""

    usage_report_template: str
    """``.format()``-able template for the neutral usage report body.
    Placeholders: ``{name}``, ``{window_weeks}``, ``{window_range}``,
    ``{rgu_allocated}``, ``{user_allocated}``, ``{avg_utilization}``,
    ``{rgu_unit}``, ``{top_jobs_count}``, ``{top_jobs_section}``,
    ``{bottom_jobs_count}``, ``{bottom_jobs_section}``,
    ``{dashboard_url}``, ``{send_date}`` (run date, ``YYYY-MM-DD``)."""

    dashboard_url: str
    """Base link to the usage dashboard; each message appends its own
    ``?start=YYYY-MM-DD&end=YYYY-MM-DD`` window before rendering into both
    templates' body text (referenced as ``{dashboard_url}``)."""

    enabled: bool = True
    """Master switch; when False the notify command is a no-op regardless of the
    per-report flags below."""

    send_underusage_report: bool = False
    """Enable the individual underusage alerts (user DMs) and the admin
    digest."""

    send_usage_report: bool = False
    """Enable the neutral universal usage report sent to all active GPU
    users."""

    usage_cycle_length_weeks: int = 2
    """Length in weeks of one usage cycle — the base cadence unit for alerts and
    the usage-report window. Positive int."""

    history_cycles: int = 12
    """Number of most-recent cycles retained in the UserPeriods store by `sarc
    usage refresh-store`; older rows are pruned on every refresh. Positive
    int."""

    min_waste_ratio: float = 0.50
    """Minimum scaled waste ratio (0..1), ``1 − effective_util``, for a user to
    be flagged as underusing."""

    min_waste_rgu_hours: float = 3225.6  # 4x A100-80GB RGU x 7d
    """Minimum scaled wasted RGU-hours for a user to be flagged; an activity
    floor that suppresses trivially small waste. Default ≈ 4× A100-80GB RGU ×
    7d."""

    max_jobs_per_user: int = 5
    """Number of jobs shown per user in each per-user job list — the
    underusage DM's worst jobs, and the usage report's most- and
    least-efficient job lists. Positive int."""

    usage_report_cycles: int = 2
    """Length of the usage-report window in usage cycles (window =
    usage_report_cycles × usage_cycle_length_weeks). Positive int."""

    usage_report_cycle_offset: int = 0
    """Number of usage cycles to shift the usage-report trigger by (shift =
    usage_report_cycle_offset × usage_cycle_length_weeks weeks). Does not
    affect the underusage-cycle check or cycle anchor. Any int accepted;
    wraps modulo usage_report_cycles. Default 0 = no shift."""

    usage_report_min_usage_rgu_hours: float = 1843.2  # 4x A100-80GB RGU x4d
    """Minimum occupied (used+wasted) RGU-h for a user to be included in the
    usage report; filters out negligible usage. Default ≈ 4× A100-80GB RGU ×
    4d."""

    digest_top_n: int = 16
    """Number of top wasters listed in the admin digest ranking. Positive
    int."""

    recurrence_cluster_share: float = 0.50
    """Fraction (0..1) of a cluster's total wasted RGU-h at which the
    recurring-underusers selection stops accumulating users per cluster."""

    recurrence_active_cycles: int = 3
    """Number of most-recent cycles that count toward the personalized-action
    decision and the rolling recurrence window. Positive int, ≤
    recurrence_display_cycles."""

    recurrence_display_cycles: int = 6
    """Number of per-cycle columns shown in the recurring-users table. Positive
    int."""

    personalized_action_min_waste_rgu_hours: float = 16128.0  # 20x A100-80GB RGU x 7d
    """Threshold on a user's summed scaled wasted RGU-h across allowlisted
    clusters over the last ``recurrence_active_cycles`` cycles; at or above it
    the user is flagged for personalized action. Default ≈ 20× A100-80GB RGU ×
    7d."""

    restrictive_action_run_cycles: int = 4
    """Number of consecutive personalized-action (⚑) peak cycles — the peak
    cycle plus the (n-1) cycles following it — that escalate to a
    restrictive-action marker ("!!⚑▲") in the recurring-underusers table.
    Positive int; a value greater than ``recurrence_display_cycles`` simply
    yields no escalation."""

    rgu_unit: UsageNotifyUnitConfig = field(
        default_factory=lambda: UsageNotifyUnitConfig("RGU-w", "RGU-weeks", 24 * 7)
    )
    """Display unit for raw RGU-hour quantities (``rgu_allocated``/``rgu_wasted``
    in the templates). ``hours_per_unit`` divides stored RGU-hours down into
    this unit. Default ``hours_per_unit=24*7`` (hours in a week) makes the
    unit an "RGU-week"."""

    user_unit: UsageNotifyUnitConfig = field(
        default_factory=lambda: UsageNotifyUnitConfig(
            "A100-w", "A100-weeks", 4.8 * 24 * 7
        )
    )
    """Display unit for the same RGU-hour quantities re-expressed in
    "A100-equivalent" terms (``user_allocated``/``user_wasted``), for readers
    who don't think in RGU. Default ``hours_per_unit=4.8*24*7`` uses 1x
    A100-80GB ≈ 4.8 RGU, so the unit is one A100-80GB running for a week
    ("A100-week")."""

    clusters: list[str] = field(default_factory=lambda: ["mila"])
    """Cluster-name allowlist scoping every query (alerts, usage report,
    recurring table). Empty list = all clusters."""

    utilization_ceiling: float = 1.0
    """Utilization ceiling T ∈ (0,1] for the subtractive waste model: ``wasted =
    max(0, rgu_h × (T − m))`` where m is measured utilization. T=1.0 collapses
    to true waste (``1 − util``). Displayed per-job GPU % remains raw m."""


@dataclass
class OTLPEndpoint:
    endpoint: str
    token: Secret[str] | None

    def get_headers(self) -> dict[str, str]:
        if self.token is None:
            return {}
        else:
            return {"Authorization": f"Bearer {self.token}"}


@dataclass
class LoggingConfig:
    log_level: str
    OTLP_log: OTLPEndpoint | None = None
    OTLP_trace: OTLPEndpoint | None = None
    service_name: str | None = None
    slack: SlackConfig | None = None


@dataclass
class UserScrapingConfig:
    scrapers: dict[str, JSON]


@dataclass
class ReportUploadConfig:
    """
    Settings for the public ``POST /upload-report`` endpoint
    (see ``sarc.api.reports``).
    """

    subdirectory: str = "reports"
    """Directory under ``storage`` where uploaded reports are stored
    (see ``sarc.api.reports``)."""

    categories: list[str] = field(default_factory=lambda: ["general"])
    """Whitelist of the ``category`` values the upload endpoint accepts; each
    becomes a subdirectory of ``subdirectory``. The request must always carry
    one of them explicitly, and entries must be plain directory names (no
    path separators)."""

    max_size: int = 200 * 1024
    """Largest report accepted, in bytes."""

    max_per_ip: int = 1
    """Upload attempts allowed from a single client IP within
    ``window_seconds``. Failed attempts (e.g. oversize) count too."""

    max_total: int = 30
    """Upload attempts allowed from all clients combined within
    ``window_seconds``."""

    window_seconds: float = 60.0
    """Sliding window over which the two rate limits above are measured."""

    def __post_init__(self) -> None:
        # Fail fast on a whitelist the endpoint could never honor: categories
        # are directory names, so none may traverse or hide.
        for category in self.categories:
            if category in (".", "..") or Path(category).name != category:
                raise ConfigurationError(
                    f"Invalid report category name: {category!r} "
                    "(must be a plain directory name)"
                )


@dataclass
class ServerConfig:
    """
    Configuration for Python REST server
    """

    # Authentication manager
    auth: OAuthManager | None = None

    report_upload: ReportUploadConfig = field(default_factory=ReportUploadConfig)


@dataclass
class Config:
    db: DbConfig
    patches: Path
    server: ServerConfig = field(default_factory=ServerConfig)
    cache: Path | None = None
    storage: Path | None = None
    health_monitor: HealthMonitorConfig | None = None
    users: UserScrapingConfig | None = None
    clusters: dict[str, ClusterConfig] = field(default_factory=dict)
    logging: LoggingConfig | None = None
    notifications: UsageNotifyConfig | None = None
    target_shares: Path | None = Path(__file__).parent.parent / "data/allocations.csv"
    """Allocations CSV imported into the `target_shares` table by `init_insert()`.
    Set to null to disable the import."""

    def __post_init__(self):
        for name, cluster in self.clusters.items():
            if not cluster.name:
                cluster.name = name

    @property
    def lock_path(self) -> Path:
        """
        Return a convenient path to be used as lock file for database operations.
        """
        assert self.cache
        return self.cache / "lockfile.lock"

    class SerieuxConfig:
        # Config adds extra fields to ClientConfig, so to be able to read
        # a Config as a ClientConfig we need allow_extras to be True
        allow_extras = True


config = gifnoc.define("sarc", Config)


gifnoc.set_sources("${envfile:SARC_CONFIG}")
config_path = Path(os.getenv("SARC_CONFIG", "")).parent
