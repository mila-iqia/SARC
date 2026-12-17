import logging
import sys
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Annotated

import gifnoc
from cyclopts import Parameter

from sarc.config import config
from sarc.notifications.ack import build_ack_blocks
from sarc.notifications.csv_export import build_recurring_distilled_csv
from sarc.notifications.delivery import (
    NotificationKind,
    ack_rate_by_cycle,
    record_notification_send,
)
from sarc.notifications.messages import (
    build_admin_digest,
    build_usage_report,
    build_user_dm,
)
from sarc.notifications.slack import SendResult, SendStatus, SlackClient
from sarc.notifications.usage import (
    get_cycle_dates,
    get_recurring_underusers,
    get_underusers_usage,
    get_users_usage,
    select_recurring_table_view,
)

logger = logging.getLogger(__name__)


@dataclass
class _DeliveryResult:
    email: str
    display_name: str
    status: str  # "dm_sent" | "skipped" | "failed"
    detail: str = field(default="")


def _delivery_counts(results: list[_DeliveryResult]) -> dict[str, int]:
    return {
        "dm_sent": sum(1 for r in results if r.status == "dm_sent"),
        "skipped": sum(1 for r in results if r.status == "skipped"),
        "failed": sum(1 for r in results if r.status == "failed"),
    }


def _build_delivery_footer(
    results: list[_DeliveryResult], *, title: str, count_label: str, count: int
) -> str:
    counts = _delivery_counts(results)
    lines = [
        f"=== {title} ===",
        (
            f"{count_label}={count}  dm_sent={counts['dm_sent']}"
            f"  skipped={counts['skipped']}  failed={counts['failed']}"
        ),
    ]
    failures = [r for r in results if r.status == "failed"]
    if failures:
        lines.append("Failures:")
        lines.extend(f"- {r.email}: {r.detail}" for r in failures)
    return "\n".join(lines)


def _record_delivery(
    row, slack_res: SendResult, *, kind: NotificationKind, window_end: datetime
) -> None:
    """Persist a successfully delivered DM into notification_messages (SARC-802).

    Tracking must never break a delivery run, so failures are logged at ERROR
    (rapporteur surfaces them) and swallowed. An OK SendResult missing its
    ts/slack identity has nothing to record (degraded or mocked client) — log
    and skip rather than write a NULL-riddled row.
    """
    if not (slack_res.ts and slack_res.slack_user_id and slack_res.channel):
        logger.error(
            "Not recording %s notification for %s: OK send without message id "
            "(ts=%r, slack_user_id=%r, channel=%r)",
            kind,
            row.email,
            slack_res.ts,
            slack_res.slack_user_id,
            slack_res.channel,
        )
        return
    try:
        record_notification_send(
            user_id=row.user_id,
            kind=kind,
            window_end=window_end,
            channel=slack_res.channel,
            message_ts=slack_res.ts,
            slack_user_id=slack_res.slack_user_id,
            sent_at=_now_utc(),
        )
    except Exception:
        logger.error(
            "Failed to record %s notification delivery for %s",
            kind,
            row.email,
            exc_info=True,
        )


def _previous_ack_line(kind: NotificationKind, window_end: datetime) -> str | None:
    """Acknowledgement-rate line for the most recent tracked cycle BEFORE
    this one, appended to the admin delivery footer (SARC-802). The current
    cycle's rate would always be ~0 (its messages just went out).

    The cycle is looked up in the DB rather than computed as
    ``window_end - cycle_weeks weeks``: sends land on ISO weeks that are
    multiples of the cycle length, which are NOT evenly N×7 days apart across
    a 53-week ISO year (e.g. 2026-12-21 -> 2027-01-11), and a cycle may
    simply have sent nothing. The DB knows when the last real campaign was.
    None when nothing is tracked yet (pre-SARC-802, first run) or the query
    failed — a stats hiccup must not break the run.
    """
    try:
        previous = ack_rate_by_cycle(kind=kind, before=window_end, limit=1)
    except Exception:
        logger.error(
            "Failed to compute acknowledgement rate for %s before %s",
            kind,
            window_end,
            exc_info=True,
        )
        return None
    if not previous:
        return None
    stats = previous[0]
    return (
        f"acknowledged for {stats.window_end:%Y-%m-%d}: "
        f"{stats.acknowledged}/{stats.sent} ({stats.rate:.0%})"
    )


def _deliver(
    rows: list,
    build_fn: Callable,
    *,
    slack: SlackClient,
    send_to: str | None = None,
    kind: NotificationKind,
    window_end: datetime,
) -> list[_DeliveryResult]:
    results: list[_DeliveryResult] = []
    # One ack-button block set per delivery kind (None where the notification
    # carries no button) — identical for every row of this run.
    ack_blocks = build_ack_blocks(kind, window_end)
    for row in rows:
        text = build_fn(row)
        slack_res = slack.dm_user(send_to or row.email, text, extra_blocks=ack_blocks)
        if slack_res.status == SendStatus.OK:
            # A --send-to redirect is a debug preview: the DM went to the
            # developer, not the flagged user — recording it would poison the
            # acknowledgement denominator, so only direct deliveries are kept.
            if send_to is None:
                _record_delivery(row, slack_res, kind=kind, window_end=window_end)
            results.append(_DeliveryResult(row.email, row.display_name, "dm_sent"))
        else:
            results.append(
                _DeliveryResult(row.email, row.display_name, "failed", slack_res.detail)
            )
    return results


def _now_utc() -> datetime:
    return datetime.now(UTC)


def _today_utc() -> datetime:
    return _now_utc().replace(hour=0, minute=0, second=0, microsecond=0)


def _iso_week(dt: datetime) -> int:
    return dt.isocalendar().week


def _userfacing_print(*args, **kwargs) -> None:
    print(*args, **kwargs)  # noqa: T201


@dataclass
class UsageNotifyCommand:
    """The options of the `usage notify` command, as the CLI passes them."""

    send: bool = False
    no_dms: bool = False
    as_of: str | None = None
    min_waste_ratio: float | None = None
    min_waste_rgu_hours: float | None = None
    personalized_action_min_waste_rgu_hours: float | None = None
    usage_report_min_usage_rgu_hours: float | None = None
    user_email: str | None = None
    send_to: str | None = None
    ignore_store: bool = False

    def execute(self) -> int:
        if self.send_to:
            logger.warning(f"Redirecting this run's DM(s) to {self.send_to}")
            self.send = True

        if config.notifications is None:
            # No base config at all — let _exec()'s existing check log and
            # return -1. Checked here, before any overlay, because entering
            # gifnoc.overlay(...) with nothing to merge onto crashes instead of
            # degrading gracefully.
            return self._exec(ignore_store=self.ignore_store)

        # Debug-only threshold overrides, applied via a config overlay so every
        # ncfg.* read in _exec() (including inside get_recurring_underusers)
        # sees the override. Precedence: explicit CLI flag > (--user-email
        # auto-zero) > config default. personalized_action_min_waste_rgu_hours
        # is never auto-zeroed by --user-email, only by its own explicit flag.
        # min_waste_ratio/min_waste_rgu_hours only ever gate get_underusers
        # (restricted to self.user_email below); the fleet-wide
        # recurring-underusers/admin-digest computation is skipped outright
        # for --user-email runs (see the `if self.user_email is None:` gate
        # further down), so these auto-zeroed thresholds never reach it.
        config_overrides = {}
        if self.user_email:
            logger.warning(
                "Restricting this run to a single user (%s); min_waste_ratio, "
                "min_waste_rgu_hours, and usage_report_min_usage_rgu_hours are "
                "auto-zeroed for this run unless explicitly overridden, and "
                "send_underusage_report/send_usage_report are set to True",
                self.user_email,
            )
            config_overrides["min_waste_ratio"] = 0.0
            config_overrides["min_waste_rgu_hours"] = 0.0
            config_overrides["usage_report_min_usage_rgu_hours"] = 0.0
            config_overrides["send_underusage_report"] = True
            config_overrides["send_usage_report"] = True

        if self.min_waste_ratio is not None:
            logger.warning(
                "Overriding config min_waste_ratio=%s for this run",
                self.min_waste_ratio,
            )
            config_overrides["min_waste_ratio"] = self.min_waste_ratio
        if self.min_waste_rgu_hours is not None:
            logger.warning(
                "Overriding config min_waste_rgu_hours=%s for this run",
                self.min_waste_rgu_hours,
            )
            config_overrides["min_waste_rgu_hours"] = self.min_waste_rgu_hours
        if self.usage_report_min_usage_rgu_hours is not None:
            logger.warning(
                "Overriding config usage_report_min_usage_rgu_hours=%s for this run",
                self.usage_report_min_usage_rgu_hours,
            )
            config_overrides["usage_report_min_usage_rgu_hours"] = (
                self.usage_report_min_usage_rgu_hours
            )
        if self.personalized_action_min_waste_rgu_hours is not None:
            logger.warning(
                "Overriding config personalized_action_min_waste_rgu_hours=%s "
                "for this run",
                self.personalized_action_min_waste_rgu_hours,
            )
            config_overrides["personalized_action_min_waste_rgu_hours"] = (
                self.personalized_action_min_waste_rgu_hours
            )

        # A debug threshold override makes the store's precomputed values
        # incorrect for this run (it was populated with the configured
        # defaults) — force the live path whenever one is active, regardless
        # of --ignore-store.
        ignore_store = self.ignore_store or bool(config_overrides)

        if not config_overrides:
            # Nothing to override — skip the overlay entirely so a normal run
            # behaves exactly as it did before this feature existed.
            return self._exec(ignore_store=ignore_store)

        with gifnoc.overlay({"sarc.notifications": config_overrides}):
            return self._exec(ignore_store=ignore_store)

    def _exec(self, *, ignore_store: bool) -> int:
        ncfg = config.notifications
        if ncfg is None:
            logger.error("No notifications configuration found in config")
            return -1
        if not ncfg.enabled:
            logger.info("Usage notifications disabled (enabled=false); skipping")
            return 0

        if self.as_of is not None:
            try:
                parsed = datetime.fromisoformat(self.as_of)
                end = (
                    parsed.replace(tzinfo=UTC)
                    if parsed.tzinfo is None
                    else parsed.astimezone(UTC)
                )
            except ValueError:
                logger.error("Invalid --as-of date %r: expected YYYY-MM-DD", self.as_of)
                return -1
        else:
            end = _today_utc()

        window_weeks = ncfg.usage_cycle_length_weeks
        start = end - timedelta(weeks=window_weeks)
        period = f"{start.date()} – {end.date()}"

        week_num = _iso_week(end)
        # underusage_report_eligible: week is a multiple of window_weeks
        # (controls preview section)
        underusage_report_eligible = week_num % window_weeks == 0
        # underusage_report_will_send: additionally blocked by --no-dms gate and
        # requires send_underusage_report config (controls actual sends)
        underusage_report_will_send = (
            underusage_report_eligible
            and not self.no_dms
            and ncfg.send_underusage_report
        )

        usage_report_window_weeks = ncfg.usage_report_cycles * window_weeks
        usage_start = end - timedelta(weeks=usage_report_window_weeks)
        usage_report_cycle_offset = ncfg.usage_report_cycle_offset
        usage_report_eligible = (
            week_num - usage_report_cycle_offset * window_weeks
        ) % usage_report_window_weeks == 0
        usage_report_will_send = (
            usage_report_eligible and not self.no_dms and ncfg.send_usage_report
        )

        clusters = ncfg.clusters or None
        user_emails = [self.user_email] if self.user_email is not None else None

        if self.as_of is not None and end > _today_utc():
            _userfacing_print(
                "Note: --as-of is in the future; the window may contain no jobs.",
                file=sys.stderr,
            )
            _userfacing_print(file=sys.stderr)

        if not self.send:
            _userfacing_print("=== DRY RUN — nothing will be sent ===", file=sys.stderr)
            _userfacing_print(file=sys.stderr)

        if underusage_report_eligible:
            _userfacing_print(
                f"ISO week {week_num} (multiple of {window_weeks}) — Underusage report eligible this run.",
                file=sys.stderr,
            )
        if usage_report_eligible:
            offset_note = (
                f", offset {usage_report_cycle_offset} cycle(s)"
                if usage_report_cycle_offset
                else ""
            )
            _userfacing_print(
                f"ISO week {week_num} (multiple of {usage_report_window_weeks}{offset_note}) — Usage report eligible this run.",
                file=sys.stderr,
            )
        _userfacing_print(file=sys.stderr)

        underusage_rows = get_underusers_usage(
            start,
            end,
            min_waste_ratio=ncfg.min_waste_ratio,
            min_waste_rgu_hours=ncfg.min_waste_rgu_hours,
            max_jobs_per_user=ncfg.max_jobs_per_user,
            clusters=clusters,
            utilization_ceiling=ncfg.utilization_ceiling,
            user_emails=user_emails,
        )

        # --user-email restricts this run to a single test user: skip computing
        # the fleet-wide recurring-underusers/admin-digest data (and therefore
        # also the preview print and the later channel post) entirely — only the
        # per-user DM(s) above should go out.
        if self.user_email is None:
            # Wide/unfiltered pull: every underusing user per cluster (no
            # cluster_share_threshold cutoff), history_cycles cycles. The Slack
            # table's narrower view is derived from this same pull below —
            # exact, not an approximation, since per-user waste/share and each
            # cycle
            # position's flags are independent of recurrence_display_cycles/
            # cluster_share_threshold in the underlying aggregate.
            csv_recurring = get_recurring_underusers(
                end,
                min_waste_ratio=ncfg.min_waste_ratio,
                min_waste_rgu_hours=ncfg.min_waste_rgu_hours,
                recurrence_display_cycles=ncfg.history_cycles,
                recurrence_active_cycles=ncfg.recurrence_active_cycles,
                clusters=clusters,
                utilization_ceiling=ncfg.utilization_ceiling,
                personalized_action_min_waste_rgu_hours=ncfg.personalized_action_min_waste_rgu_hours,
                ignore_store=ignore_store,
            )
            recurring = select_recurring_table_view(
                csv_recurring,
                display_cycles=ncfg.recurrence_display_cycles,
                cluster_share_threshold=ncfg.recurrence_cluster_share,
            )

            cycle_dates = get_cycle_dates(end, ncfg.history_cycles)[
                : ncfg.recurrence_display_cycles
            ]
            digest = build_admin_digest(
                underusage_rows,
                period=period,
                cluster_share_threshold=ncfg.recurrence_cluster_share,
                active_cycles=ncfg.recurrence_active_cycles,
                top_n=ncfg.digest_top_n,
                recurring=recurring,
                cycle_dates=cycle_dates,
            )
            _userfacing_print("=== Admin Digest ===")
            _userfacing_print(digest)

        else:
            digest = None
            csv_recurring = None

        if underusage_rows and underusage_report_eligible:
            _userfacing_print()
            _userfacing_print("=== Under Usage Report Previews ===")
            for row in underusage_rows:
                _userfacing_print(f"\n--- {row.display_name} ({row.email}) ---")
                dm = build_user_dm(
                    row, window_weeks=window_weeks, window_start=start, window_end=end
                )
                _userfacing_print(dm)

        usage_rows = []
        if usage_report_eligible:
            _user_emails = user_emails
            if underusage_rows:
                _user_emails = (_user_emails or []) + [
                    f"~{r.email}" for r in underusage_rows
                ]
            usage_rows = get_users_usage(
                usage_start,
                end,
                min_usage_rgu_hours=ncfg.usage_report_min_usage_rgu_hours,
                max_jobs_per_user=ncfg.max_jobs_per_user,
                clusters=clusters,
                user_emails=_user_emails,
            )
            if usage_rows:
                _userfacing_print()
                _userfacing_print(
                    f"=== Usage Report Previews ({len(usage_rows)} recipient(s)) ==="
                )
                for row in usage_rows:
                    _userfacing_print(f"\n--- {row.display_name} ({row.email}) ---")
                    report_text = build_usage_report(
                        row,
                        window_weeks=usage_report_window_weeks,
                        window_start=usage_start,
                        window_end=end,
                    )
                    _userfacing_print(report_text)

        if not self.send:
            return 0

        # === SEND MODE ===
        slack_underusage_client = SlackClient(ncfg.slack_underusage.token)
        slack_usage_client = SlackClient(ncfg.slack_usage.token)

        underusage_report_delivery_results: list[_DeliveryResult] = []
        usage_report_delivery_results: list[_DeliveryResult] = []

        if underusage_report_will_send:
            underusage_report_delivery_results = _deliver(
                underusage_rows,
                lambda row: build_user_dm(
                    row, window_weeks=window_weeks, window_start=start, window_end=end
                ),
                slack=slack_underusage_client,
                send_to=self.send_to,
                kind="underusage",
                window_end=end,
            )
        elif underusage_report_eligible and underusage_rows:
            reason = "no_dms_flag" if self.no_dms else "send_underusage_report_disabled"
            for row in underusage_rows:
                underusage_report_delivery_results.append(
                    _DeliveryResult(row.email, row.display_name, "skipped", reason)
                )

        if usage_report_will_send:
            usage_report_delivery_results = _deliver(
                usage_rows,
                lambda row: build_usage_report(
                    row,
                    window_weeks=usage_report_window_weeks,
                    window_start=usage_start,
                    window_end=end,
                ),
                slack=slack_usage_client,
                send_to=self.send_to,
                kind="usage",
                window_end=end,
            )
        elif usage_report_eligible and usage_rows:
            reason = "no_dms_flag" if self.no_dms else "send_usage_report_disabled"
            for row in usage_rows:
                usage_report_delivery_results.append(
                    _DeliveryResult(row.email, row.display_name, "skipped", reason)
                )

        underusage_report_footer = None
        usage_report_footer = None

        if underusage_report_eligible:
            underusage_report_footer = _build_delivery_footer(
                underusage_report_delivery_results,
                title="Delivery Summary",
                count_label="flagged",
                count=len(underusage_rows),
            )
            ack_line = _previous_ack_line("underusage", end)
            if ack_line:
                underusage_report_footer += f"\n{ack_line}"

        if usage_report_eligible:
            usage_report_footer = _build_delivery_footer(
                usage_report_delivery_results,
                title="Usage Report Summary",
                count_label="eligible",
                count=len(usage_rows),
            )

        channel_res = None
        if digest is not None and csv_recurring is not None:
            channel_res = slack_underusage_client.post_channel(
                ncfg.slack_underusage.channel, digest, preformatted=True
            )
            if channel_res.status != SendStatus.OK:
                logger.error(
                    "Failed to post admin digest to %s: %s",
                    ncfg.slack_underusage.channel,
                    channel_res.detail,
                )

            # Recurring-underusers CSV export (full dataset, history_cycles
            # cycles): a distilled close-copy of the Slack table, uploaded as a
            # threaded reply. thread_ts is passed through even when
            # channel_res.ts is None (digest post failed) — same
            # degrade-to-non-threaded-post behavior the footer replies below
            # already rely on.
            assert ncfg.recurrence_active_cycles < ncfg.history_cycles, (
                f"{ncfg.recurrence_active_cycles=} must be < {ncfg.history_cycles=}"
            )
            csv_cycle_dates = get_cycle_dates(end, ncfg.history_cycles)
            window_end = csv_cycle_dates[0]
            window_start = csv_cycle_dates[ncfg.recurrence_active_cycles]
            distilled_csv = build_recurring_distilled_csv(
                csv_recurring,
                active_cycles=ncfg.recurrence_active_cycles,
                cycle_dates=csv_cycle_dates,
                dashboard_url=ncfg.dashboard_url,
                window_start=window_start,
                window_end=window_end,
            )
            upload_res = slack_underusage_client.upload_files(
                ncfg.slack_underusage.channel,
                [(f"recurring_underusers_distilled_{end.date()}.csv", distilled_csv)],
                thread_ts=channel_res.ts,
            )
            if upload_res.status != SendStatus.OK:
                logger.error(
                    "Failed to upload recurring-underusers CSVs to %s: %s",
                    ncfg.slack_underusage.channel,
                    upload_res.detail,
                )

            # Delivery summaries go in the digest's thread: rapporteur only
            # relays the last few ERROR logs, so counts and failed-user emails
            # need a guaranteed home in the channel. If the digest post failed,
            # ts is None and the replies land as regular channel messages
            # instead.
            if underusage_report_footer:
                slack_underusage_client.post_channel(
                    ncfg.slack_underusage.channel,
                    underusage_report_footer,
                    thread_ts=channel_res.ts,
                )
            if usage_report_footer:
                slack_underusage_client.post_channel(
                    ncfg.slack_underusage.channel,
                    usage_report_footer,
                    thread_ts=channel_res.ts,
                )

        underusage_report_counts = _delivery_counts(underusage_report_delivery_results)
        usage_report_counts = _delivery_counts(usage_report_delivery_results)
        logger.info(
            "Underusage notification run: flagged=%d dm_sent=%d skipped=%d failed=%d"
            " | report_eligible=%s report_sent=%d report_skipped=%d report_failed=%d",
            len(underusage_rows),
            underusage_report_counts["dm_sent"],
            underusage_report_counts["skipped"],
            underusage_report_counts["failed"],
            usage_report_eligible,
            usage_report_counts["dm_sent"],
            usage_report_counts["skipped"],
            usage_report_counts["failed"],
        )

        _userfacing_print()
        _userfacing_print("=== Send Complete ===")
        if underusage_report_footer:
            _userfacing_print(underusage_report_footer)
        if usage_report_footer:
            _userfacing_print()
            _userfacing_print(usage_report_footer)

        return 0


def usage_notify(
    send: Annotated[
        bool, Parameter(help="Send notifications (default: dry-run, prints only).")
    ] = False,
    no_dms: Annotated[
        bool,
        Parameter(
            name="--no-dms",
            negative_bool=(),
            help="Skip per-user DMs even when --send is set.",
        ),
    ] = False,
    as_of: Annotated[
        str | None,
        Parameter(
            help="Simulate a run as of this date (YYYY-MM-DD, UTC). Default: now. "
            "Anchors the window, all queries, and the usage-cycle eligibility."
        ),
    ] = None,
    min_waste_ratio: Annotated[
        float | None, Parameter(help="override min_waste_ratio for this run.")
    ] = None,
    min_waste_rgu_hours: Annotated[
        float | None, Parameter(help="override min_waste_rgu_hours for this run.")
    ] = None,
    personalized_action_min_waste_rgu_hours: Annotated[
        float | None,
        Parameter(
            help="override personalized_action_min_waste_rgu_hours for this run."
        ),
    ] = None,
    usage_report_min_usage_rgu_hours: Annotated[
        float | None,
        Parameter(help="override usage_report_min_usage_rgu_hours for this run."),
    ] = None,
    user_email: Annotated[
        str | None,
        Parameter(
            help="Restrict this run to a single user's email via a query-level "
            "filter. min_waste_ratio, min_waste_rgu_hours, and "
            "usage_report_min_usage_rgu_hours default to 0.0 unless the corresponding "
            "override flag above is also passed "
            "(personalized_action_min_waste_rgu_hours is never auto-zeroed). Skips "
            "the admin-digest/summary channel posts in --send mode."
        ),
    ] = None,
    send_to: Annotated[
        str | None,
        Parameter(
            help="Debug only: deliver this run's DM(s) to this Slack address "
            "instead of each recipient's own address, so you can preview the "
            "exact notification content without messaging them."
        ),
    ] = None,
    ignore_store: Annotated[
        bool,
        Parameter(
            help="Recompute the recurring-underusers table live against job_series "
            "instead of reading the precomputed UserPeriods store. Automatically "
            "forced on whenever a debug threshold override is active, since the "
            "store was populated with the configured defaults."
        ),
    ] = False,
) -> int:
    """Preview or send resource-usage reports (dry-run by default)."""
    return UsageNotifyCommand(
        send=send,
        no_dms=no_dms,
        as_of=as_of,
        min_waste_ratio=min_waste_ratio,
        min_waste_rgu_hours=min_waste_rgu_hours,
        personalized_action_min_waste_rgu_hours=(
            personalized_action_min_waste_rgu_hours
        ),
        usage_report_min_usage_rgu_hours=usage_report_min_usage_rgu_hours,
        user_email=user_email,
        send_to=send_to,
        ignore_store=ignore_store,
    ).execute()
