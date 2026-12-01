"""job_series_day: job_series rolled up by UTC day

Revision ID: 73dfd959e7dc
Revises: fd67673fd295
Create Date: 2026-12-01 19:32:19.031405+00:00

Creates the day rollup the /dash bar plots read (sarc/db/job_series_day.py):
the table, its stale-pair markers, the triggers on job_series that write
them, and fills the table. Creating the triggers locks out the writers of
job_series until this migration commits, so no change slips between the
fill and the triggers.

"""

from typing import Sequence, Union

import sqlalchemy as sa
import sqlmodel.sql.sqltypes
from alembic_utils.pg_function import PGFunction
from alembic_utils.pg_trigger import PGTrigger
from sqlalchemy.dialects.postgresql import ENUM as PGEnum

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "73dfd959e7dc"
down_revision: Union[str, Sequence[str], None] = "fd67673fd295"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

# The functions, triggers and fill, frozen as sarc/db/job_series_day.py
# generated them (see 7fe5b57ffa1d for why migrations do not import them).
FUNCTIONS = {
    "slurm_job_days(job_start timestamptz, job_elapsed double precision)": """
returns setof date
language sql
immutable
parallel safe
as $$
    select date '1970-01-01' + day
      from generate_series(
               floor(extract(epoch from job_start) / 86400)::int,
               ceil((extract(epoch from job_start) + job_elapsed) / 86400)::int - 1
           ) as day
     where job_elapsed > 0
$$
""",
    "job_series_day_mark()": """
returns trigger
language plpgsql
as $$
begin
    insert into job_series_day_stale (day, sarc_user_id)
    select day, old.sarc_user_id
      from slurm_job_days(old.start_time, old.elapsed_time) as day
     where tg_op <> 'INSERT' and old.allocated_gres_gpu > 0 AND old.gpu_type_rgu_drac IS NOT NULL
    union
    select day, new.sarc_user_id
      from slurm_job_days(new.start_time, new.elapsed_time) as day
     where tg_op <> 'DELETE' and new.allocated_gres_gpu > 0 AND new.gpu_type_rgu_drac IS NOT NULL;
    return null;
end;
$$""",
    "job_series_day_clear()": """
returns trigger
language plpgsql
as $$
begin
    truncate job_series_day, job_series_day_stale;
    return null;
end;
$$""",
}

TRIGGERS = {
    "job_series_day_mark": (
        "job_series",
        "AFTER INSERT OR DELETE ON job_series "
        "FOR EACH ROW EXECUTE FUNCTION job_series_day_mark()",
    ),
    "job_series_day_mark_update": (
        "job_series",
        "AFTER UPDATE ON job_series FOR EACH ROW WHEN ("
        "OLD.start_time IS DISTINCT FROM NEW.start_time"
        " OR OLD.elapsed_time IS DISTINCT FROM NEW.elapsed_time"
        " OR OLD.allocated_gres_gpu IS DISTINCT FROM NEW.allocated_gres_gpu"
        " OR OLD.gpu_type_rgu_drac IS DISTINCT FROM NEW.gpu_type_rgu_drac"
        " OR OLD.allocated_rgu_drac IS DISTINCT FROM NEW.allocated_rgu_drac"
        " OR OLD.cluster_id IS DISTINCT FROM NEW.cluster_id"
        " OR OLD.sarc_user_id IS DISTINCT FROM NEW.sarc_user_id"
        " OR OLD.job_state IS DISTINCT FROM NEW.job_state"
        " OR OLD.account IS DISTINCT FROM NEW.account"
        " OR OLD.gpu_sm_occupancy_mean IS DISTINCT FROM NEW.gpu_sm_occupancy_mean"
        " OR OLD.gpu_sm_occupancy_max IS DISTINCT FROM NEW.gpu_sm_occupancy_max"
        ") EXECUTE FUNCTION job_series_day_mark()",
    ),
    "job_series_day_clear": (
        "job_series",
        "AFTER TRUNCATE ON job_series "
        "FOR EACH STATEMENT EXECUTE FUNCTION job_series_day_clear()",
    ),
}

# The rows of `job_series_day_select()`, every job's slice of each UTC day.
FILL = """
INSERT INTO job_series_day (day, cluster_id, sarc_user_id, job_state, account, rgu_hours, rgu_hours_measured, rgu_hours_used, rgu_hours_wasted, rgu_hours_max_measured, rgu_hours_max_used)
SELECT day.day, job_series.cluster_id, job_series.sarc_user_id, job_series.job_state, job_series.account,
sum(job_series.allocated_rgu_drac * ((least(EXTRACT(epoch FROM job_series.start_time) + job_series.elapsed_time, EXTRACT(epoch FROM day.day) + 86400.0) - greatest(EXTRACT(epoch FROM job_series.start_time), EXTRACT(epoch FROM day.day))) / CAST(3600.0 AS DOUBLE PRECISION))) AS rgu_hours,
sum(CASE WHEN (job_series.gpu_sm_occupancy_mean IS NOT NULL AND job_series.gpu_sm_occupancy_mean != 'NaN'::float8) THEN job_series.allocated_rgu_drac * ((least(EXTRACT(epoch FROM job_series.start_time) + job_series.elapsed_time, EXTRACT(epoch FROM day.day) + 86400.0) - greatest(EXTRACT(epoch FROM job_series.start_time), EXTRACT(epoch FROM day.day))) / CAST(3600.0 AS DOUBLE PRECISION)) ELSE 0.0 END) AS rgu_hours_measured,
sum(CASE WHEN (job_series.gpu_sm_occupancy_mean IS NOT NULL AND job_series.gpu_sm_occupancy_mean != 'NaN'::float8) THEN job_series.allocated_rgu_drac * ((least(EXTRACT(epoch FROM job_series.start_time) + job_series.elapsed_time, EXTRACT(epoch FROM day.day) + 86400.0) - greatest(EXTRACT(epoch FROM job_series.start_time), EXTRACT(epoch FROM day.day))) / CAST(3600.0 AS DOUBLE PRECISION)) * job_series.gpu_sm_occupancy_mean ELSE 0.0 END) AS rgu_hours_used,
sum(CASE WHEN (job_series.gpu_sm_occupancy_mean IS NOT NULL AND job_series.gpu_sm_occupancy_mean != 'NaN'::float8 AND job_series.gpu_sm_occupancy_mean < 0.15) THEN job_series.allocated_rgu_drac * ((least(EXTRACT(epoch FROM job_series.start_time) + job_series.elapsed_time, EXTRACT(epoch FROM day.day) + 86400.0) - greatest(EXTRACT(epoch FROM job_series.start_time), EXTRACT(epoch FROM day.day))) / CAST(3600.0 AS DOUBLE PRECISION)) * (0.15 - job_series.gpu_sm_occupancy_mean) ELSE 0.0 END) AS rgu_hours_wasted,
sum(CASE WHEN (job_series.gpu_sm_occupancy_max IS NOT NULL AND job_series.gpu_sm_occupancy_max != 'NaN'::float8) THEN job_series.allocated_rgu_drac * ((least(EXTRACT(epoch FROM job_series.start_time) + job_series.elapsed_time, EXTRACT(epoch FROM day.day) + 86400.0) - greatest(EXTRACT(epoch FROM job_series.start_time), EXTRACT(epoch FROM day.day))) / CAST(3600.0 AS DOUBLE PRECISION)) ELSE 0.0 END) AS rgu_hours_max_measured,
sum(CASE WHEN (job_series.gpu_sm_occupancy_max IS NOT NULL AND job_series.gpu_sm_occupancy_max != 'NaN'::float8) THEN job_series.allocated_rgu_drac * ((least(EXTRACT(epoch FROM job_series.start_time) + job_series.elapsed_time, EXTRACT(epoch FROM day.day) + 86400.0) - greatest(EXTRACT(epoch FROM job_series.start_time), EXTRACT(epoch FROM day.day))) / CAST(3600.0 AS DOUBLE PRECISION)) * job_series.gpu_sm_occupancy_max ELSE 0.0 END) AS rgu_hours_max_used
FROM job_series JOIN slurm_job_days(job_series.start_time, job_series.elapsed_time) AS day ON true
WHERE job_series.allocated_gres_gpu > 0 AND job_series.gpu_type_rgu_drac IS NOT NULL
GROUP BY day.day, job_series.cluster_id, job_series.sarc_user_id, job_series.job_state, job_series.account
"""


def _functions() -> list[PGFunction]:
    return [
        PGFunction(schema="public", signature=signature, definition=definition)
        for signature, definition in FUNCTIONS.items()
    ]


def _triggers() -> list[PGTrigger]:
    return [
        PGTrigger(
            schema="public",
            signature=name,
            definition=definition,
            on_entity=f"public.{table_name}",
            is_constraint=False,
        )
        for name, (table_name, definition) in TRIGGERS.items()
    ]


def upgrade() -> None:
    """Upgrade schema."""
    op.create_table(
        "job_series_day",
        sa.Column("day", sa.Date(), nullable=False),
        sa.Column("cluster_id", sa.Integer(), nullable=False),
        sa.Column("sarc_user_id", sa.Integer(), nullable=False),
        sa.Column(
            "job_state",
            PGEnum(
                "BOOT_FAIL",
                "CANCELLED",
                "COMPLETED",
                "CONFIGURING",
                "COMPLETING",
                "DEADLINE",
                "FAILED",
                "NODE_FAIL",
                "OUT_OF_MEMORY",
                "PENDING",
                "PREEMPTED",
                "RUNNING",
                "RESV_DEL_HOLD",
                "REQUEUE_FED",
                "REQUEUE_HOLD",
                "REQUEUED",
                "RESIZING",
                "REVOKED",
                "SIGNALING",
                "SPECIAL_EXIT",
                "STAGE_OUT",
                "STOPPED",
                "SUSPENDED",
                "TIMEOUT",
                name="slurmstate",
                create_type=False,
            ),
            nullable=False,
        ),
        sa.Column("account", sqlmodel.sql.sqltypes.AutoString(), nullable=False),
        sa.Column("rgu_hours", sa.Float(), nullable=False),
        sa.Column("rgu_hours_measured", sa.Float(), nullable=False),
        sa.Column("rgu_hours_used", sa.Float(), nullable=False),
        sa.Column("rgu_hours_wasted", sa.Float(), nullable=False),
        sa.Column("rgu_hours_max_measured", sa.Float(), nullable=False),
        sa.Column("rgu_hours_max_used", sa.Float(), nullable=False),
        sa.PrimaryKeyConstraint(
            "day", "cluster_id", "sarc_user_id", "job_state", "account"
        ),
    )
    op.create_table(
        "job_series_day_stale",
        sa.Column("day", sa.Date(), nullable=False),
        sa.Column("sarc_user_id", sa.Integer(), nullable=False),
    )
    for function in _functions():
        op.create_entity(function)
    for trigger in _triggers():
        op.create_entity(trigger)
    op.execute(sa.text(FILL))


def downgrade() -> None:
    """Downgrade schema."""
    for trigger in reversed(_triggers()):
        op.drop_entity(trigger)
    for function in reversed(_functions()):
        op.drop_entity(function)
    op.drop_table("job_series_day_stale")
    op.drop_table("job_series_day")
