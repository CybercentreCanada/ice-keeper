import logging
import threading
from dataclasses import dataclass
from enum import Enum
from typing import NamedTuple

from pyspark.sql import DataFrame

from ice_keeper import make_null_safe_match_stmt
from ice_keeper.config import Config, TemplateName
from ice_keeper.stm import STL, Scope

from .schedule_entry import MaintenanceScheduleEntry

logger = logging.getLogger("ice-keeper")


class RewriteOutcome(Enum):
    """Values of the partition_health ``rewrite_outcome`` column; see ``PartitionHealth``."""

    HELPED = "helped"
    NO_GAIN = "no_gain"


class JoinedExpression(NamedTuple):
    """A SQL expression together with the ``left join`` clause (possibly empty) that it needs."""

    join: str
    expression: str


# Gate used without partition health to go on: every partition is evaluated.
EVALUATE_EVERY_PARTITION = JoinedExpression("", "true")


@dataclass(frozen=True)
class RewrittenPartitions:
    """The partitions whose rewrite completed in one optimization run of a spec.

    A partition counts only if its rewrite group's ``rewrite_data_files`` call returned with no
    failed files. Build one with ``none``, ``entire_table`` or ``in_view``.
    """

    # Temporary view with one row per rewritten partition filter, keyed by ``columns``.
    view_name: str | None
    columns: list[str]
    whole_table: bool = False

    @classmethod
    def no_partitions(cls) -> "RewrittenPartitions":
        return cls(view_name=None, columns=[])

    @classmethod
    def entire_table(cls) -> "RewrittenPartitions":
        return cls(view_name=None, columns=[], whole_table=True)

    @classmethod
    def in_view(cls, view_name: str, columns: list[str]) -> "RewrittenPartitions":
        return cls(view_name=view_name, columns=columns)

    def make_was_rewritten_stmt(self, partition_alias: str) -> JoinedExpression:
        """SQL boolean: whether the rewrite of the partition row ``partition_alias`` completed."""
        if self.view_name is None:
            return JoinedExpression("", "true" if self.whole_table else "false")
        join = f"""
            left join (select distinct {", ".join(self.columns)}, true as was_rewritten from {self.view_name}) as r
            on ({make_null_safe_match_stmt(partition_alias, "r", self.columns)})"""
        return JoinedExpression(join, "coalesce(r.was_rewritten, false)")


class PartitionHealth:
    """The partition_health table: one row per partition each time optimization rewrites part of its spec.

    It owns the meaning of ``rewrite_outcome`` and the rule the next run uses to decide which
    partitions to evaluate again (``make_needs_evaluation_stmt``):
    - ``null``: no rewrite of the partition completed in that run (not submitted, or it failed).
    - ``helped``: its rewrite completed and removed data files that existed before the run, or
      removed delete files. Files other writers added during the run don't affect this, because
      only files that existed before the run are counted. (Files other writers removed during the
      run do count, so their deletes can make a rewrite look helpful; that only delays the next
      evaluation until the partition changes again.)
    - ``no_gain``: its rewrite completed but removed none of those files. This includes a rewrite
      Iceberg found nothing to do for, and a commit Iceberg gave up on after its retries.
    A partition missing from the after summary (for example one that left the age window during
    the run) gets no outcome. ``optimized`` is true exactly when the outcome is ``helped``.
    """

    partition_table_lock = threading.RLock()
    _has_rewrite_outcome_column = False

    @classmethod
    def reset(cls) -> None:
        full_name = Config.instance().partition_health_table_name
        STL.sql_and_log(f"drop table if exists {full_name}", "Drop table")
        admin_table_notification_email = Config.instance().admin_table_notification_email
        # Ensures the base ends with a slash so the name is appended correctly
        table_location = Config.instance().get_table_location(full_name)
        template = Config.instance().load_template(TemplateName.PARTITION_HEALTH)
        sql = template.render(
            full_name=full_name,
            notification_email=admin_table_notification_email,
            location=table_location,
        )
        STL.sql_and_log(sql)

    @classmethod
    def has_rewrite_outcome_column(cls) -> bool:
        """Whether the table has the ``rewrite_outcome`` column. Read-only; see ``ensure_rewrite_outcome_column``."""
        with cls.partition_table_lock:
            if not cls._has_rewrite_outcome_column:
                full_name = Config.instance().partition_health_table_name
                cls._has_rewrite_outcome_column = "rewrite_outcome" in STL.get().table(full_name).columns
            return cls._has_rewrite_outcome_column

    @classmethod
    def ensure_rewrite_outcome_column(cls) -> None:
        """Add the ``rewrite_outcome`` column to a partition_health table created before it existed."""
        with cls.partition_table_lock:
            if not cls.has_rewrite_outcome_column():
                full_name = Config.instance().partition_health_table_name
                STL.sql_and_log(f"alter table {full_name} add columns (rewrite_outcome string)", "Add rewrite_outcome column")
                cls._has_rewrite_outcome_column = True

    def read(self, scope: Scope) -> DataFrame:
        sql_filter = scope.make_scoping_stmt()
        return STL.sql(f"select * from {Config.instance().partition_health_table_name}", "Read partition health").where(
            sql_filter
        )

    @classmethod
    def make_needs_evaluation_stmt(
        cls, mnt_props: MaintenanceScheduleEntry, current_max_seq: str, *, retry_partial_rewrites: bool
    ) -> JoinedExpression:
        """SQL deciding whether each partition (alias ``agg``) is worth evaluating for optimization again.

        A partition is evaluated when it has no completed rewrite in the past 30 days, or when it
        changed since that rewrite. With ``retry_partial_rewrites``, it is also evaluated when that
        rewrite helped but still left files that need rewriting, for example small files other
        writers added during the run. A retry ends as ``helped`` (it removed files again), as
        ``no_gain`` (which stops the retries), or fails and is tried again next run, as any failed
        rewrite is.

        Rows without an outcome are left out: partitions that weren't rewritten, rewrites that
        failed, and rows written before ``rewrite_outcome`` existed. A table without the column
        yet (diagnosing before the first optimization after an upgrade) evaluates every partition.

        Args:
            mnt_props: The table being diagnosed.
            current_max_seq: Column with the partition's current max file sequence number.
            retry_partial_rewrites: Use for binpack only. A sort rewrites every file of the partition,
                so its outcome is always ``helped`` and retrying it would sort the partition again on
                every run without ending.
        """
        if not cls.has_rewrite_outcome_column():
            return EVALUATE_EVERY_PARTITION
        join = f"""
            left join (
                select
                    partition_desc,
                    max_by(
                        named_struct(
                            'outcome', rewrite_outcome,
                            'max_seq', after.max_file_sequence_number,
                            'files_left_to_rewrite', after.num_files_targetted_for_rewrite
                        ),
                        start_time
                    ) as last_rewrite
                from {Config.instance().partition_health_table_name}
                where
                    catalog = '{mnt_props.catalog}'
                    and schema = '{mnt_props.schema}'
                    and table_name = '{mnt_props.table_name}'
                    and rewrite_outcome is not null
                    and start_time > now() - interval '30' days
                group by partition_desc
            ) ph
            on agg.partition_desc = ph.partition_desc"""
        retry_sql = ""
        if retry_partial_rewrites:
            retry_sql = f"""
                when ph.last_rewrite.outcome = '{RewriteOutcome.HELPED.value}'
                    and ph.last_rewrite.files_left_to_rewrite > 0 then true"""
        expression = f"""
            case
                when ph.last_rewrite is null then true
                when not ({current_max_seq} <=> ph.last_rewrite.max_seq) then true{retry_sql}
                else false
            end"""
        return JoinedExpression(join, expression)

    def write(
        self,
        before_view_name: str,
        after_view_name: str,
        mnt_props: MaintenanceScheduleEntry,
        rewritten: RewrittenPartitions,
    ) -> None:
        """Record the before/after health of every partition of a spec after an optimization run.

        The after view must count, per partition, the data files that already existed before the
        run (``n_files_from_baseline``, see ``DataFilesSummary.create_summary_stmt``).
        """
        self.ensure_rewrite_outcome_column()
        was_rewritten = rewritten.make_was_rewritten_stmt("b")
        insert_sql = f"""
            /* Writing health of partitions for table {mnt_props.full_name} */
            insert into {Config.instance().partition_health_table_name}
            select
                start_time, full_name, catalog, schema, table_name, partition_desc, partition_age,
                coalesce(rewrite_outcome = '{RewriteOutcome.HELPED.value}', false) as optimized,
                before, after, rewrite_outcome
            from (
                select
                    now() as start_time,
                    '{mnt_props.full_name}' as full_name,
                    '{mnt_props.catalog}' as catalog,
                    '{mnt_props.schema}' as schema,
                    '{mnt_props.table_name}' as table_name,
                    b.partition_desc as partition_desc,
                    b.partition_age as partition_age,
                    case
                        when not {was_rewritten.expression} then null
                        -- Missing from the after summary (e.g. it left the age window during the run): unknown.
                        when a.partition_desc is null then null
                        when (
                            a.n_files_from_baseline < b.n_files
                            or a.n_delete_files < b.n_delete_files
                        ) then '{RewriteOutcome.HELPED.value}'
                        else '{RewriteOutcome.NO_GAIN.value}'
                    end as rewrite_outcome,
                    struct(
                        b.n_files,
                        b.num_files_targetted_for_rewrite,
                        b.n_records,
                        b.avg_file_size,
                        b.min_file_size,
                        b.max_file_size,
                        b.sum_file_size,
                        b.corr,
                        b.max_file_sequence_number) as before,
                    struct(
                        a.n_files,
                        a.num_files_targetted_for_rewrite,
                        a.n_records,
                        a.avg_file_size,
                        a.min_file_size,
                        a.max_file_size,
                        a.sum_file_size,
                        a.corr,
                        a.max_file_sequence_number) as after

                from
                    {before_view_name} as b
                    left join {after_view_name} as a
                    on (b.partition_desc = a.partition_desc){was_rewritten.join}
            )
            """

        desc = f"Storing partition health information for table [{mnt_props.full_name}]"
        with self.partition_table_lock:
            STL.sql_and_log(insert_sql, desc)
