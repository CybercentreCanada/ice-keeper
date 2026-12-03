import logging

from ice_keeper.output import rows_log_debug
from ice_keeper.spec.partition_diagnosis_result import PartitionDiagnosisResult
from ice_keeper.spec.widening_rule import WideningRule
from ice_keeper.stm import STL
from ice_keeper.table import MaintenanceScheduleEntry, PartitionHealth, RewrittenPartitions

from .datafile_summary import DataFilesSummary

logger = logging.getLogger("ice-keeper")


class PartitionSummary:
    """Creates a summary of partition health, for diagnostics and optimization.

    This class is responsible for generating partition summaries and identifying
    which partitions need optimization. It uses cached views for staged evaluation.
    """

    def __init__(self, mnt_props: MaintenanceScheduleEntry, spec_id: int, widening_rule: None | WideningRule = None) -> None:
        """Initializes the PartitionSummary object."""
        self.mnt_props = mnt_props
        self.spec = mnt_props.partition_specs[spec_id]
        self.datafiles_summary = DataFilesSummary(self.mnt_props, self.spec, spec_id, widening_rule)

        # Create meaningful names for cached Spark views for easier identification in the Spark UI
        view_name_base = f"{self.mnt_props.catalog}_{self.mnt_props.schema}_{self.mnt_props.table_name}"
        self.summary_before_view_name = f"BEFORE_DIAGNOSIS_FOR_{view_name_base}"
        self.summary_after_view_name = f"AFTER_DIAGNOSIS_FOR_{view_name_base}"
        self.rewritten_view_name = f"REWRITTEN_FOR_{view_name_base}"
        self._has_after_views = False

        # Create and cache the initial partition summary
        self._create_and_cache(self.summary_before_view_name)

    def save_diff(
        self, partition_health: PartitionHealth, *, any_rewrite_started: bool, completed_groups: list[PartitionDiagnosisResult]
    ) -> None:
        """Store the results of the optimization to the partition health table.

        Args:
            partition_health: The partition health table to write to.
            any_rewrite_started: Whether any rewrite was started for this spec. Nothing is recorded otherwise.
            completed_groups: The rewrite groups whose rewrite completed with no failed files. Only
                their partitions get a rewrite outcome; see ``PartitionHealth``.
        """
        if not any_rewrite_started:
            return
        # Cache a new summary after optimization to ensure results are reusable
        self._has_after_views = True
        self._create_and_cache(self.summary_after_view_name, baseline_view_name=self.summary_before_view_name)
        rewritten = self._create_rewritten_view(completed_groups)
        partition_health.write(self.summary_before_view_name, self.summary_after_view_name, self.mnt_props, rewritten)

    def _create_rewritten_view(self, completed_groups: list[PartitionDiagnosisResult]) -> RewrittenPartitions:
        """Create a view with one row per partition filter whose rewrite completed."""
        if not completed_groups:
            return RewrittenPartitions.no_partitions()
        partition_filters = [partition_filter for group in completed_groups for partition_filter in group.partition_filters]
        if not partition_filters:
            # Unpartitioned table: the rewrite covered the whole table.
            return RewrittenPartitions.entire_table()
        # All groups of a spec are diagnosed at the same depth, so they share the same columns.
        columns = list(partition_filters[0].keys())
        schema = STL.sql(
            f"select {', '.join(columns)} from {self.summary_before_view_name} limit 0", "Get partition column types"
        ).schema
        rows = [tuple(partition_filter[column] for column in columns) for partition_filter in partition_filters]
        STL.get().createDataFrame(rows, schema).distinct().createOrReplaceTempView(self.rewritten_view_name)
        return RewrittenPartitions.in_view(self.rewritten_view_name, columns)

    def show(self, max_rows: int = 10000) -> None:
        """Displays partition summary rows for debugging.

        Args:
            max_rows (int): Maximum number of rows to display in logs. Defaults to 10,000.
        """
        qualifier = "binpack"
        if self.mnt_props.optimization_spec.is_zordered:
            qualifier = "zorder"
        elif self.mnt_props.optimization_spec.is_sorted():
            qualifier = "sorted"
        rows = STL.sql(f"select * from {self.summary_before_view_name}", "Retrieve rows from partition summary").take(max_rows)
        rows_log_debug(rows, f"Partition Summary of {self.mnt_props.full_name} for {qualifier} optimized table")

    def uncache_views(self) -> None:
        """Uncache the summary views, including the ones created by ``save_diff``."""
        if self._has_after_views:
            self._uncache_view(self.summary_after_view_name)
            STL.get().catalog.dropTempView(self.rewritten_view_name)
        self._uncache_view(self.summary_before_view_name)

    def _create_and_cache(self, view_name: str, baseline_view_name: str | None = None) -> None:
        """Creates and caches a temporary summary view, optionally counting files that existed in a baseline view."""
        sql = self.datafiles_summary.create_summary_stmt(baseline_view_name)
        df = STL.sql_and_log(sql, "Create temporary view")
        df.createOrReplaceTempView(view_name)
        STL.sql(f"cache table {view_name}", f"Caching table: {view_name}")

    def _uncache_view(self, view_name: str) -> None:
        """Uncache the temporary summary view.

        Args:
            view_name (str): The name of the view to uncache.
        """
        STL.sql(f"uncache table if exists {view_name}", f"Un-caching table: {view_name}")
