import logging
import threading
import time
from concurrent.futures import Future, wait
from typing import Any

from pyspark.sql.types import StructType
from typing_extensions import override

from ice_keeper import Action, ActionWarning
from ice_keeper.config import Config
from ice_keeper.spec import WideningRule
from ice_keeper.spec.partition_diagnosis_result import PartitionDiagnosisResult
from ice_keeper.stm import STL
from ice_keeper.table import PartitionHealth
from ice_keeper.task import SparkTask
from ice_keeper.task.action.action import ActionStrategy, ActionTask
from ice_keeper.task.task import SubTaskExecutor

from .optimization_partition import SubOptimizationStrategy
from .partition_diagnostic import PartitionDiagnosis, PartitionSummary

logger = logging.getLogger("ice-keeper")


class OptimizationStrategy(ActionStrategy):
    """Strategy for optimizing partition health by compacting data files in an Iceberg table.

    This strategy evaluates partition health and applies compaction (via rewrite_data_files) to partitions
    that do not meet the defined health thresholds.
    """

    @override
    @classmethod
    def get_action(cls) -> Action:
        """Returns the specific action type for the Optimization strategy."""
        return Action.REWRITE_DATA_FILES

    @override
    def task_description(self, full_name: str) -> str:
        """Returns a human-readable description of the optimization task.

        Args:
            full_name (str): Fully qualified name of the table.

        Returns:
            str: Task description indicating the table being optimized.
        """
        return f"Optimizing table: {full_name}"

    @override
    def check_should_execute_action(self) -> bool:
        """Determines whether the optimization action should proceed.

        Conditions:
        - `should_optimize` in maintenance properties must be enabled.
        - The table must be recently modified.
        - Validates the compaction strategy (binpack or sort) is configured.
        - Ensures the sorted columns exist in the table schema, if sorting is configured.

        Raises:
            Exception: If any required configuration or column is invalid.

        Returns:
            bool: True if the action should be executed, otherwise False.
        """
        should_execute = False
        if self.mnt_props.should_optimize:
            # Check if the table was recently modified
            if self._is_table_recently_modified():
                # Validate widening rule, if any. Raises exception if incorrectly configured.
                self.create_widening_rule_if_any()

                # Ensure a compaction strategy is configured
                if not self.mnt_props.optimization_spec.is_binpack() and not self.mnt_props.optimization_spec.is_sorted():
                    msg = f"{self.mnt_props.full_name} is configured for optimization but no compaction strategy is specified."
                    raise Exception(msg)

                # Ensure sorted columns exist if sorting is configured
                if self.mnt_props.optimization_spec.is_sorted():
                    missing_columns = [
                        column_name
                        for column_name in self.mnt_props.optimization_spec.sorted_column_names
                        if not self._sorted_column_exists(column_name)
                    ]
                    if missing_columns:
                        missing_str = ", ".join(f"[{col}]" for col in missing_columns)
                        msg = f"{self.mnt_props.full_name} is configured to sort columns {missing_str} but these columns do not exist."
                        raise Exception(msg)

                should_execute = True
            else:
                logger.debug("No recent changes detected; skipping optimization for table %s", self.mnt_props.full_name)
        else:
            logger.debug("Optimization is disabled; skipping %s", self.mnt_props.full_name)

        if not should_execute:
            self.disable_journaling()
        return should_execute

    @override
    def prepare_statement_to_execute(self) -> str:
        """Not applicable for this strategy as it does not prepare a SQL statement."""
        return ""

    @override
    def execute_statement(self, sub_executor: SubTaskExecutor, sql_stm: str) -> dict[str, Any]:
        """Executes the optimization strategy by evaluating partition health and optimizing partitions.

        This function identifies partition specs to optimize and processes them using
        the applicable compaction strategy (binpack or sorted).

        Args:
            sub_executor (SubTaskExecutor): The task execution context.
            sql_stm (str): Not used for optimization but required to match method signature.

        Returns:
            dict[str, Any]: An empty dictionary as the parent does not require journaling.

        Raises:
            ActionWarning: If the optimization time quota was exceeded.
        """
        self.find_and_optimize_specs(sub_executor)
        # Disable parent journaling if all tasks were successfully executed
        self.disable_journaling()
        return {}

    def find_and_optimize_specs(self, sub_executor: SubTaskExecutor) -> None:
        """Optimize every partition spec of the table within the table's time quota.

        The quota is shared fairly between specs: each spec may use an equal slice of the
        time that is still left when it starts, and time a spec doesn't use rolls over to
        the specs after it. This stops the first spec (usually the default spec) from using
        the whole quota and leaving the other specs unoptimized forever. A spec that starts
        always gets at least one rewrite; a spec whose turn comes after the quota is used up
        is skipped and listed in the warning.

        Raises:
            ActionWarning: If some partition groups were not processed because the quota ran out.
        """
        unique_spec_ids = self._find_specs_to_optimize()
        quota_seconds = self.mnt_props.optimization_quota_hours * 3600
        start_time = time.monotonic()
        quota_deadline = start_time + quota_seconds
        unprocessed_notes: list[str] = []  # One note per spec with partition groups left unprocessed

        for index, spec_id in enumerate(unique_spec_ids):
            now = time.monotonic()
            remaining_seconds = quota_deadline - now
            if remaining_seconds <= 0:
                unprocessed_notes.append(f"spec_id {spec_id} (not started)")
                continue
            spec_deadline = now + remaining_seconds / (len(unique_spec_ids) - index)

            logger.debug("START Optimizing spec_id: %s -> %s", spec_id, self.mnt_props.partition_specs[spec_id])
            started: list[SubOptimizationStrategy] = []
            widening_rule = self.get_widening_rule(spec_id)
            # Collect partition summary for the spec_id
            summary = PartitionSummary(self.mnt_props, spec_id, widening_rule)
            summary.show(10000)

            try:
                # Diagnose the partitions for optimization opportunities
                diagnosis = PartitionDiagnosis(self.mnt_props, spec_id, widening_rule)

                partitions_to_optimize = diagnosis.find_partitions_to_optimize(summary)
                if len(partitions_to_optimize) > 0:
                    # Filled in as rewrites start, so partial progress is recorded even if something raises.
                    self._execute_sub_tasks(sub_executor, partitions_to_optimize, spec_id, spec_deadline, started)
                    if len(started) < len(partitions_to_optimize):
                        unprocessed_notes.append(
                            f"spec_id {spec_id} ({len(partitions_to_optimize) - len(started)} of "
                            f"{len(partitions_to_optimize)} partition groups)"
                        )
                else:
                    logger.debug("All partitions in spec_id: %s are healthy", spec_id)
            except BaseException:
                # Record partial progress, without letting a second error hide this one.
                self._record_partition_health(summary, started, raise_errors=False)
                raise
            self._record_partition_health(summary, started, raise_errors=True)
            logger.debug("END Optimizing spec_id: %s", spec_id)

        if unprocessed_notes:
            elapsed = time.monotonic() - start_time
            msg = (
                f"Optimization time quota ({quota_seconds / 3600:.1f}h) for table {self.mnt_props.full_name} ran out "
                f"after {elapsed / 3600:.1f}h, counting each spec's share of it; "
                f"partition groups not processed: {', '.join(unprocessed_notes)}"
            )
            raise ActionWarning(msg)

    def _record_partition_health(
        self, summary: PartitionSummary, started: list[SubOptimizationStrategy], *, raise_errors: bool
    ) -> None:
        """Save the partition health of a spec and release its cached views.

        Args:
            summary: The spec's partition summary.
            started: The rewrites started for the spec; only those that succeeded get an outcome.
            raise_errors: False while another error is already propagating: a failure to save is
                then logged instead of raised, so it doesn't hide the original error.
        """
        succeeded = [strategy.partition_diagnosis for strategy in started if strategy.succeeded]
        try:
            try:
                summary.save_diff(PartitionHealth(), any_rewrite_started=bool(started), completed_groups=succeeded)
            finally:
                summary.uncache_views()
        except Exception:
            if raise_errors:
                raise
            logger.exception("Could not record partition health for table %s after an earlier error", self.mnt_props.full_name)

    def diagnose_partition_specs(self) -> None:
        unique_spec_ids = self._find_specs_to_optimize()
        for spec_id in unique_spec_ids:
            spec = self.mnt_props.partition_specs[spec_id]
            partition_summary: PartitionSummary | None = None
            try:
                logger.debug(
                    "START Diagnosing spec_id: %s -> %s",
                    spec_id,
                    spec,
                )
                widening_rule = self.get_widening_rule(spec_id)
                partition_summary = PartitionSummary(self.mnt_props, spec_id, widening_rule)
                partition_summary.show()
                diagnosis = PartitionDiagnosis(self.mnt_props, spec_id, widening_rule)
                diagnosis.find_partitions_to_optimize(partition_summary)
            except Exception:
                logger.exception("Failed diagnosing spec_id: %s -> %s", spec_id, spec)
            finally:
                if partition_summary:
                    partition_summary.uncache_views()
                logger.debug("END Diagnosing spec_id: %s -> %s", spec_id, spec)

    def create_widening_rule_if_any(self) -> None | WideningRule:
        """Attach a widening rule to the partition specs, if defined in the table configuration.

        Widening rules are used to handle partition transitions, such as day to month partitions.
        """
        rule = None
        if (
            self.mnt_props.widening_rule_src_partition
            or self.mnt_props.widening_rule_dst_partition
            or self.mnt_props.widening_rule_select_criteria
        ):
            rule = WideningRule(
                self.mnt_props.partition_specs,
                self.mnt_props.widening_rule_src_partition,
                self.mnt_props.widening_rule_dst_partition,
                self.mnt_props.get_widening_rule_required_partition_columns(),
                self.mnt_props.widening_rule_select_criteria,
            )
        return rule

    def get_widening_rule(self, spec_id: int) -> None | WideningRule:
        rule = self.create_widening_rule_if_any()
        if rule and rule.spec_id == spec_id:
            return rule
        return None

    def _execute_sub_tasks(
        self,
        sub_executor: SubTaskExecutor,
        partitions_to_optimize: list[PartitionDiagnosisResult],
        spec_id: int,
        deadline: float,
        started: list[SubOptimizationStrategy],
    ) -> None:
        """Rewrite the partition groups in order, keeping up to N rewrites running at a time.

        N is ``Config.optimization_group_concurrency``, capped at the shared sub-task pool size;
        widening rewrites always run one at a time. A new rewrite starts as soon as one finishes,
        until the deadline passes; the first rewrite always starts, so the spec makes progress.
        Rewrites that have started run to completion, so a run can overshoot the deadline by
        its slowest rewrite. Returns once every started rewrite has finished.

        Args:
            sub_executor: The task execution context.
            partitions_to_optimize: Partition groups to rewrite, most beneficial first.
            spec_id: The partition spec being optimized.
            deadline: Monotonic time after which no new rewrite is started.
            started: Receives the strategy of every rewrite as it starts. Each strategy's
                ``succeeded`` flag says whether its rewrite finished with no failed files.
        """
        widening_rule = self.get_widening_rule(spec_id)
        concurrency = 1
        if not widening_rule:
            concurrency = min(Config.instance().optimization_group_concurrency, sub_executor.max_concurrent_subtasks)
        free_slots = threading.Semaphore(concurrency)
        running: list[Future[None]] = []
        try:
            for diagnosis in partitions_to_optimize:
                free_slots.acquire()  # Wait until fewer than `concurrency` rewrites are running.
                if started and time.monotonic() >= deadline:
                    free_slots.release()
                    logger.info(
                        "Optimization time share used up for table %s; stopping partition processing in spec_id: %s "
                        "after %s of %s partition groups",
                        self.mnt_props.full_name,
                        spec_id,
                        len(started),
                        len(partitions_to_optimize),
                    )
                    return
                strategy = SubOptimizationStrategy(diagnosis, spec_id, self.mnt_props, widening_rule)
                try:
                    future = sub_executor.submit_subtask(SparkTask(ActionTask(strategy, self.mnt_props)))
                except BaseException:
                    free_slots.release()
                    raise
                started.append(strategy)
                future.add_done_callback(lambda _future: free_slots.release())
                running.append(future)
        finally:
            wait(running)

    def _find_specs_to_optimize(self) -> list[int]:
        """Identify distinct spec IDs to optimize.

        The function collects spec IDs from the table's data files and combines them
        with any spec IDs that are defined in widening rules.

        This function makes sure to process partition specs that have a widening rule first.
        This is important to pick up unsorted files from the source partition and move them to the destination.

        Returns:
            list[int]: A list of unique spec IDs to optimize.
        """
        sql = f"select distinct spec_id from {self.mnt_props.full_name}.data_files"
        spec_id_rows = STL.sql(sql, "Finding spec IDs to optimize").collect()

        spec_ids_with_data_files = {row.spec_id for row in spec_id_rows}
        unique_spec_ids = list(spec_ids_with_data_files)

        rule = self.create_widening_rule_if_any()
        widening_rule_dst_spec_id = None
        if rule:
            widening_rule_dst_spec_id = rule.spec_id

        # Ensure the widening rule's destination spec id is first, if there is no widening rule then make sure the default spec ID is included first
        if self.mnt_props.partition_specs.default_spec_id in unique_spec_ids:
            unique_spec_ids.remove(self.mnt_props.partition_specs.default_spec_id)
        if widening_rule_dst_spec_id in unique_spec_ids:
            unique_spec_ids.remove(widening_rule_dst_spec_id)

        unique_spec_ids.insert(0, self.mnt_props.partition_specs.default_spec_id)
        if widening_rule_dst_spec_id is not None and widening_rule_dst_spec_id not in unique_spec_ids:
            unique_spec_ids.insert(0, widening_rule_dst_spec_id)

        logger.debug("Partition specs to optimize: %s", unique_spec_ids)

        # Validate that all spec IDs exist in the metadata
        for spec_id in unique_spec_ids:
            try:
                self.mnt_props.partition_specs[spec_id]
            except KeyError as key_error:
                msg = f"Partition spec id found: {spec_id} does not exist in the list of partition specs in metadata."
                raise Exception(msg) from key_error
        return unique_spec_ids

    def _sorted_column_exists(self, column: str) -> bool:
        """Verify that a column exists in the table schema.

        Supports nested columns by handling dot notation for structured schema types.

        Args:
            column (str): The column to check, supports nested fields with dot notation.

        Returns:
            bool: True if the column exists, False otherwise.
        """
        field_hierarchy = [field.strip("`") for field in column.split(".")]  # Remove backticks
        schema: StructType = STL.sql(f"select * from {self.mnt_props.full_name}", "Getting schema").schema

        for field_name in field_hierarchy:
            if field_name not in schema.fieldNames():
                return False
            field = schema[field_name]
            if isinstance(field.dataType, StructType):  # Handle nested schema
                schema = field.dataType
        return True
