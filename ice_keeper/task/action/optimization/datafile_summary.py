import logging
from abc import ABC, abstractmethod

from jinja2 import Template
from pyspark.sql.functions import pandas_udf
from pyspark.sql.types import BinaryType
from typing_extensions import override

from ice_keeper import IceKeeperTblProperty, make_null_safe_match_stmt
from ice_keeper.spec import PartitionSpecification, WideningRule
from ice_keeper.stm import STL
from ice_keeper.table import EVALUATE_EVERY_PARTITION, MaintenanceScheduleEntry, PartitionHealth
from ice_keeper.zorder_udf import zorder2Tuple

from .datafiles_bounds import Bounds, BoundsBinpack, BoundsSort, BoundsZorderSort

logger = logging.getLogger("ice-keeper")


class DataFiles(ABC):
    def __init__(
        self,
        mnt_props: MaintenanceScheduleEntry,
        spec: PartitionSpecification,
    ) -> None:
        """Base class for selecting data file to optimize."""
        self.mnt_props = mnt_props
        self.spec = spec

    @abstractmethod
    def make_data_files_stmt(self) -> str:
        """Abstract method to fetch the SQL statement for retrieving data files.

        Returns:
            str: SQL statement for fetching data files.
        """

    @abstractmethod
    def get_min_partition_to_optimize(self) -> tuple[str, int]:
        """Abstract method to fetch the minimum partition for optimization."""

    @abstractmethod
    def get_max_partition_to_optimize(self) -> tuple[str, int]:
        """Abstract method to fetch the maximum partition for optimization."""


class DataFilesBinpack(DataFiles):
    @override
    def get_min_partition_to_optimize(self) -> tuple[str, int]:
        return self.mnt_props.min_partition_to_optimize

    @override
    def get_max_partition_to_optimize(self) -> tuple[str, int]:
        return self.mnt_props.max_partition_to_optimize

    @override
    def make_data_files_stmt(self) -> str:
        """Generate a SQL query to retrieve data files for binpacking optimization.

        We query .entries instead of .files to access file_sequence_number, which is
        not available in .files. We filter out deleted entries (status != 2) to get
        only live files, matching the behavior of .files.

        Iceberg manifest entry status values:
          0 = EXISTING (file was already there, still live)
          1 = ADDED (file was added in this snapshot)
          2 = DELETED (file was removed)

        Returns:
            str: SQL query for fetching relevant data files.
        """
        return f"""
            select
                {self.spec.make_alias_stmt()},
                content,
                record_count,
                file_size_in_bytes,
                file_sequence_number,
                readable_metrics,
                false as is_data_file_from_widening_src_partition
            from
                (
                    select
                        file_sequence_number,
                        readable_metrics,
                        data_file.*
                    from
                        {self.mnt_props.full_name}.entries
                    where
                        status != 2
                )
        """


class DataFilesSort(DataFiles):
    @override
    def get_min_partition_to_optimize(self) -> tuple[str, int]:
        return self.mnt_props.min_partition_to_optimize

    @override
    def get_max_partition_to_optimize(self) -> tuple[str, int]:
        return self.mnt_props.max_partition_to_optimize

    @override
    def make_data_files_stmt(self) -> str:
        """Generate a SQL query to retrieve data files for sorting optimization.

        We query .entries instead of .files to access file_sequence_number, which is
        not available in .files. We filter out deleted entries (status != 2) to get
        only live files, matching the behavior of .files.

        Iceberg manifest entry status values:
          0 = EXISTING (file was already there, still live)
          1 = ADDED (file was added in this snapshot)
          2 = DELETED (file was removed)

        Returns:
            str: SQL query for fetching relevant data files.
        """
        return f"""
            select
                {self.spec.make_alias_stmt()},
                content,
                record_count,
                file_size_in_bytes,
                file_sequence_number,
                readable_metrics,
                false as is_data_file_from_widening_src_partition
            from
                (
                    select
                        file_sequence_number,
                        readable_metrics,
                        data_file.*
                    from
                        {self.mnt_props.full_name}.entries
                    where
                        status != 2
                )
        """


class DataFilesWideningSort(DataFiles):
    def __init__(self, mnt_props: MaintenanceScheduleEntry, spec: PartitionSpecification, widening_rule: WideningRule) -> None:
        """Initialize for sorting operations based on widening rules."""
        super().__init__(mnt_props, spec)
        self.widening_rule = widening_rule
        self._sanity_check_widening_rule_preconditions()

    def _sanity_check_widening_rule_preconditions(self) -> None:
        """Validate preconditions for the widening rewrite operation.

        Ensures that settings like partition depth meet the requirements of the current
        optimization strategy.

        Raises:
            Exception: If the required preconditions for widening are not met.
        """
        if (
            self.mnt_props.optimize_partition_depth != -1
            and self.mnt_props.optimize_partition_depth < self.widening_rule.partition_depth_required
        ):
            msg = (
                f"Widening partition in table '{self.mnt_props.full_name}': The table is configured with "
                f"an '{IceKeeperTblProperty.OPTIMIZE_PARTITION_DEPTH}' of {self.mnt_props.optimize_partition_depth}, "
                f"which is insufficient for the widening rule. The rule requires a minimum "
                f"'optimize_partition_depth' of {self.widening_rule.partition_depth_required}. "
                f"Running a rewrite with an insufficient partition depth may lead to unintended side effects."
            )
            raise Exception(msg)
        if not self.spec.is_partitioned:
            msg = f"Widening partition in table {self.mnt_props.full_name}, however widening partition spec is not partitioned."
            raise Exception(msg)

        if not self.widening_rule.dst_widening:
            msg = f"Widening rule for table {self.mnt_props.full_name} does not match any destination partition spec."
            raise Exception(msg)
        if not self.widening_rule.src_widening:
            msg = f"Widening rule for table {self.mnt_props.full_name} does not match any source partition spec."
            raise Exception(msg)

    @override
    def get_min_partition_to_optimize(self) -> tuple[str, int]:
        return self.mnt_props.widening_rule_min_partition_to_widen

    @override
    def get_max_partition_to_optimize(self) -> tuple[str, int]:
        return self.mnt_props.widening_rule_max_partition_to_widen

    @override
    def make_data_files_stmt(self) -> str:
        """Generate an SQL query to fetch data files for widening sort optimization.

        This method generates a query to retrieve data files for optimization based on the
        widening rule. The optimization involves the destination partition of the widening rule,
        which means selecting data files from the destination partition `spec_id`.

        For the widening rule, data files from the source partition
        (`widening_rule.src_widening.partition_spec.spec_id`) must also be considered.
        However, not all files from the source partition are selected — only those
        that meet the criteria specified by the widening rule (`widening_rule.filter_expr`).

        Therefore, this query combines:
        1. Data files from the destination partition.
        2. A filtered subset of data files from the source partition, based on
        the widening rule. These source data files are re-labeled with the
        `spec_id` of the destination partition.

        The result is a list of data files associated with the destination partition.
        This ensures that the widening rule includes files from both the destination and relevant
        source partitions for optimization.

        We query .entries instead of .files to access file_sequence_number, which is
        not available in .files. We filter out deleted entries (status != 2) to get
        only live files, matching the behavior of .files.

        Iceberg manifest entry status values:
          0 = EXISTING (file was already there, still live)
          1 = ADDED (file was added in this snapshot)
          2 = DELETED (file was removed)

        Returns:
            str: SQL query for retrieving and processing data files according to the
                widening rule criteria.
        """
        return f"""
            (
                select
                    {self.spec.make_alias_stmt()},
                    content,
                    record_count,
                    file_size_in_bytes,
                    file_sequence_number,
                    readable_metrics,
                    false as is_data_file_from_widening_src_partition
                from
                    (
                        select
                            file_sequence_number,
                            readable_metrics,
                            data_file.*
                        from
                            {self.mnt_props.full_name}.entries
                        where
                            status != 2
                    )
            )
            union all
            (
                select
                    {self._make_partition_widening_stmt()},
                    content,
                    record_count,
                    file_size_in_bytes,
                    file_sequence_number,
                    readable_metrics,
                    true as is_data_file_from_widening_src_partition
                from
                    (
                        select
                            file_sequence_number,
                            readable_metrics,
                            data_file.*
                        from
                            {self.mnt_props.full_name}.entries
                        where
                            status != 2
                    )
                where
                    spec_id = {self.widening_rule.src_widening.partition_spec.spec_id}
                    and {self.widening_rule.filter_expr}
            )
            """

    def _make_partition_widening_stmt(self) -> str:
        """Generate SQL expression for partition widening based on the rules.

        Returns:
            str: SQL statement for partition aliasing with widening expressions, if applicable.
        """
        dst_widening_expr = self.widening_rule.make_diagnosis_widening_expr_stmt()
        dst_widening_partition = self.widening_rule.dst_widening.partition

        alias_stmts: list[str] = [f"{self.widening_rule.dst_widening.partition_spec.spec_id} as spec_id"]
        alias_stmts.extend(
            [
                f"{dst_widening_expr} as {dst_widening_partition.partition_field_alias}"
                if partition == dst_widening_partition
                else f"partition.{partition.transformation.partition_field_escaped} as {partition.partition_field_alias}"
                for partition in self.spec.partition_list
            ]
        )
        return ",".join(alias_stmts)


class DataFilesSummary:
    def __init__(
        self, mnt_props: MaintenanceScheduleEntry, spec: PartitionSpecification, spec_id: int, widening_rule: None | WideningRule
    ) -> None:
        """Initialize the data file summary process for optimization diagnostics."""
        self.mnt_props = mnt_props
        self.spec = spec
        self.spec_id = spec_id
        assert mnt_props.optimization_spec.is_binpack() or mnt_props.optimization_spec.is_sorted()
        self.bounds: Bounds = BoundsBinpack(mnt_props)
        self.datafiles: DataFiles = DataFilesBinpack(mnt_props, self.spec)
        self.has_widening_rule = widening_rule is not None
        if mnt_props.optimization_spec.is_sorted():
            self.bounds = BoundsZorderSort(mnt_props) if mnt_props.optimization_spec.is_zordered else BoundsSort(mnt_props)
            if widening_rule:
                self.datafiles = DataFilesWideningSort(mnt_props, self.spec, widening_rule)
            else:
                self.datafiles = DataFilesSort(mnt_props, self.spec)
        elif widening_rule:
            msg = f"Widening partition in table {mnt_props.full_name}, however table is configured to be binpacked which is not supported yet."
            raise Exception(msg)

    @staticmethod
    def _filter_for_hour_partition(partition_field_alias: str, unit: str, min_amount: int, max_amount: int) -> str:
        """Filter for HourTransformation: partition values are hours-since-epoch integers."""
        if unit == "hour":
            current_hour = "cast(unix_timestamp(current_timestamp()) / 3600 as bigint)"
            return f"{partition_field_alias} >= ({current_hour} - {max_amount}) and {partition_field_alias} <= ({current_hour} - {min_amount})"
        if unit == "day":
            # Keep the predicate on the raw hour partition column for better pushdown.
            lower_hour_bound = f"cast(unix_timestamp(current_date() - interval {max_amount} day) / 3600 as bigint)"
            upper_hour_bound = (
                f"cast(unix_timestamp(current_date() - interval {min_amount} day + interval 1 day) / 3600 as bigint) - 1"
            )
            return f"{partition_field_alias} >= {lower_hour_bound} and {partition_field_alias} <= {upper_hour_bound}"
        if unit in {"month", "year"}:
            lower_hour_bound = f"cast(unix_timestamp(current_timestamp() - interval {max_amount} {unit}) / 3600 as bigint)"
            upper_hour_bound = f"cast(unix_timestamp(current_timestamp() - interval {min_amount} {unit}) / 3600 as bigint)"
            return f"{partition_field_alias} >= {lower_hour_bound} and {partition_field_alias} <= {upper_hour_bound}"
        return "1=1"

    @staticmethod
    def _filter_for_day_partition(partition_field_alias: str, unit: str, min_amount: int, max_amount: int) -> str:
        """Filter for DayTransformation: partition values are dates."""
        if unit == "hour":
            # Day partition values are dates. Convert hour offsets to date bounds.
            min_bound = f"cast(current_timestamp() - interval {max_amount} hour as date)"
            max_bound = f"cast(current_timestamp() - interval {min_amount} hour as date)"
            return f"{partition_field_alias} >= {min_bound} and {partition_field_alias} <= {max_bound}"
        if unit == "day":
            return f"{partition_field_alias} >= (current_date() - interval {max_amount} day) and {partition_field_alias} <= (current_date() - interval {min_amount} day)"
        if unit in {"month", "year"}:
            min_bound = f"cast(current_timestamp() - interval {max_amount} {unit} as date)"
            max_bound = f"cast(current_timestamp() - interval {min_amount} {unit} as date)"
            return f"{partition_field_alias} >= {min_bound} and {partition_field_alias} <= {max_bound}"
        return "1=1"

    @staticmethod
    def _filter_for_month_partition(partition_field_alias: str, unit: str, min_amount: int, max_amount: int) -> str:
        """Filter for MonthTransformation: partition values are months-since-epoch integers."""
        if unit == "day":
            lower_ts = f"(current_date() - interval {max_amount} day)"
            upper_ts = f"(current_date() - interval {min_amount} day)"
        elif unit in {"hour", "month", "year"}:
            lower_ts = f"(current_timestamp() - interval {max_amount} {unit})"
            upper_ts = f"(current_timestamp() - interval {min_amount} {unit})"
        else:
            return "1=1"
        month_index = "cast(months_between(cast(date_trunc('month', {ts}) as date), date '1970-01-01') as int)"
        lower_month_bound = month_index.format(ts=lower_ts)
        upper_month_bound = month_index.format(ts=upper_ts)
        return f"{partition_field_alias} >= {lower_month_bound} and {partition_field_alias} <= {upper_month_bound}"

    @staticmethod
    def _filter_for_year_partition(partition_field_alias: str, unit: str, min_amount: int, max_amount: int) -> str:
        """Filter for YearTransformation: partition values are years-since-epoch integers (year - 1970).

        Iceberg's year transform assigns partition_value = year(ts) - 1970 (already the floor).
        Both bounds use this same formula — no +1 adjustment for the lower bound.
        """
        if unit == "year":
            current_year = "(year(current_timestamp()) - 1970)"
            return f"{partition_field_alias} >= ({current_year} - {max_amount}) and {partition_field_alias} <= ({current_year} - {min_amount})"
        if unit in {"hour", "day", "month"}:
            lower_ts = f"(current_timestamp() - interval {max_amount} {unit})"
            upper_ts = f"(current_timestamp() - interval {min_amount} {unit})"
            lower_year_bound = f"(year({lower_ts}) - 1970)"
            upper_year_bound = f"(year({upper_ts}) - 1970)"
            return f"{partition_field_alias} >= {lower_year_bound} and {partition_field_alias} <= {upper_year_bound}"
        return "1=1"

    @staticmethod
    def _filter_for_identity_partition(partition_field_alias: str, unit: str, min_amount: int, max_amount: int) -> str:
        """Filter for identity temporal columns: partition values are raw timestamps or dates."""
        if unit == "hour":
            min_bound = f"(current_timestamp() - interval {max_amount} hour)"
            max_bound = f"(current_timestamp() - interval {min_amount} hour)"
            return (
                f"cast({partition_field_alias} as timestamp) >= {min_bound}"
                f" and cast({partition_field_alias} as timestamp) <= {max_bound}"
            )
        if unit == "day":
            return (
                f"cast({partition_field_alias} as date) >= (current_date() - interval {max_amount} day)"
                f" and cast({partition_field_alias} as date) <= (current_date() - interval {min_amount} day)"
            )
        if unit in {"month", "year"}:
            min_bound = f"(current_timestamp() - interval {max_amount} {unit})"
            max_bound = f"(current_timestamp() - interval {min_amount} {unit})"
            return (
                f"cast({partition_field_alias} as timestamp) >= {min_bound}"
                f" and cast({partition_field_alias} as timestamp) <= {max_bound}"
            )
        return "1=1"

    @staticmethod
    def _build_temporal_filter(
        partition_field_alias: str, transformation_type: str, unit: str, min_amount: int, max_amount: int
    ) -> str:
        """Build the SQL WHERE clause for a temporal partition bound.

        Semantics (INCLUSIVE on both ends):
          - Include partitions where age is in [min_amount, max_amount] (in the given unit).
          - min_amount = minimum age  (skip partitions newer than this)
          - max_amount = maximum age  (skip partitions older than this)

        Dispatches to a per-transformation helper so each partition type's
        bound logic stays isolated and independently readable.
        """
        _dispatch = {
            "HourTransformation": DataFilesSummary._filter_for_hour_partition,
            "DayTransformation": DataFilesSummary._filter_for_day_partition,
            "MonthTransformation": DataFilesSummary._filter_for_month_partition,
            "YearTransformation": DataFilesSummary._filter_for_year_partition,
        }
        handler = _dispatch.get(transformation_type, DataFilesSummary._filter_for_identity_partition)
        return handler(partition_field_alias, unit, min_amount, max_amount)

    def make_partition_filter_stmt(self) -> str:
        """Create a filter to consider only partitions within the specified bounds.

        This method generates a filter based on partition bounds in the table, ensuring
        that only partitions fitting within the configured range are considered for optimization.

        The filter is applied directly to the partition column in its native format:
        - For hour partitions: bounds are calculated as hours since epoch
        - For day partitions: bounds are calculated as dates
        - For other temporal partitions: bounds are calculated in the appropriate unit

        All calculations are done in SQL for visibility in logs.

        If no temporal partition exists in the partitioning scheme
        (e.g., bucket(category), truncate(category), or identity(category)), the filter will include all partitions.

        Additionally, if the table uses a temporal column as a sub-partition (e.g., category, days(ingestion_time)),
        the function raises an exception because this schema is not supported for diagnostics. Temporal sub-partitions
        create ambiguities in determining partition age, which can lead to improper optimizations.
        """
        filter_stmt = "1=1"
        if self.spec.is_partitioned:
            # If the base partition (first-level partition) is temporal (e.g., days or hours),
            # create a filter based on the partition bounds.
            if self.spec.get_base_partition().is_temporal_transformation() or self.spec.get_base_partition().is_temporal_column():
                min_unit, min_amount = self.datafiles.get_min_partition_to_optimize()
                _, max_amount = self.datafiles.get_max_partition_to_optimize()
                unit = min_unit  # min_unit == max_unit (validated by schedule_entry)

                base_partition = self.spec.get_base_partition()
                partition_field_alias = base_partition.partition_field_alias
                transformation_type = type(base_partition.transformation).__name__

                filter_stmt = self._build_temporal_filter(
                    partition_field_alias, transformation_type, unit, min_amount, max_amount
                )
            else:
                # The first partition is not temporal. Check if any sub-partitions are temporal.
                # Unsupported case: a temporal partition as a secondary partition.
                for p in self.spec.partition_list:
                    if p.is_temporal_transformation():
                        msg = (
                            f"Unable to optimize table because the temporal partition is not the first one:"
                            f"[{self.spec}] is not supported. Temporal partitions must be the first in order."
                        )
                        raise Exception(msg)
                # If no partitions are temporal, all partitions are assumed to be categorical
                # (e.g., bucket, truncate, or identity). In this case, partition filtering does not apply.

        return filter_stmt

    @staticmethod
    def _parse_interval(value: str) -> tuple[str, int]:
        """Parse a relative time string (e.g. '1d', '24h', '3M', '1Y') into a parsed interval."""
        if not value or len(value) < 2:  # noqa: PLR2004
            msg = f"Invalid interval '{value!r}'. Expected a non-empty string like '1d', '24h', '3M', or '1Y'."
            raise ValueError(msg)
        unit_map = {
            "h": "hour",
            "d": "day",
            "m": "month",
            "y": "year",
        }
        suffix = value[-1].lower()
        if suffix not in unit_map:
            msg = f"Unsupported interval suffix '{suffix}' in '{value}'. Expected one of: {list(unit_map.keys())}"
            raise ValueError(msg)
        amount = value[:-1]
        if not (amount.isdigit() or (amount.startswith("-") and amount[1:].isdigit())):
            msg = f"Invalid interval amount '{amount}' in '{value}'. Expected an integer."
            raise ValueError(msg)
        unit = unit_map[suffix]
        return (unit, int(amount))

    def _format_bytes_stmt(self, bytes_column: str) -> str:
        return f"""concat(
            round({bytes_column} / power(1024, floor(log(1024, greatest({bytes_column}, 1)))), 2),
            ' ',
            element_at(array('B', 'KB', 'MB', 'GB', 'TB', 'PB'), cast(floor(log(1024, greatest({bytes_column}, 1))) as int) + 1)
        )"""

    def _make_target_file_size_stmt(self) -> str:
        """Generate the SQL case statement for target file size based on partition size thresholds."""
        if not self.mnt_props.is_dynamic_target_file_size_bytes:
            return str(self.mnt_props.target_file_size_bytes)

        # Auto target file size requires each sub-partition to be optimized independently,
        # so optimize-partition-depth must be greater or equal to the number of partition levels, or be -1
        # (dynamic grouping) which already analyses each sub-partition individually.
        num_partition_levels = len(self.spec.partition_list)
        configured_depth = self.mnt_props.optimize_partition_depth
        if self.spec.is_partitioned and not (configured_depth == -1 or configured_depth >= num_partition_levels):
            msg = (
                f"Auto target file size (ice-keeper.optimization-target-file-size-bytes=-1) requires "
                f"ice-keeper.optimize-partition-depth to equal the number of partition levels or be -1 (dynamic grouping). "
                f"Current depth is {configured_depth} but the table has {num_partition_levels} partition level(s)."
            )
            raise ValueError(msg)
        # Target file size based on size of partition from 16MB files up to 1GB.
        # +-----------------------+----------------+----------------------+------------------------+-----------------------------+----------------------------+
        # |num_partitions_in_table|table_total_size|table_total_file_count|partition_size_threshold|partition_num_files_threshold|recommended_target_file_size|
        # +-----------------------+----------------+----------------------+------------------------+-----------------------------+----------------------------+
        # |300                    |75.0 GB         |4800                  |256.0 MB                |16                           |16.0 MB                     |
        # |300                    |300.0 GB        |9600                  |1.0 GB                  |32                           |32.0 MB                     |
        # |300                    |1.17 TB         |19200                 |4.0 GB                  |64                           |64.0 MB                     |
        # |300                    |4.69 TB         |38400                 |16.0 GB                 |128                          |128.0 MB                    |
        # |300                    |18.75 TB        |76800                 |64.0 GB                 |256                          |256.0 MB                    |
        # |300                    |75.0 TB         |153600                |256.0 GB                |512                          |512.0 MB                    |
        # |300                    |300.0 TB        |307200                |1.0 TB                  |1024                         |1.0 GB                      |
        # +-----------------------+----------------+----------------------+------------------------+-----------------------------+----------------------------+
        return """
        case
        when sum_file_size < 16L * 16 * 1048576 then 16L * 1048576
        when sum_file_size < 32L * 32 * 1048576 then 32L * 1048576
        when sum_file_size < 64L * 64 * 1048576 then 64L * 1048576
        when sum_file_size < 128L * 128 * 1048576 then 128L * 1048576
        when sum_file_size < 256L * 256 * 1048576 then 256L * 1048576
        when sum_file_size < 512L * 512 * 1048576 then 512L * 1048576
        else 1024L * 1048576 end
        """

    def create_summary_stmt(self, baseline_view_name: str | None = None) -> str:
        """Generate an SQL query for creating a partition diagnostics summary.

        This method generates a complex SQL query to analyze the health and optimization
        readiness of partitions in a table. The query includes metrics such as correlation
        factors, the number of files to optimize, and flags to determine optimization needs.

        Iceberg's ``rewrite_data_files`` uses a min/max file size of ``0.75x`` and
        ``1.8x`` the target file size. Files outside this range are candidates for
        rewrite. However, when the procedure terminates, it's possible that some files
        will still be outside this range. Iceberg tries its best to create files near
        the desired target size, but there is no guarantee.

        To be more lenient, ice-keeper uses a ``0.50x`` to ``2x`` range. Any file
        outside this range is counted toward ``num_files_targetted_for_rewrite``.

        Args:
            baseline_view_name: A summary taken earlier (before a rewrite). When given, the
                ``n_files_from_baseline`` column counts each partition's data files that already
                existed in that summary, by file sequence number, so files added since then don't
                count. Otherwise it is null.

        Returns:
            str: The generated SQL query for analyzing partition health and optimization readiness.

        Notes:
            - The target file size is dynamically calculated based on partition size thresholds
              if not explicitly set.
            - The method relies on several helper methods to generate specific SQL fragments,
              such as grouping, bounds, and age filters.
            - The diagnosis step (see ``PartitionDiagnosis``) consumes the summary view
              produced by this query and returns ``PartitionDiagnosisResult`` rows. Those
              results always contain ``partition_age`` and ``target_file_size``. For
              partitioned tables the result also includes a ``partition_filters`` column
              (an array of structs). For unpartitioned tables ``partition_filters`` is
              absent and defaults to an empty list.

            Example output structure:

            Data file summary: Not partitioned
            ┏━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━┳━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━┳━━━━━━┳━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━┓
            ┃ spec_id ┃ partition_age ┃ partition_desc  ┃ n_files ┃ num_files_targetted_for_rewrite ┃ n_records ┃ target_file_size ┃ avg_file_size      ┃ min_file_size ┃ max_file_size ┃ sum_file_size ┃ num_files_to_widen ┃ corr ┃ corr_threshold ┃ n_delete_files ┃ n_delete_records ┃ should_sort ┃ should_binpack ┃
            ┡━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━╇━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━╇━━━━━━╇━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━┩
            │ 0       │ 0             │ not partitioned │ 176     │ 176                             │ 79992     │ 536870912        │ 13150.352272727272 │ 13118         │ 13211         │ 2314462       │ 0                  │ 1.0  │ 1.00           │ 0              │ 0                │ False       │ True           │
            └─────────┴───────────────┴─────────────────┴─────────┴─────────────────────────────────┴───────────┴──────────────────┴────────────────────┴───────────────┴───────────────┴───────────────┴────────────────────┴──────┴────────────────┴────────────────┴──────────────────┴─────────────┴────────────────┘

            Diagnosis result (no partition_filters column — defaults to [])
            ┏━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━┓
            ┃ partition_age ┃ target_file_size ┃
            ┡━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━┩
            │ 0             │ 536870912        │
            └───────────────┴──────────────────┘

            Data file summary: Partitioned by hour
            ┏━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━┳━━━━━━┳━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━┓
            ┃ spec_id ┃ partition_time      ┃ submission_ts_hour ┃ partition_age ┃ partition_desc                ┃ n_files ┃ num_files_targetted_for_rewrite ┃ n_records ┃ target_file_size ┃ avg_file_size ┃ min_file_size ┃ max_file_size ┃ sum_file_size ┃ num_files_to_widen ┃ corr ┃ corr_threshold ┃ n_delete_files ┃ n_delete_records ┃ should_sort ┃ should_binpack ┃
            ┡━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━╇━━━━━━╇━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━┩
            │ 0       │ 2025-03-03 18:00:00 │ 483618             │ 1             │ {"submission_ts_hour":483618} │ 8       │ 8                               │ 79992     │ 536870912        │ 247131.25     │ 246909        │ 247565        │ 1977050       │ 0                  │ 1.0  │ 1.00           │ 0              │ 0                │ False       │ True           │
            └─────────┴─────────────────────┴────────────────────┴───────────────┴───────────────────────────────┴─────────┴─────────────────────────────────┴───────────┴──────────────────┴───────────────┴───────────────┴───────────────┴───────────────┴────────────────────┴──────┴────────────────┴────────────────┴──────────────────┴─────────────┴────────────────┘

            Diagnosis result (fixed depth=1)
            ┏━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┓
            ┃ partition_age ┃ target_file_size ┃ partition_filters               ┃
            ┡━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┩
            │ 1             │ 536870912        │ [{submission_ts_hour: 483618}]  │
            └───────────────┴──────────────────┴──────────────────────────────────┘

            Data file summary: Partitioned by day and bucket
            ┏━━━━━━━━━┳━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━┳━━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━┳━━━━━━┳━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━┓
            ┃ spec_id ┃ partition_time ┃ ts_day     ┃ id_bucket ┃ partition_age ┃ partition_desc                        ┃ n_files ┃ num_files_targetted_for_rewrite ┃ n_records ┃ target_file_size ┃ avg_file_size ┃ min_file_size ┃ max_file_size ┃ sum_file_size ┃ num_files_to_widen ┃ corr ┃ corr_threshold ┃ n_delete_files ┃ n_delete_records ┃ should_sort ┃ should_binpack ┃
            ┡━━━━━━━━━╇━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━╇━━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━╇━━━━━━╇━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━┩
            │ 0       │ 2025-03-03     │ 2025-03-03 │ 2         │ 1             │ {"ts_day":"2025-03-03","id_bucket":2} │ 8       │ 8                               │ 26801     │ 536870912        │ 86378.125     │ 85472         │ 87719         │ 691025        │ 0                  │ 1.0  │ 1.00           │ 0              │ 0                │ False       │ True           │
            │ 0       │ 2025-03-03     │ 2025-03-03 │ 1         │ 1             │ {"ts_day":"2025-03-03","id_bucket":1} │ 8       │ 8                               │ 26305     │ 536870912        │ 84802.25      │ 83224         │ 86171         │ 678418        │ 0                  │ 1.0  │ 1.00           │ 0              │ 0                │ False       │ True           │
            │ 0       │ 2025-03-03     │ 2025-03-03 │ 0         │ 1             │ {"ts_day":"2025-03-03","id_bucket":0} │ 8       │ 8                               │ 26886     │ 536870912        │ 86628.75      │ 83885         │ 88055         │ 693030        │ 0                  │ 1.0  │ 1.00           │ 0              │ 0                │ False       │ True           │
            └─────────┴────────────────┴────────────┴───────────┴───────────────┴───────────────────────────────────────┴─────────┴─────────────────────────────────┴───────────┴──────────────────┴───────────────┴───────────────┴───────────────┴───────────────┴────────────────────┴──────┴────────────────┴────────────────┴──────────────────┴─────────────┴────────────────┘

            Diagnosis result (fixed depth=1, groups by ts_day only)
            ┏━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━┓
            ┃ partition_age ┃ target_file_size ┃ partition_filters     ┃
            ┡━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━┩
            │ 1             │ 536870912        │ [{ts_day:2025-03-03}] │
            └───────────────┴──────────────────┴───────────────────────┘

            Diagnosis result (fixed depth=2, groups by ts_day and id_bucket)
            ┏━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┓
            ┃ partition_age ┃ target_file_size ┃ partition_filters                   ┃
            ┡━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┩
            │ 1             │ 536870912        │ [{ts_day:2025-03-03, id_bucket: 2}] │
            │ 1             │ 536870912        │ [{ts_day:2025-03-03, id_bucket: 1}] │
            │ 1             │ 536870912        │ [{ts_day:2025-03-03, id_bucket: 0}] │
            └───────────────┴──────────────────┴─────────────────────────────────────┘

            Diagnosis result (dynamic grouping, depth=-1, all buckets fit in one group)
            ┏━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┓
            ┃ partition_age ┃ target_file_size ┃ dynamic_optimization_grouping_label                              ┃ partition_filters                                                                                ┃
            ┡━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━┩
            │ 1             │ 536870912        │ partition_age:1 target_file_size:536870912 optimization_group:0  │ [{ts_day:2025-03-03, id_bucket: 0}, {ts_day:2025-03-03, id_bucket: 1}, {ts_day:2025-03-03, ...}] │
            └───────────────┴──────────────────┴──────────────────────────────────────────────────────────────────┴──────────────────────────────────────────────────────────────────────────────────────────────────┘

        """
        if self.mnt_props.optimization_spec.is_zordered:
            # Register UDF in this new Spark session. We are using it to diagnose the table.
            udf = pandas_udf(zorder2Tuple, returnType=BinaryType())  # type: ignore[call-overload]
            STL.get().udf.register("zorder2Tuple", udf)

        # Define the SQL template
        sql_template = Template("""
            -- Diagnosing partitioned table '{{ table_name }}' for optimization
            -- All data files to consider for optimization.
            with data_files as (
                {{ data_files_stmt }}
            ),
            data_files_with_partition_time as (
                select
                    {% if partition_time_alias_stmt %}
                    {{ partition_time_alias_stmt }},
                    {% endif %}
                    *
                from
                    data_files
            ),
            -- Add the lower/upper bound to each data file. Note these bounds are dependent on the optimization strategy sort/zorder.
            data_files_with_bounds as (
                select
                    {{ grouping_stmt }},
                    content,
                    record_count,
                    file_size_in_bytes,
                    file_sequence_number,
                    readable_metrics,
                    {{ lower_bounds_expr }} as the_lower_bound,
                    {{ upper_bounds_expr }} as the_upper_bound,
                    is_data_file_from_widening_src_partition
                from
                    data_files_with_partition_time
            ),
            -- Give data files a rank number based on the ordering of their bounds.
            ranked_data_files as (
                select
                    {{ grouping_stmt }},
                    content,
                    record_count,
                    file_size_in_bytes,
                    file_sequence_number,
                    row_number() over (partition by {{ grouping_stmt }} order by the_lower_bound) rn1,
                    row_number() over (partition by {{ grouping_stmt }} order by the_upper_bound) rn2,
                    is_data_file_from_widening_src_partition
                from
                    data_files_with_bounds
                where
                    spec_id = {{ spec_id }}
            ),
            file_stats_per_partition as (
                select
                    {{ grouping_stmt }},
                    content,
                    record_count,
                    file_size_in_bytes,
                    file_sequence_number,
                    rn1,
                    rn2,
                    is_data_file_from_widening_src_partition,
                    -- Aggregations for content = 0 (data files)
                    count_if(content = 0) over (partition by {{ grouping_stmt }}) as n_files,
                    coalesce(
                        sum(case when content = 0 then file_size_in_bytes end) over (partition by {{ grouping_stmt }}),
                        0
                    ) as sum_file_size
                from
                    ranked_data_files
            ),
            target_file_size_per_partition as (
                select
                    {{ grouping_stmt }},
                    content,
                    record_count,
                    file_size_in_bytes,
                    file_sequence_number,
                    rn1,
                    rn2,
                    is_data_file_from_widening_src_partition,
                    n_files,
                    sum_file_size,
                    {{ target_file_size_stmt }} as target_file_size,
                    {{ corr_threshold_expr }} as corr_threshold
                from
                    file_stats_per_partition
            ),
            {% if baseline_view_name %}
            -- Each partition's newest file sequence number in the baseline summary.
            target_file_size_per_partition_with_baseline as (
                select
                    t.*,
                    baseline.max_file_sequence_number as baseline_max_file_sequence_number
                from
                    target_file_size_per_partition t
                    left join {{ baseline_view_name }} baseline
                    on ({{ baseline_join_stmt }})
            ),
            {% endif %}
            agg_data_files as (
                select -- Aggregate the metrics per partition.
                    {{ grouping_stmt }},

                    {% if is_partitioned %}
                    dense_rank() over(order by {{ base_column_name_stmt }} desc) as partition_age,
                    {{ to_json_stmt }} as partition_desc,
                    {% else %}
                    0 as partition_age, -- If there are no partitions, we can consider all data files to be in a single partition with age 0.
                    'not partitioned' as partition_desc,
                    {% endif %}

                    first(n_files) as n_files,
                    sum(if(content = 0, record_count, null)) as n_records, -- Aggregations of data files (content = 0)
                    avg(if(content = 0, file_size_in_bytes, null)) as avg_file_size,
                    min(if(content = 0, file_size_in_bytes, null)) as min_file_size,
                    max(if(content = 0, file_size_in_bytes, null)) as max_file_size,
                    first(sum_file_size) as sum_file_size,

                    first(target_file_size) as target_file_size,
                    first(corr_threshold) as corr_threshold,

                    count_if(
                        content = 0 and
                        (file_size_in_bytes < target_file_size * 0.50 or file_size_in_bytes > target_file_size * 2.0)
                    ) as num_files_targetted_for_rewrite,

                    count_if(
                        content = 0 and
                        is_data_file_from_widening_src_partition = true
                    ) as num_files_to_widen,

                    cast(
                        case when count_if(content = 0) <= 1 then 1
                        else coalesce(corr(rn1, rn2), 1)
                    end as float) as corr, -- Calculate correlation factor. defaulting null values to 1,  if only a single file in partition, set corr to 1

                    count_if(content > 0) as n_delete_files, -- Aggregations for content > 0 (delete files)

                    sum(case when content > 0 then record_count else 0 end) as n_delete_records,

                    max(file_sequence_number) as max_file_sequence_number,

                    {% if baseline_view_name %}
                    count_if(content = 0 and file_sequence_number <= baseline_max_file_sequence_number) as n_files_from_baseline
                    {% else %}
                    cast(null as bigint) as n_files_from_baseline
                    {% endif %}
                from
                    {% if baseline_view_name %}
                    target_file_size_per_partition_with_baseline
                    {% else %}
                    target_file_size_per_partition
                    {% endif %}
                group by
                    {{ grouping_stmt }}
            ),
            -- Add should optimize flags to the aggregate.
            aggregated_should_optimize as (
                select
                    {{ grouping_stmt }},
                    partition_age,
                    partition_desc,
                    n_files,
                    num_files_targetted_for_rewrite,
                    n_records,
                    target_file_size,
                    max_file_sequence_number,
                    n_files_from_baseline,
                    avg_file_size,
                    min_file_size,
                    max_file_size,
                    sum_file_size,
                    num_files_to_widen,
                    corr,
                    corr_threshold,
                    n_delete_files,
                    n_delete_records,
                    {% if is_binpack %}
                    -- Determine necessity for binpacking based on number of rewritten files or delete files
                    -- When the number of files is high we want to avoid rewriting partitions with a low percentage of files to rewrite,
                    -- as the overhead of rewriting may not be worth the benefits. On the other hand, if there are delete files present,
                    -- it is often beneficial to rewrite the partition to clean up those delete files, even if the percentage of files to rewrite is low.
                    -- binpack if more than 10% of files are targetted for rewrite and more than {{ binpack_min_input_files }} files are targetted for rewrite, or if there are any delete files.
                    (
                    (1.0 * num_files_targetted_for_rewrite) / n_files > 0.10
                    and num_files_targetted_for_rewrite > {{ binpack_min_input_files }}
                    )
                    or n_delete_files > 0
                    or num_files_to_widen > 0 as should_optimize,
                    {% else %}
                    -- Determine necessity for sorting based on correlation threshold or delete files
                    (corr < corr_threshold or n_delete_files > 0 or num_files_to_widen > 0) as should_optimize,
                    {% endif %}
                    {{ format_sum_file_size }} as partition_size_h,
                    {{ format_avg_file_size }} as avg_file_size_h,
                    {{ format_target_file_size }} as target_file_size_h,
                    n_files as current_partition_num_files,
                    ceil(sum_file_size / target_file_size) as estimated_partition_num_files,
                    sum(n_files) over(partition by partition_age) as current_num_files_per_age,
                    sum(ceil(sum_file_size / target_file_size)) over(partition by partition_age) as estimated_num_files_per_age
                from
                    agg_data_files
                {% if partition_filter_stmt  %}
                where
                    {{ partition_filter_stmt }}
                {% endif %}
                {% if order_by %}
                order by
                    {{ order_by }}
                {% endif %}
            )

            {% if not has_widening_rule %}
            , final as (
                select agg.*,
                       -- Whether the partition is worth evaluating again; see PartitionHealth.
                       -- should_optimize still decides whether it is actually rewritten.
                       {{ needs_evaluation_expr }} as needs_evaluation
                from aggregated_should_optimize agg
                {{ needs_evaluation_join }}
            )
            {% else %}
            , final as (select * from aggregated_should_optimize)
            {% endif %}

            select * from final
        """)

        partition_filter_stmt = self.make_partition_filter_stmt()
        base_column_name_stmt = self.spec.get_base_partition().partition_field_alias if self.spec.is_partitioned else ""
        partition_time_alias_stmt = self.spec.make_partition_time_alias_stmt()
        # Only rendered without a widening rule, which skips the gate.
        needs_evaluation = EVALUATE_EVERY_PARTITION
        if not self.has_widening_rule:
            needs_evaluation = PartitionHealth.make_needs_evaluation_stmt(
                self.mnt_props,
                "agg.max_file_sequence_number",
                retry_partial_rewrites=self.mnt_props.optimization_spec.is_binpack(),
            )

        # Render the SQL query with all required variables
        return sql_template.render(
            is_partitioned=self.spec.is_partitioned,
            partition_time_alias_stmt=partition_time_alias_stmt,
            spec_id=self.spec_id,
            to_json_stmt=self.spec.make_to_json_stmt(),
            table_name=self.mnt_props.full_name,
            grouping_stmt=self.spec.make_grouping_stmt(),
            corr_threshold_expr=self.bounds.make_corr_threshold_expr_stmt(),
            data_files_stmt=self.datafiles.make_data_files_stmt(),
            lower_bounds_expr=self.bounds.make_lower_bounds_expr_stmt(),
            upper_bounds_expr=self.bounds.make_upper_bounds_expr_stmt(),
            target_file_size_stmt=self._make_target_file_size_stmt(),
            base_column_name_stmt=base_column_name_stmt,
            binpack_min_input_files=self.mnt_props.binpack_min_input_files,
            partition_filter_stmt=partition_filter_stmt,
            order_by=self.spec.make_order_stmt(),
            format_sum_file_size=self._format_bytes_stmt("sum_file_size"),
            format_avg_file_size=self._format_bytes_stmt("avg_file_size"),
            format_target_file_size=self._format_bytes_stmt("target_file_size"),
            is_binpack=self.mnt_props.optimization_spec.is_binpack(),
            has_widening_rule=self.has_widening_rule,
            needs_evaluation_join=needs_evaluation.join,
            needs_evaluation_expr=needs_evaluation.expression,
            baseline_view_name=baseline_view_name,
            baseline_join_stmt=make_null_safe_match_stmt("t", "baseline", self.spec.grouping_columns()),
        )
