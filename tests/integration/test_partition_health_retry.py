"""Integration tests for the partition-health record and the gate that decides which partitions to evaluate again.

These run the real SQL in Spark:
- PartitionHealth.write and its ``rewrite_outcome`` column (helped / no_gain / null);
- the ``needs_evaluation`` gate in the data files summary, including how retries end;
- two real optimization runs, end to end.
"""

import datetime
from types import SimpleNamespace

import pytest
from pyspark.sql import Row

from ice_keeper import Action
from ice_keeper.config import Config
from ice_keeper.pool import TaskExecutor
from ice_keeper.stm import STL
from ice_keeper.table import MaintenanceSchedule, PartitionHealth, RewrittenPartitions
from ice_keeper.table.schedule_entry import IceKeeperTblProperty, MaintenanceScheduleEntry
from ice_keeper.task import ActionTaskFactory, PartitionSummary
from tests.test_common import SCOPE_WHERE_FULL_NAME, TEST_FULL_NAME
from tests.utils import create_generic_test_table, get_updated_mnt_props

EVENT_TIME = datetime.datetime(2025, 3, 3, 18, 33, 59, tzinfo=datetime.timezone.utc)


def create_small_files_table(executor: TaskExecutor, num_inserts: int = 1) -> MaintenanceScheduleEntry:
    create_generic_test_table(
        executor=executor,
        partitions_to_insert_into=[EVENT_TIME],
        partitioned_by="days(ts)",
        optimization_strategy="binpack",
        num_inserts=num_inserts,
        properties={
            IceKeeperTblProperty.MIN_PARTITION_TO_OPTIMIZE: "0d",
            IceKeeperTblProperty.MAX_PARTITION_TO_OPTIMIZE: "3000d",
            IceKeeperTblProperty.BINPACK_MIN_INPUT_FILES: "0",
        },
    )
    return get_updated_mnt_props()


def read_summary_row(mnt_props: MaintenanceScheduleEntry) -> Row:
    """Build a fresh data files summary and return the single partition's row."""
    summary = PartitionSummary(mnt_props, 0, None)
    try:
        rows = STL.sql(f"select * from {summary.summary_before_view_name}").collect()
    finally:
        summary.uncache_views()
    assert len(rows) == 1
    return rows[0]


def read_health_rows() -> list[Row]:
    return STL.sql(
        f"select partition_desc, optimized, rewrite_outcome, before.n_files as before_n_files, after.n_files as after_n_files "
        f"from {Config.instance().partition_health_table_name} where full_name = '{TEST_FULL_NAME}' order by start_time"
    ).collect()


def run_optimization(executor: TaskExecutor) -> None:
    tasks = ActionTaskFactory.make_tasks(Action.REWRITE_DATA_FILES, MaintenanceSchedule(SCOPE_WHERE_FULL_NAME))
    assert len(tasks) == 1
    executor.submit_tasks_and_wait(tasks)


@pytest.mark.integration
def test_two_optimization_runs_end_with_no_gain(executor: TaskExecutor) -> None:
    """Run 1 compacts the small files; run 2 retries the single small file left and stops there."""
    mnt_props = create_small_files_table(executor, num_inserts=6)
    assert read_summary_row(mnt_props).n_files > 1

    run_optimization(executor)
    first = read_health_rows()
    assert [(row.rewrite_outcome, row.optimized) for row in first] == [("helped", True)]
    assert first[0].after_n_files == 1
    # The one file left is still far below the target size, so the partition is retried once.
    assert read_summary_row(mnt_props).needs_evaluation is True

    run_optimization(executor)
    second = read_health_rows()
    # Iceberg doesn't rewrite a group holding a single file: the rewrite completes without gain.
    assert [(row.rewrite_outcome, row.optimized) for row in second] == [("helped", True), ("no_gain", False)]
    assert read_summary_row(mnt_props).needs_evaluation is False


def summary_view_sql(rows: list[tuple[str, int, int, int, int]]) -> str:
    """A minimal summary view; per partition: (ts_day, n_files, n_files_from_baseline, n_delete_files, max seq)."""
    values = ", ".join(
        f"(date '{day}', '{{\"ts_day\":\"{day}\"}}', 1, {n_files}L, 0L, 0L, 0d, 0d, 0d, 0d, 1d, {seq}L,"
        f" {n_files_from_baseline}L, {n_delete_files}L)"
        for day, n_files, n_files_from_baseline, n_delete_files, seq in rows
    )
    return (
        f"select * from values {values} as t(ts_day, partition_desc, partition_age, n_files, num_files_targetted_for_rewrite,"
        " n_records, avg_file_size, min_file_size, max_file_size, sum_file_size, corr, max_file_sequence_number,"
        " n_files_from_baseline, n_delete_files)"
    )


@pytest.mark.integration
def test_write_records_an_outcome_only_for_completed_rewrites() -> None:
    # A: compacted.                          B: rewritten, but nothing was removed (Iceberg had nothing to do).
    # C: appended to by another writer only. D: appended to while its own rewrite failed (not in the view).
    # E: compacted, then appended to by another writer before the after summary was taken.
    before = [
        ("2025-03-01", 10, 10, 0, 5),
        ("2025-03-02", 4, 4, 0, 5),
        ("2025-03-03", 4, 4, 0, 5),
        ("2025-03-04", 4, 4, 0, 5),
        ("2025-03-05", 10, 10, 0, 5),
    ]
    after = [
        ("2025-03-01", 1, 0, 0, 6),
        ("2025-03-02", 4, 4, 0, 5),
        ("2025-03-03", 6, 4, 0, 6),
        ("2025-03-04", 6, 4, 0, 6),
        ("2025-03-05", 13, 0, 0, 7),
    ]
    STL.sql(summary_view_sql(before)).createOrReplaceTempView("TEST_BEFORE")
    STL.sql(summary_view_sql(after)).createOrReplaceTempView("TEST_AFTER")
    STL.sql(
        "select * from values (date '2025-03-01'), (date '2025-03-02'), (date '2025-03-05') as t(ts_day)"
    ).createOrReplaceTempView("TEST_REWRITTEN")
    mnt_props = SimpleNamespace(full_name=TEST_FULL_NAME, catalog="local", schema="test", table_name="test")

    PartitionHealth().write(
        "TEST_BEFORE",
        "TEST_AFTER",
        mnt_props,  # type: ignore[arg-type]
        RewrittenPartitions.in_view("TEST_REWRITTEN", ["ts_day"]),
    )

    outcomes = {row.partition_desc: (row.rewrite_outcome, row.optimized) for row in read_health_rows()}
    assert outcomes == {
        '{"ts_day":"2025-03-01"}': ("helped", True),
        '{"ts_day":"2025-03-02"}': ("no_gain", False),
        '{"ts_day":"2025-03-03"}': (None, False),
        '{"ts_day":"2025-03-04"}': (None, False),
        '{"ts_day":"2025-03-05"}': ("helped", True),
    }


def insert_health_row(
    mnt_props: MaintenanceScheduleEntry,
    partition_desc: str,
    *,
    minutes_ago: int,
    outcome: str | None,
    after_seq: int,
    files_left_to_rewrite: int = 0,
) -> None:
    outcome_sql = "null" if outcome is None else f"'{outcome}'"
    stats = (
        "named_struct('n_files', {n_files}L, 'num_files_targetted_for_rewrite', {left}L, 'n_records', 0L,"
        " 'avg_file_size', 0d, 'min_file_size', 0d, 'max_file_size', 0d, 'sum_file_size', 0d, 'corr', 1d,"
        " 'max_file_sequence_number', {seq}L)"
    )
    STL.sql(
        f"""
        insert into {Config.instance().partition_health_table_name}
        select
            now() - interval {minutes_ago} minutes,
            '{mnt_props.full_name}', '{mnt_props.catalog}', '{mnt_props.schema}', '{mnt_props.table_name}',
            '{partition_desc}', 1, coalesce({outcome_sql} = 'helped', false),
            {stats.format(n_files=10, left=0, seq=after_seq - 1)},
            {stats.format(n_files=10, left=files_left_to_rewrite, seq=after_seq)},
            {outcome_sql}
        """
    )


@pytest.mark.integration
def test_partition_without_history_is_evaluated(executor: TaskExecutor) -> None:
    mnt_props = create_small_files_table(executor)
    assert read_summary_row(mnt_props).needs_evaluation is True


@pytest.mark.integration
@pytest.mark.parametrize(
    ("history", "expected"),
    [
        pytest.param([{"outcome": "no_gain"}], False, id="rewrite without gain stops retries"),
        pytest.param(
            [{"outcome": "helped", "files_left_to_rewrite": 3}],
            True,
            id="rewrite that helped but left files to rewrite is retried",
        ),
        pytest.param(
            [{"outcome": "helped", "files_left_to_rewrite": 0}],
            False,
            id="finished rewrite is not retried",
        ),
        pytest.param(
            [
                {"outcome": "helped", "files_left_to_rewrite": 3, "minutes_ago": 120},
                {"outcome": "no_gain", "minutes_ago": 60},
            ],
            False,
            id="retry without gain ends the retries",
        ),
        pytest.param(
            [{"outcome": "helped", "seq_delta": -1, "minutes_ago": 120}, {"outcome": None, "minutes_ago": 60}],
            True,
            id="change by another writer leaves no outcome, so the new data is evaluated",
        ),
        pytest.param([{"outcome": None}], True, id="rows without an outcome are ignored"),
    ],
)
def test_needs_evaluation_follows_last_rewrite_outcome(
    executor: TaskExecutor,
    history: list[dict],
    expected: bool,  # noqa: FBT001
) -> None:
    mnt_props = create_small_files_table(executor)
    row = read_summary_row(mnt_props)

    for entry in history:
        insert_health_row(
            mnt_props,
            row.partition_desc,
            minutes_ago=entry.get("minutes_ago", 60),
            outcome=entry["outcome"],
            after_seq=row.max_file_sequence_number + entry.get("seq_delta", 0),
            files_left_to_rewrite=entry.get("files_left_to_rewrite", 0),
        )

    assert read_summary_row(mnt_props).needs_evaluation is expected


@pytest.mark.integration
def test_older_table_is_diagnosed_without_changes_then_upgraded_by_optimization(executor: TaskExecutor) -> None:
    mnt_props = create_small_files_table(executor)
    # One insert writes a single file, which Iceberg won't rewrite: the run below ends as no_gain.
    assert read_summary_row(mnt_props).n_files == 1
    full_name = Config.instance().partition_health_table_name
    STL.sql(f"alter table {full_name} drop column rewrite_outcome")
    PartitionHealth._has_rewrite_outcome_column = False

    # Diagnosing reads partition health but must not alter the table.
    assert read_summary_row(mnt_props).needs_evaluation is True
    assert "rewrite_outcome" not in STL.get().table(full_name).columns

    run_optimization(executor)
    assert "rewrite_outcome" in STL.get().table(full_name).columns
    assert [row.rewrite_outcome for row in read_health_rows()] == ["no_gain"]
