"""Unit tests for how optimization orders, runs and time-limits partition-group rewrites.

These tests replace Spark with fakes, so they check scheduling decisions and generated SQL only:
- groups are ordered by files fixed per GiB rewritten, so a quota cuts off the least valuable work;
- dynamic grouping only packs partitions of the same priority tier together;
- the time quota is shared between partition specs instead of being used up by the first one;
- up to N rewrites run at a time, capped by the sub-task pool, and a new one starts as one finishes;
- only groups whose rewrite completed are passed on to the partition health record.
The partition-health SQL itself runs in Spark in tests/integration/test_partition_health_retry.py.
"""

import re
import threading
import time
from collections.abc import Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import date
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from pyiceberg.types import IntegerType, TimestampType

from ice_keeper import ActionWarning
from ice_keeper.config import Config
from ice_keeper.spec.partition_diagnosis_result import PartitionDiagnosisResult
from ice_keeper.spec.partition_spec import Partition, PartitionSpecification
from ice_keeper.spec.transformation import BucketTransformation, DayTransformation
from ice_keeper.table.partition_health import PartitionHealth, RewrittenPartitions
from ice_keeper.task.action.optimization import optimization as optimization_module
from ice_keeper.task.action.optimization import partition_summary as partition_summary_module
from ice_keeper.task.action.optimization.optimization import OptimizationStrategy
from ice_keeper.task.action.optimization.partition_diagnostic import PartitionDiagnosis
from ice_keeper.task.action.optimization.partition_summary import PartitionSummary

SECONDS_PER_GROUP = 20 * 60


class FakeClock:
    def __init__(self) -> None:
        self.now = 0.0

    def monotonic(self) -> float:
        return self.now


class FakeRewrite:
    """Stands in for SubOptimizationStrategy; groups whose filter id is in ``failing_ids`` don't complete."""

    failing_ids: set[int] = set()

    def __init__(self, diagnosis: PartitionDiagnosisResult, _spec_id: int, _mnt_props: object, _rule: object) -> None:
        self.partition_diagnosis = diagnosis
        self.succeeded = diagnosis.partition_filters[0]["id"] not in self.failing_ids


class FakeSubExecutor:
    """Base for the fake executors: optimization only submits sub-tasks, it never executes tasks directly."""

    max_concurrent_subtasks = 8

    def execute_task(self, task: object) -> None:  # pragma: no cover - not used
        raise NotImplementedError


class SequentialSubExecutor(FakeSubExecutor):
    """Runs each sub-task as it is submitted, as if each took SECONDS_PER_GROUP."""

    def __init__(self, clock: FakeClock, max_concurrent_subtasks: int = 8) -> None:
        self.clock = clock
        self.max_concurrent_subtasks = max_concurrent_subtasks
        self.submitted: list[object] = []

    def submit_subtask(self, sub_task: object) -> Future[None]:
        self.submitted.append(sub_task)
        self.clock.now += SECONDS_PER_GROUP
        future: Future[None] = Future()
        future.set_result(None)
        return future


class ThreadedSubExecutor(FakeSubExecutor):
    """Runs sub-tasks on real threads and records how many ran at the same time."""

    def __init__(self, max_concurrent_subtasks: int = 8) -> None:
        self.max_concurrent_subtasks = max_concurrent_subtasks
        self.pool = ThreadPoolExecutor(max_workers=10)
        self.lock = threading.Lock()
        self.running = 0
        self.max_running = 0
        self.finished = 0

    def _run(self) -> None:
        with self.lock:
            self.running += 1
            self.max_running = max(self.max_running, self.running)
        time.sleep(0.05)
        with self.lock:
            self.running -= 1
            self.finished += 1

    def submit_subtask(self, _sub_task: object) -> Future[None]:
        return self.pool.submit(self._run)


def make_groups(n: int) -> list[PartitionDiagnosisResult]:
    return [PartitionDiagnosisResult(partition_age=1, target_file_size=1, partition_filters=[{"id": i}]) for i in range(n)]


def make_mnt_props(**attributes: Any) -> MagicMock:
    mnt_props = MagicMock(full_name="cat.sch.tbl", catalog="cat", schema="sch", table_name="tbl")
    for name, value in attributes.items():
        setattr(mnt_props, name, value)
    return mnt_props


@pytest.fixture
def clock() -> Iterator[FakeClock]:
    fake = FakeClock()
    with patch.object(optimization_module.time, "monotonic", fake.monotonic):
        yield fake


@pytest.fixture
def strategy() -> Iterator[OptimizationStrategy]:
    strategy = OptimizationStrategy(make_mnt_props(optimization_quota_hours=1))
    FakeRewrite.failing_ids = set()
    with (
        patch.object(optimization_module, "SubOptimizationStrategy", FakeRewrite),
        patch.object(optimization_module, "ActionTask", MagicMock()),
        patch.object(optimization_module, "SparkTask", side_effect=lambda task: MagicMock(wrapped=task)),
        patch.object(strategy, "get_widening_rule", return_value=None),
    ):
        yield strategy


def run_specs(
    strategy: OptimizationStrategy,
    groups_per_spec: dict[int, int],
    sub_executor: SequentialSubExecutor,
    summary_class: MagicMock | None = None,
) -> None:
    """Run find_and_optimize_specs with fake diagnoses and a fake PartitionSummary class."""
    diagnoses = {spec_id: make_groups(n) for spec_id, n in groups_per_spec.items()}

    def make_diagnosis(_mnt_props: MagicMock, spec_id: int, _rule: None) -> MagicMock:
        diagnosis = MagicMock()
        diagnosis.find_partitions_to_optimize.return_value = diagnoses[spec_id]
        return diagnosis

    with (
        patch.object(strategy, "_find_specs_to_optimize", return_value=list(groups_per_spec)),
        patch.object(optimization_module, "PartitionSummary", summary_class or MagicMock()),
        patch.object(optimization_module, "PartitionHealth", MagicMock()),
        patch.object(optimization_module, "PartitionDiagnosis", side_effect=make_diagnosis),
    ):
        strategy.find_and_optimize_specs(sub_executor)


def test_quota_is_shared_between_specs(strategy: OptimizationStrategy, clock: FakeClock) -> None:
    """A 1h quota with two specs of 20-minute groups: the first spec must not starve the second."""
    sub_executor = SequentialSubExecutor(clock)
    with pytest.raises(ActionWarning) as warning:
        run_specs(strategy, {9: 5, 3: 5}, sub_executor)

    # Spec 9 gets half of 60 min: groups start at t=0 and t=20, then t=40 is past its 30 min share.
    # Spec 3 gets the remaining 20 min: one group at t=40.
    # Before the fix spec 9 ran 3 groups and spec 3 never started.
    assert len(sub_executor.submitted) == 3
    message = str(warning.value)
    assert "spec_id 9 (3 of 5 partition groups)" in message
    assert "spec_id 3 (4 of 5 partition groups)" in message


def test_unused_share_rolls_over_to_later_specs(strategy: OptimizationStrategy, clock: FakeClock) -> None:
    sub_executor = SequentialSubExecutor(clock)
    with pytest.raises(ActionWarning) as warning:
        run_specs(strategy, {9: 1, 3: 5}, sub_executor)

    # Spec 9 uses 20 of its 30 min; spec 3 then has 40 min: groups at t=20 and t=40.
    assert len(sub_executor.submitted) == 3
    assert "spec_id 9" not in str(warning.value)
    assert "spec_id 3 (3 of 5 partition groups)" in str(warning.value)


def test_spec_is_skipped_when_quota_is_already_used_up(strategy: OptimizationStrategy, clock: FakeClock) -> None:
    """A first rewrite always runs, so it can overrun the quota; later specs are then skipped, not run."""
    strategy.mnt_props.optimization_quota_hours = 0.25  # 15 min, less than one 20 min rewrite
    sub_executor = SequentialSubExecutor(clock)
    with pytest.raises(ActionWarning) as warning:
        run_specs(strategy, {9: 2, 3: 2}, sub_executor)

    assert len(sub_executor.submitted) == 1
    assert "spec_id 9 (1 of 2 partition groups)" in str(warning.value)
    assert "spec_id 3 (not started)" in str(warning.value)


def test_no_warning_when_everything_fits(strategy: OptimizationStrategy, clock: FakeClock) -> None:
    sub_executor = SequentialSubExecutor(clock)
    run_specs(strategy, {9: 1, 3: 1}, sub_executor)
    assert len(sub_executor.submitted) == 2


def test_partition_health_receives_only_completed_groups(strategy: OptimizationStrategy, clock: FakeClock) -> None:
    FakeRewrite.failing_ids = {1}
    sub_executor = SequentialSubExecutor(clock)
    summary_class = MagicMock()
    run_specs(strategy, {9: 3}, sub_executor, summary_class)

    save_diff = summary_class.return_value.save_diff
    save_diff.assert_called_once()
    assert save_diff.call_args.kwargs["any_rewrite_started"] is True
    completed_ids = [group.partition_filters[0]["id"] for group in save_diff.call_args.kwargs["completed_groups"]]
    assert completed_ids == [0, 2]


def test_partition_health_is_told_when_nothing_was_attempted(strategy: OptimizationStrategy, clock: FakeClock) -> None:
    summary_class = MagicMock()
    run_specs(strategy, {9: 0}, SequentialSubExecutor(clock), summary_class)
    assert summary_class.return_value.save_diff.call_args.kwargs == {"any_rewrite_started": False, "completed_groups": []}


@pytest.mark.parametrize(("configured", "pool_size", "expected_max_running"), [(3, 8, 3), (10, 2, 2), (1, 8, 1)])
def test_rewrites_run_in_a_rolling_window(
    strategy: OptimizationStrategy,
    configured: int,
    pool_size: int,
    expected_max_running: int,
) -> None:
    Config.instance().optimization_group_concurrency = configured
    sub_executor = ThreadedSubExecutor(max_concurrent_subtasks=pool_size)
    started: list[Any] = []
    strategy._execute_sub_tasks(sub_executor, make_groups(6), 0, float("inf"), started)

    assert len(started) == 6
    assert sub_executor.finished == 6  # Returns only once every started rewrite has finished.
    assert sub_executor.max_running == expected_max_running


def test_widening_rewrites_stay_sequential(strategy: OptimizationStrategy) -> None:
    Config.instance().optimization_group_concurrency = 3
    sub_executor = ThreadedSubExecutor()
    with patch.object(strategy, "get_widening_rule", return_value=MagicMock()):
        strategy._execute_sub_tasks(sub_executor, make_groups(3), 0, float("inf"), [])
    assert sub_executor.max_running == 1


@pytest.fixture
def day_bucket_spec() -> PartitionSpecification:
    return PartitionSpecification(
        [
            Partition(
                partition_field_alias="ts_day",
                source_field_type=TimestampType(),
                transformation=DayTransformation(source_field_path_escaped="ts", partition_field_escaped="ts_day"),
            ),
            Partition(
                partition_field_alias="id_bucket",
                source_field_type=IntegerType(),
                transformation=BucketTransformation(
                    source_field_path_escaped="id", partition_field_escaped="id_bucket", catalog="cat", num_buckets=4
                ),
            ),
        ],
        spec_id=0,
    )


def render_diagnosis_sql(spec: PartitionSpecification, depth: int, *, is_sorted: bool) -> str:
    mnt_props = make_mnt_props(
        partition_specs={0: spec}, optimize_partition_depth=depth, optimization_grouping_size_bytes=16 * 1024**3
    )
    mnt_props.optimization_spec.is_sorted.return_value = is_sorted
    summary = MagicMock(summary_before_view_name="BEFORE")

    captured: list[str] = []

    def fake_sql_and_log(sql: str, _description: str = "") -> MagicMock:
        captured.append(sql)
        return MagicMock(collect=MagicMock(return_value=[]))

    with patch("ice_keeper.task.action.optimization.partition_diagnostic.STL.sql_and_log", side_effect=fake_sql_and_log):
        PartitionDiagnosis(mnt_props, 0).find_partitions_to_optimize(summary)
    return " ".join(captured[0].split())


@pytest.mark.parametrize(("depth", "expected_grouping"), [(-1, "dynamic"), (2, "fixed")])
def test_diagnosis_orders_groups_by_files_fixed_per_gib(
    day_bucket_spec: PartitionSpecification,
    depth: int,
    expected_grouping: str,
) -> None:
    sql = render_diagnosis_sql(day_bucket_spec, depth, is_sorted=False)

    assert ("dynamic_optimization_grouping_label" in sql) == (expected_grouping == "dynamic")
    # The final ORDER BY must put the groups that fix the most files per GiB rewritten first.
    final_order_by = re.findall(r"order by ([^)]*?)(?: \)| select|$)", sql)[-1]
    assert final_order_by.startswith("rewrite_priority desc, rewrite_size asc, partition_age asc")
    assert "/ 1073741824.0 + 1) as rewrite_priority" in sql
    assert "(num_files_targetted_for_rewrite) + n_delete_files + num_files_to_widen" in sql


def test_sorted_partitions_count_every_file_when_they_need_sorting(day_bucket_spec: PartitionSpecification) -> None:
    sql = render_diagnosis_sql(day_bucket_spec, -1, is_sorted=True)
    assert "case when corr < corr_threshold then n_files else num_files_targetted_for_rewrite end" in sql


def test_dynamic_grouping_only_packs_partitions_of_the_same_priority_tier(day_bucket_spec: PartitionSpecification) -> None:
    sql = render_diagnosis_sql(day_bucket_spec, -1, is_sorted=False)
    # Tiers are a factor of 4 apart: floor(log2(priority + 1) / 2).
    assert re.search(r"cast\(floor\(log2\(.* \+ 1\) / 2\) as int\) as priority_tier", sql)
    assert "partition by partition_age, target_file_size, priority_tier order by subpartition_size desc" in sql
    assert "priority_tier:%d" in sql


def render_partition_health_sql(rewritten: RewrittenPartitions) -> str:
    captured: list[str] = []
    with (
        patch("ice_keeper.table.partition_health.STL.sql_and_log", side_effect=lambda sql, _desc: captured.append(sql)),
        patch.object(PartitionHealth, "ensure_rewrite_outcome_column"),
    ):
        PartitionHealth().write("BEFORE", "AFTER", make_mnt_props(), rewritten)
    return " ".join(captured[0].split())


def test_partition_health_matches_rewritten_partitions_null_safely() -> None:
    sql = render_partition_health_sql(RewrittenPartitions.in_view("REWRITTEN", ["ts_day", "id_bucket"]))
    assert "from REWRITTEN) as r on (b.ts_day <=> r.ts_day and b.id_bucket <=> r.id_bucket)" in sql
    assert "when not coalesce(r.was_rewritten, false) then null" in sql


def test_partition_health_counts_only_files_that_existed_before_the_run() -> None:
    """Files other writers add during the run must not hide that the rewrite removed the old ones."""
    sql = render_partition_health_sql(RewrittenPartitions.in_view("REWRITTEN", ["ts_day"]))
    assert "a.n_files_from_baseline < b.n_files" in sql
    assert "a.n_files < b.n_files" not in sql


@pytest.mark.parametrize(
    ("rewritten", "expected_condition"),
    [
        (RewrittenPartitions.no_partitions(), "when not false then null"),
        (RewrittenPartitions.entire_table(), "when not true then null"),
    ],
)
def test_partition_health_without_a_view(rewritten: RewrittenPartitions, expected_condition: str) -> None:
    sql = render_partition_health_sql(rewritten)
    assert "REWRITTEN" not in sql
    assert expected_condition in sql


def test_failed_health_save_does_not_hide_the_original_error(strategy: OptimizationStrategy, clock: FakeClock) -> None:
    summary_class = MagicMock()
    summary_class.return_value.save_diff.side_effect = RuntimeError("session closed")
    diagnosis_class = MagicMock()
    diagnosis_class.return_value.find_partitions_to_optimize.side_effect = ValueError("diagnosis failed")
    with (
        patch.object(strategy, "_find_specs_to_optimize", return_value=[9]),
        patch.object(optimization_module, "PartitionSummary", summary_class),
        patch.object(optimization_module, "PartitionHealth", MagicMock()),
        patch.object(optimization_module, "PartitionDiagnosis", diagnosis_class),
        pytest.raises(ValueError, match="diagnosis failed"),
    ):
        strategy.find_and_optimize_specs(SequentialSubExecutor(clock))
    summary_class.return_value.uncache_views.assert_called_once()


def make_bare_summary() -> PartitionSummary:
    summary = PartitionSummary.__new__(PartitionSummary)
    summary.summary_before_view_name = "BEFORE"
    summary.rewritten_view_name = "REWRITTEN"
    return summary


def test_rewritten_view_holds_one_row_per_completed_partition_filter() -> None:
    groups = [
        PartitionDiagnosisResult(
            partition_age=1,
            target_file_size=1,
            partition_filters=[{"ts_day": date(2025, 3, 3), "id_bucket": 0}, {"ts_day": date(2025, 3, 3), "id_bucket": 1}],
        ),
        PartitionDiagnosisResult(
            partition_age=2, target_file_size=1, partition_filters=[{"ts_day": date(2025, 3, 2), "id_bucket": 0}]
        ),
    ]
    with patch.object(partition_summary_module, "STL") as stl:
        rewritten = make_bare_summary()._create_rewritten_view(groups)

    assert rewritten == RewrittenPartitions.in_view("REWRITTEN", ["ts_day", "id_bucket"])
    assert stl.sql.call_args.args[0] == "select ts_day, id_bucket from BEFORE limit 0"
    rows, schema = stl.get.return_value.createDataFrame.call_args.args
    assert rows == [(date(2025, 3, 3), 0), (date(2025, 3, 3), 1), (date(2025, 3, 2), 0)]
    assert schema is stl.sql.return_value.schema
    view = stl.get.return_value.createDataFrame.return_value.distinct.return_value
    view.createOrReplaceTempView.assert_called_once_with("REWRITTEN")


@pytest.mark.parametrize(
    ("groups", "expected"),
    [
        ([], RewrittenPartitions.no_partitions()),
        ([PartitionDiagnosisResult(partition_age=0, target_file_size=1)], RewrittenPartitions.entire_table()),
    ],
)
def test_rewritten_view_is_not_needed(groups: list[PartitionDiagnosisResult], expected: RewrittenPartitions) -> None:
    with patch.object(partition_summary_module, "STL") as stl:
        assert make_bare_summary()._create_rewritten_view(groups) == expected
    stl.get.assert_not_called()


def test_partition_missing_after_the_run_gets_no_outcome() -> None:
    sql = render_partition_health_sql(RewrittenPartitions.in_view("REWRITTEN", ["ts_day"]))
    assert "when a.partition_desc is null then null" in sql


@pytest.mark.parametrize(("retry_partial_rewrites", "expect_retry"), [(True, True), (False, False)])
def test_only_binpack_retries_rewrites_that_left_files_to_rewrite(
    retry_partial_rewrites: bool,  # noqa: FBT001
    expect_retry: bool,  # noqa: FBT001
) -> None:
    """A sort rewrites every file, so retrying it would sort the partition again on every run."""
    with patch.object(PartitionHealth, "has_rewrite_outcome_column", return_value=True):
        needs_evaluation = PartitionHealth.make_needs_evaluation_stmt(
            make_mnt_props(), "agg.max_file_sequence_number", retry_partial_rewrites=retry_partial_rewrites
        )
    expression = " ".join(needs_evaluation.expression.split())
    assert "when not (agg.max_file_sequence_number <=> ph.last_rewrite.max_seq) then true" in expression
    assert ("ph.last_rewrite.files_left_to_rewrite > 0" in expression) is expect_retry
    assert "rewrite_outcome is not null" in needs_evaluation.join


def test_gate_evaluates_everything_before_the_outcome_column_exists() -> None:
    with patch.object(PartitionHealth, "has_rewrite_outcome_column", return_value=False):
        needs_evaluation = PartitionHealth.make_needs_evaluation_stmt(
            make_mnt_props(), "agg.max_file_sequence_number", retry_partial_rewrites=True
        )
    assert needs_evaluation == ("", "true")
