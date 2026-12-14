import os
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "release.sh"


def command(repo: Path, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603 - tests invoke Git, uv and the release script
        args,
        cwd=repo,
        capture_output=True,
        text=True,
        check=check,
        env={**os.environ, "UV_NO_SYNC": "1"},
    )


@pytest.fixture
def release_repo(tmp_path: Path) -> tuple[Path, Path]:
    remote = tmp_path / "remote.git"
    repo = tmp_path / "repo"
    command(tmp_path, "git", "init", "--bare", str(remote))
    command(tmp_path, "git", "clone", str(remote), str(repo))
    command(repo, "git", "config", "user.email", "test@example.org")
    command(repo, "git", "config", "user.name", "Release Test")
    command(repo, "git", "checkout", "-b", "main-spark-3.x")
    (repo / "pyproject.toml").write_text(
        '[project]\nname = "ice-keeper-spark-3.x"\nversion = "1.2.3"\nrequires-python = ">=3.10"\n'
    )
    command(repo, "uv", "lock", "--offline")
    command(repo, "git", "add", "pyproject.toml", "uv.lock")
    command(repo, "git", "commit", "-m", "Initial release project")
    command(repo, "git", "push", "origin", "main-spark-3.x")
    return repo, remote


@pytest.mark.parametrize(("bump", "version"), [("major", "2.0.0"), ("minor", "1.3.0"), ("patch", "1.2.4")])
def test_release_pushes_commit_and_annotated_tag(release_repo: tuple[Path, Path], bump: str, version: str) -> None:
    repo, remote = release_repo
    # A Spark 4 release with the same version must not collide.
    command(repo, "git", "tag", f"spark-4.x/v{version}")
    command(repo, "git", "push", "origin", f"refs/tags/spark-4.x/v{version}")
    command(repo, "bash", str(SCRIPT), bump)
    assert command(repo, "uv", "version", "--short").stdout.strip() == version
    command(repo, "uv", "lock", "--check", "--offline")
    tag = f"spark-3.x/v{version}"
    assert command(repo, "git", "cat-file", "-t", f"refs/tags/{tag}").stdout.strip() == "tag"
    head = command(repo, "git", "rev-parse", "HEAD").stdout.strip()
    assert command(repo, "git", "--git-dir", str(remote), "rev-parse", f"refs/tags/{tag}^{{}}").stdout.strip() == head
    assert command(repo, "git", "--git-dir", str(remote), "rev-parse", "refs/heads/main-spark-3.x").stdout.strip() == head
    assert not command(repo, "git", "status", "--porcelain").stdout


def test_dry_run_leaves_project_and_refs_unchanged(release_repo: tuple[Path, Path]) -> None:
    repo, remote = release_repo
    head = command(repo, "git", "rev-parse", "HEAD").stdout
    refs = command(repo, "git", "--git-dir", str(remote), "show-ref").stdout
    result = command(repo, "bash", str(SCRIPT), "patch", "--dry-run")
    assert "1.2.3 -> 1.2.4" in result.stdout
    assert command(repo, "git", "rev-parse", "HEAD").stdout == head
    assert command(repo, "git", "--git-dir", str(remote), "show-ref").stdout == refs
    assert not command(repo, "git", "status", "--porcelain").stdout
    assert not command(repo, "git", "tag", "--list").stdout


@pytest.mark.parametrize("reason", ["dirty", "wrong-branch", "remote-tag", "local-tag", "behind"])
def test_invalid_release_does_not_change_version(release_repo: tuple[Path, Path], reason: str, tmp_path: Path) -> None:
    repo, remote = release_repo
    if reason == "dirty":
        (repo / "uncommitted").touch()
    elif reason == "wrong-branch":
        command(repo, "git", "checkout", "-b", "main-spark-4.x")
    elif reason in {"remote-tag", "local-tag"}:
        command(repo, "git", "tag", "spark-3.x/v1.2.4")
        if reason == "remote-tag":
            command(repo, "git", "push", "origin", "refs/tags/spark-3.x/v1.2.4")
            command(repo, "git", "tag", "-d", "spark-3.x/v1.2.4")
    else:
        other = tmp_path / "other"
        command(tmp_path, "git", "clone", "--branch", "main-spark-3.x", str(remote), str(other))
        command(
            other,
            "git",
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.org",
            "commit",
            "--allow-empty",
            "-m",
            "Remote change",
        )
        command(other, "git", "push", "origin", "main-spark-3.x")
    before = command(repo, "git", "rev-parse", "HEAD").stdout
    result = command(repo, "bash", str(SCRIPT), "patch", check=False)
    assert result.returncode != 0
    assert command(repo, "uv", "version", "--short").stdout.strip() == "1.2.3"
    assert command(repo, "git", "rev-parse", "HEAD").stdout == before


def test_rejected_tag_push_does_not_update_remote_branch(release_repo: tuple[Path, Path]) -> None:
    repo, remote = release_repo
    before = command(repo, "git", "--git-dir", str(remote), "show-ref").stdout
    hook = remote / "hooks" / "update"
    hook.write_text('#!/bin/sh\ncase "$1" in refs/tags/*) exit 1 ;; esac\n')
    hook.chmod(0o755)
    result = command(repo, "bash", str(SCRIPT), "patch", check=False)
    assert result.returncode != 0
    assert "The release commit and tag remain local" in result.stderr
    assert command(repo, "git", "--git-dir", str(remote), "show-ref").stdout == before
    assert command(repo, "git", "tag", "--list", "spark-3.x/v1.2.4").stdout.strip() == "spark-3.x/v1.2.4"
    assert command(repo, "uv", "version", "--short").stdout.strip() == "1.2.4"
