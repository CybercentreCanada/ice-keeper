"""Exercise releases against a local Git remote without publishing real releases."""

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from scripts.release import bump_version

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "release.py"


class ReleaseTests(unittest.TestCase):
    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        root = Path(self.directory.name)
        self.remote = root / "remote.git"
        self.repo = root / "checkout"
        self.repo.mkdir()
        self.git("init", "--bare", str(self.remote))
        self.git("init", "-b", "main-spark-4.x")
        self.git("config", "user.email", "test@example.com")
        self.git("config", "user.name", "Release Test")
        self.project = self.repo / "pyproject.toml"
        self.project.write_text('[project]\nname = "ice-keeper-spark-4.x"\nversion = "0.0.2"\n')
        self.git("add", "pyproject.toml")
        self.git("commit", "-m", "Initial")
        self.git("remote", "add", "origin", str(self.remote))
        self.git("tag", "spark-3.x/v0.0.3")
        self.git("push", "origin", "main-spark-4.x", "--tags")

    def git(self, *args: str) -> str:
        return subprocess.run(  # noqa: S603
            ["git", *args],  # noqa: S607
            cwd=self.repo,
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()

    def release(self, *args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run([sys.executable, str(SCRIPT), *args], cwd=self.repo, capture_output=True, text=True, check=False)  # noqa: S603

    def test_version_bumps(self) -> None:
        assert bump_version("1.2.3", "major") == "2.0.0"
        assert bump_version("1.2.3", "minor") == "1.3.0"
        assert bump_version("1.2.3", "patch") == "1.2.4"

    def test_release_pushes_commit_and_annotated_tag(self) -> None:
        result = self.release("patch")
        assert result.returncode == 0, result.stderr
        assert 'version = "0.0.3"' in self.project.read_text()
        assert self.git("cat-file", "-t", "spark-4.x/v0.0.3") == "tag"
        assert self.git("rev-parse", "HEAD") == self.git("rev-parse", "spark-4.x/v0.0.3^{commit}")
        refs = self.git("ls-remote", "origin")
        assert "refs/tags/spark-4.x/v0.0.3" in refs
        assert "refs/tags/spark-3.x/v0.0.3" in refs
        assert self.git("status", "--porcelain") == ""
        assert self.git("rev-parse", "HEAD") == self.git("ls-remote", "origin", "refs/heads/main-spark-4.x").split()[0]

    def test_dry_run_changes_no_files_commits_or_tags(self) -> None:
        before = self.git("rev-parse", "HEAD")
        result = self.release("minor", "--dry-run")
        assert result.returncode == 0, result.stderr
        assert "spark-4.x/v0.1.0" in result.stdout
        assert self.git("rev-parse", "HEAD") == before
        assert self.git("status", "--porcelain") == ""
        assert self.git("tag", "--list", "spark-4.x/*") == ""

    def test_remote_duplicate_rejected_before_commit(self) -> None:
        self.git("tag", "spark-4.x/v0.0.3")
        self.git("push", "origin", "refs/tags/spark-4.x/v0.0.3")
        self.git("tag", "-d", "spark-4.x/v0.0.3")
        before = self.git("rev-parse", "HEAD")
        assert self.release("patch").returncode != 0
        assert self.git("rev-parse", "HEAD") == before
        assert self.git("status", "--porcelain") == ""

    def test_wrong_branch_and_dirty_tree_rejected(self) -> None:
        self.git("checkout", "-b", "main-spark-3.x")
        assert self.release("patch").returncode != 0
        self.git("checkout", "main-spark-4.x")
        (self.repo / "untracked.txt").touch()
        assert self.release("patch").returncode != 0

    def test_rejected_push_keeps_remote_unchanged_and_local_release(self) -> None:
        original = self.git("ls-remote", "origin", "refs/heads/main-spark-4.x")
        hook = self.remote / "hooks" / "pre-receive"
        hook.write_text("#!/bin/sh\nexit 1\n")
        hook.chmod(0o755)
        result = self.release("patch")
        assert result.returncode != 0
        assert self.git("ls-remote", "origin", "refs/heads/main-spark-4.x") == original
        assert self.git("ls-remote", "origin", "refs/tags/spark-4.x/v0.0.3") == ""
        assert self.git("cat-file", "-t", "spark-4.x/v0.0.3") == "tag"
        assert 'version = "0.0.3"' in self.project.read_text()

    def test_remote_ahead_rejected_before_version_change(self) -> None:
        original = self.project.read_text()
        self.git("commit", "--allow-empty", "-m", "Remote change")
        self.git("push", "origin", "main-spark-4.x")
        self.git("checkout", "-b", "old", "HEAD~1")
        self.git("branch", "-f", "main-spark-4.x", "HEAD")
        self.git("checkout", "main-spark-4.x")
        assert self.release("patch").returncode != 0
        assert self.project.read_text() == original


if __name__ == "__main__":
    unittest.main()
