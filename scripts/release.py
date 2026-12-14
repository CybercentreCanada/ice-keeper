"""Bump, commit, tag, and push a Spark 4 release from main-spark-4.x."""

import argparse
import re
import subprocess
import sys
from pathlib import Path

BRANCH = "main-spark-4.x"
TAG_PREFIX = "spark-4.x-v"


def git(*args: str) -> str:
    """Run Git in the current checkout, stopping on any failure."""
    return subprocess.run(["git", *args], check=True, text=True, stdout=subprocess.PIPE).stdout.strip()  # noqa: S603, S607


def bump_version(version: str, level: str) -> str:
    """Increment a release component and reset the lower components."""
    if not re.fullmatch(r"(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)", version):
        msg = "The project version must contain only major.minor.patch"
        raise ValueError(msg)
    parts = [int(part) for part in version.split(".")]
    index = {"major": 0, "minor": 1, "patch": 2}[level]
    parts[index] += 1
    parts[index + 1 :] = [0] * (len(parts) - index - 1)
    return ".".join(str(part) for part in parts)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("level", choices=["major", "minor", "patch"])
    parser.add_argument("--remote", default="origin")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    if args.remote.startswith("-"):
        parser.error("Remote names cannot start with a dash")
    if git("branch", "--show-current") != BRANCH:
        parser.error(f"Releases must run on {BRANCH}")
    if git("status", "--porcelain"):
        parser.error("Commit or stash all working tree changes before releasing")

    project = Path(git("rev-parse", "--show-toplevel")) / "pyproject.toml"
    text = project.read_text()
    section = re.search(r"(?ms)^\[project\]\s*\n(.*?)(?=^\[|\Z)", text)
    if not section or not re.search(r'^name\s*=\s*"ice-keeper-spark-4\.x"\s*$', section[1], re.MULTILINE):
        parser.error("Expected the ice-keeper-spark-4.x project")
    version = re.search(r'^version\s*=\s*"([^"]+)"\s*$', section[1], re.MULTILINE)
    if not version:
        parser.error("No project version found")
    try:
        new_version = bump_version(version[1], args.level)
    except ValueError as error:
        parser.error(str(error))
    tag = TAG_PREFIX + new_version

    # Fetch all tags without force so neither Spark line can replace existing tags.
    git("fetch", "--tags", args.remote, f"refs/heads/{BRANCH}:refs/remotes/{args.remote}/{BRANCH}")
    git("merge-base", "--is-ancestor", f"refs/remotes/{args.remote}/{BRANCH}", "HEAD")
    new_parts = tuple(int(part) for part in new_version.split("."))
    for existing in git("tag", "--list", f"{TAG_PREFIX}*").splitlines():
        match = re.fullmatch(re.escape(TAG_PREFIX) + r"(\d+)\.(\d+)\.(\d+)", existing)
        if match and tuple(int(part) for part in match.groups()) >= new_parts:
            parser.error(f"Release {tag} must be newer than existing tag {existing}")
    push_args = ["push", "--atomic", args.remote, f"HEAD:refs/heads/{BRANCH}", f"refs/tags/{tag}:refs/tags/{tag}"]
    print(f"Release {version[1]} -> {new_version}; tag {tag}")  # noqa: T201
    print("Push command: git " + " ".join(push_args))  # noqa: T201
    if args.dry_run:
        return
    start, end = version.span(1)
    offset = section.start(1)
    project.write_text(text[: offset + start] + new_version + text[offset + end :])
    git("add", "--", str(project))
    git("commit", "-m", f"Release Spark 4 {new_version}", "--", str(project))
    git("tag", "-a", tag, "-m", f"ice-keeper Spark 4 release {new_version}")
    git(*push_args)


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as error:
        print(  # noqa: T201
            f"Release stopped: Git exited with status {error.returncode}. Inspect the checkout before retrying.", file=sys.stderr
        )
        sys.exit(error.returncode)
