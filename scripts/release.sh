#!/usr/bin/env bash
# Release this Spark line without sharing tags with Spark 4 in the same repository.
set -euo pipefail

usage() {
  echo "Usage: $0 {major|minor|patch} [--dry-run] [--remote NAME]"
  echo "Bump the version, commit pyproject.toml and uv.lock, then atomically push"
  echo "main-spark-3.x and an annotated spark-3.x/vMAJOR.MINOR.PATCH tag."
}
fail() { echo "Error: $*" >&2; exit 1; }

if [[ "${1:-}" == --help || "${1:-}" == -h ]]; then usage; exit 0; fi
bump="${1:-}"
case "$bump" in major|minor|patch) shift ;; *) usage >&2; exit 1 ;; esac
dry_run=false
remote=origin
while (($#)); do
  case "$1" in
    --dry-run) dry_run=true; shift ;;
    --remote) [[ $# -ge 2 ]] || fail "--remote requires a name"; remote="$2"; shift 2 ;;
    *) fail "Unknown argument: $1" ;;
  esac
done
[[ "$remote" =~ ^[[:alnum:]][[:alnum:]_.-]*$ ]] || fail "Invalid remote name"
command -v uv >/dev/null || fail "Install uv before releasing"
cd "$(git rev-parse --show-toplevel)"
branch=main-spark-3.x
[[ "$(git branch --show-current)" == "$branch" ]] || fail "Check out $branch before releasing"
[[ -z "$(git status --porcelain)" ]] || fail "Commit or stash all changes before releasing"
[[ -f pyproject.toml && -f uv.lock ]] || fail "pyproject.toml and uv.lock are required"
git remote get-url "$remote" >/dev/null
# Check freshness before editing files. Fetching also detects remote access failures.
git fetch --no-tags "$remote" "refs/heads/$branch"
git merge-base --is-ancestor FETCH_HEAD HEAD || fail "Local branch is behind or diverged; update it before releasing"
current="$(uv version --short --offline)"
[[ "$current" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || fail "Current version must be MAJOR.MINOR.PATCH"
version="$(uv version --bump "$bump" --dry-run --short --no-sync --offline)"
tag="spark-3.x/v$version"
git check-ref-format "refs/tags/$tag"
if git show-ref --verify --quiet "refs/tags/$tag"; then fail "Local tag $tag already exists"; fi
# ls-remote must succeed; empty output alone indicates the tag is absent.
existing="$(git ls-remote --tags "$remote" "refs/tags/$tag")"
[[ -z "$existing" ]] || fail "Remote tag $tag already exists"
printf 'Release %s -> %s on %s with tag %s\n' "$current" "$version" "$branch" "$tag"
if "$dry_run"; then
  echo "Dry run: no files, commits, tags or remote refs changed."
  exit 0
fi
uv version "$version" --no-sync --offline
uv lock --check --offline
git add -- pyproject.toml uv.lock
git commit -m "Release Spark 3.x $version"
git tag -a "$tag" -m "ice-keeper Spark 3.x $version"
# Never force: concurrent releases and protected branches must reject this push.
if ! git push --atomic "$remote" "HEAD:refs/heads/$branch" "refs/tags/$tag:refs/tags/$tag"; then
  echo "Push failed. The release commit and tag remain local; inspect the remote before retrying:" >&2
  printf 'git push --atomic %s HEAD:refs/heads/%s refs/tags/%s:refs/tags/%s\n' "$remote" "$branch" "$tag" "$tag" >&2
  exit 1
fi
echo "Pushed $tag; Azure will publish the Spark 3 release."
