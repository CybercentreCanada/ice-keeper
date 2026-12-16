# ice-keeper

ice-keeper is a service that automates Iceberg table maintenance. ice-keeper is scheduled to run every night in Airflow.

ice-keeper can:
- expire old snapshots
- find and remove orphan files (not tracked by Iceberg)
- run an optimization on unhealthy partitions to improve search performance

[user documentation](./docs/users/USERS.md)

[developer documentation](./docs/devs/DEVELOPERS.md)

---

# ice-keeper (Français)

ice-keeper est un service qui automatise la maintenance des tables Iceberg. ice-keeper est programmé pour s'exécuter chaque nuit dans Airflow.

ice-keeper peut :
- expirer les anciens instantanés
- trouver et supprimer les fichiers orphelins (non suivis par Iceberg)
- exécuter une optimisation sur les partitions non saines pour améliorer les performances de recherche

[documentation utilisateur](./docs/users/USERS-FR.md)

[documentation développeur](./docs/devs/DEVELOPERS-FR.md)

## Spark 3 distribution and releases

This branch (`main-spark-3.x`) publishes **ice-keeper-spark-3.x** for Apache
Spark 3.5.6. Install `ice-keeper-spark-3.x[spark]` to include PySpark, or omit
that extra when Spark is provided by the runtime. The Python import remains
`ice_keeper` and the command remains `ice-keeper`.

The Azure build artifact is named `ice-keeper-spark-3.x`, matching the Python
package metadata. Python indexes and lockfiles normalize this name to
`ice-keeper-spark-3-x`; wheel filenames use `ice_keeper_spark_3_x`. These are
equivalent names for the same package, so installing `ice-keeper-spark-3.x`
continues to work.

Azure runs checks and builds on pushes to `main-spark-3.x`. To release, push a
version tag such as `spark-3.x/v0.0.3` on a commit already pushed to that branch. Tags
from other branches fail ancestry validation before checks or builds run.
The tag supplies the Python package version; branch builds are not published
to the feed. Pull requests do not trigger this pipeline.

Publication requires `Name: ice-keeper-spark-3.x` in the wheel and source
archive metadata, then checks the configured package index and skips the entire
release if that project/version already exists. Index access errors stop
publication. The index must expose the same feed used by the `pypi-ap` upload
configuration. Configure the feed to reject redeployment of existing files
(the server-side protection required for simultaneous release jobs).

Release from a clean checkout of `main-spark-3.x` with Git and uv installed:

```bash
./scripts/release.sh patch --dry-run  # preview 0.0.2 -> 0.0.3
./scripts/release.sh patch           # bump patch, commit, tag and push
./scripts/release.sh minor           # bump minor and reset patch
./scripts/release.sh major           # bump major and reset minor/patch
```

Commit your project changes before running the script. It verifies that the
local branch contains the remote branch, updates `pyproject.toml` and `uv.lock`,
creates an annotated tag, and atomically pushes the branch and tag to `origin`.
Use `--remote NAME` to select another configured remote. Existing local or
remote release tags are rejected; no force pushes are used. If pushing fails,
the commit and tag remain local and the script prints the retry command.
The dry run fetches the remote branch for validation but does not edit files,
create commits/tags, or push.

Git tags are shared by all branches in this repository. Spark 3 releases use
`spark-3.x/vVERSION`; Spark 4 releases should use `spark-4.x/vVERSION` so both
lines can independently publish the same Python version. This branch's Azure
pipeline only recognizes the Spark 3 tag prefix.
