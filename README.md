# ice-keeper

This branch targets Apache Spark 4.1.4 (Python 3.10+ and Java 17+).
Install `ice-keeper-spark-4.x[spark]` to include PySpark, or
`ice-keeper-spark-4.x` when Spark is supplied by the runtime. The import remains
`ice_keeper` and the command remains `ice-keeper`. Python package indexes normalize
the name to `ice-keeper-spark-4-x`, and wheel filenames use `ice_keeper_spark_4_x`;
the declared project name and Azure artifact label are `ice-keeper-spark-4.x`. Spark 3 releases use a separate
`ice-keeper-spark-3.x` distribution; install only the distribution matching your runtime.

Azure builds `main-spark-4.x` branch pushes and `spark-4.x/v*` tags. Only tags whose commits belong to the
release branch can publish to the feed. For example, `spark-4.x/v0.0.3` publishes version
`0.0.3`; untagged builds produce development artifacts without publishing to the feed.
The publisher checks the feed's simple index and skips the whole release if its
version already exists. Index errors other than a missing project stop publishing.
The configured Nexus repository must use **Disable redeploy** to prevent concurrent
uploads from replacing files. The publisher uses the repository URL from `pypirc`
with `/simple` appended; `--index-url` can override this for a different feed layout.

Release from a clean `main-spark-4.x` checkout using one of:

```bash
python scripts/release.py patch  # 0.0.2 -> 0.0.3
python scripts/release.py minor  # 0.0.2 -> 0.1.0
python scripts/release.py major  # 0.0.2 -> 1.0.0
```

The script updates `pyproject.toml`, commits the version, creates an annotated tag
such as `spark-4.x/v0.0.3`, and atomically pushes the branch and that tag to `origin`.
Use `--remote NAME` to select another remote, or `--dry-run` to validate and preview
without changing files, creating commits/tags, or pushing (remote refs are fetched).
It rejects dirty checkouts, branches behind or diverged from the remote, and reused
or older Spark 4 versions. Spark 3 can use `spark-3.x/vVERSION` tags independently.
If pushing fails, the local release commit and tag remain available: resolve the
push error and retry the printed atomic push command instead of bumping again.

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
