---
sidebar_position: 12
description: Back up, restore, and rehearse disaster recovery for the control plane.
---

# Backup, restore, and disaster recovery

The Hub's durable state (nodes, jobs, versions, intents, operations, rollouts,
audit, credentials) lives in one store: a SQLite file or a PostgreSQL database.
`arkflow-server backup` and `restore` are offline commands that copy that store;
they never contact a running Hub.

**Use when:** before an upgrade, before an HA topology change, on a schedule
for disaster recovery, or when rebuilding a Hub from scratch.

**Impact.** Both commands are offline. For a consistent snapshot, stop writes to
the store; `backup` against an actively written SQLite store can fail row-count
verification and leaves no partial file behind. `restore` requires an **empty**
target store and every Hub against it stopped.

## Prerequisites

- Use a binary that supports these commands and matches the store schema.
  v0.6.0 lacks them; a new binary may migrate an old SQLite source just by
  opening it. For a cross-version upgrade or rollback, first take the native
  backup described in the [0.7.0 release notes](/docs/releases/0.7.0).
- Read access to the source store and write access to the snapshot path.
- A PostgreSQL target database that already exists (the tool does not create
  it).

## Backup

```bash
# SQLite source
arkflow-server backup --from /var/lib/arkflow/hub.sqlite \
                      --to /backups/hub-$(date +%F).sqlite

# PostgreSQL source
arkflow-server backup --from postgres://user:pass@db/hub \
                      --to /backups/hub-$(date +%F).sqlite
```

The snapshot is **always a SQLite database file**, regardless of the source
backend. The target file must not exist; the command refuses to overwrite.

Consistency semantics:

- **SQLite** — `VACUUM INTO` on the storage actor's serialized connection: the
  captured row counts and the file copy share one lock window.
- **PostgreSQL** — every table is read inside a single `REPEATABLE READ`
  transaction, so the snapshot reflects one point in time. The long read holds
  an MVCC snapshot; schedule backups off-peak.

Inspect a completed backup **offline**, using a Hub binary with the same store schema:

```bash
arkflow-server backup inspect --from /backups/hub-2026-12-05.sqlite
```

This read-only command checks the SQLite file and reports the schema version and
row counts for the tables the backup tool copies. It never prints row values.
Pass a standalone snapshot, not a live store or database URL. A nonzero exit
means inspection failed; a successful read is **not a successful restore**.
To prove recoverability, rehearse a restore into an empty store as described below.

For a separate SQLite integrity check:

```bash
sqlite3 /backups/hub-2026-12-05.sqlite 'PRAGMA integrity_check;'
sqlite3 /backups/hub-2026-12-05.sqlite \
  "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'cp_%';"
```

## Restore

```bash
# Into SQLite
arkflow-server restore --from /backups/hub-2026-12-05.sqlite \
                      --to /var/lib/arkflow/hub-restored.sqlite

# Into PostgreSQL (database must exist and be empty)
arkflow-server restore --from /backups/hub-2026-12-05.sqlite \
                      --to postgres://user:pass@db/hub-restored
```

Rules:

- **Stop every Hub against the target first.** Restore is not an online
  operation and does not coordinate with a running process.
- The target must be empty. Restoring into a populated store is refused rather
  than merged.
- Row counts are verified; a mismatch exits non-zero and must be treated as a
  failed restore.
- Cross-backend restore is supported in both directions (SQLite snapshot →
  PostgreSQL, and PostgreSQL snapshot → SQLite).

## Verification

1. Start one Hub against the restored store with the normal credentials.
2. `GET /api/v1/system` returns the expected identity and HA role.
3. `GET /api/v1/jobs` and `/nodes` show the expected records; a dry-run job
   action succeeds.
4. Check the audit tail and one credential resolution (a managed token or a
   static operator token).
5. Confirm the restored schema version is the one the running binary expects.

## Disaster-recovery drill

Run this quarterly in a scratch environment:

1. Take a fresh snapshot with `backup`.
2. Restore it into an empty scratch store.
3. Start a Hub with the scratch store and a throwaway operator token.
4. Verify health/readiness, jobs, nodes, audit, and one read-only API call.
5. Record the time from restore start to verified Hub.

A drill that only checks the file exists is not a drill. The restore-and-start
path is the part that fails in practice.

## Rollback

Backup/restore has no in-place rollback: the snapshot is immutable. To undo a
restore, restore the previous snapshot into another empty store and point the
Hub at it. Keep at least one snapshot from before every upgrade and HA topology
change.

## Failure modes

| Symptom | Cause | Fix |
| --- | --- | --- |
| `snapshot file already exists` | Target path exists | Choose a new path; never overwrite a snapshot. |
| Row-count verification failed | Store written during SQLite backup | Quiesce writes and retry. |
| `restore` refuses the target | Target not empty | Use a fresh store or database. |
| PostgreSQL connection fails | Database absent/unreachable | Create the database and check credentials/network. |
| Restored Hub starts but jobs are missing | Wrong snapshot or partial copy | Re-run restore; verify with `cp_*` table counts. |

## Related pages

- [Control-plane deployment: backup and restore](/docs/operate/control-plane/deploy#backup-and-restore)
- [Hub HA and failover](/docs/operate/control-plane/ha-and-failover)
- [Production readiness](/docs/operate/production-readiness)
- [0.7.0 upgrade steps](/docs/releases/0.7.0)
