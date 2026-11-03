# Backups and restores for the Postgres engine

The runbook for `docs/plan/postgres.md` Phase 5's backup item. Two kinds of
loss, two procedures:

| Lost | Procedure | Rehearsed |
|---|---|---|
| One tenant's data (a bad import, an operator's mistake) | Restore that tenant's schema from a logical dump into a scratch database, check it, swap it in | 2026-11-03, Berlin88 |
| The cluster, or everything after a moment (disk, corruption, a mistake across tenants) | Point-in-time recovery from a base backup plus archived WAL | 2026-11-03, a throwaway cluster |

Both drills were run with Postgres's own tools on OrbStack. Production uses
pgBackRest or the managed provider's equivalent for the base backups and the
WAL archive; the restore steps and the checks are the same.

## What production needs before the first tenant moves

- **WAL archiving on the primary**: `archive_mode=on` and an `archive_command`
  (pgBackRest's `archive-push`) that writes off the host. Without it there is
  no point in time to recover to, only the last base backup.
- **A base backup schedule**: daily full, plus pgBackRest's differentials if
  the provider does not do this itself. Retention at least as long as the
  SQLite `.db.migrated` files are kept (§8a), so a tenant can always be
  recovered from one or the other.
- **Alerts** on: archive failures (`pg_stat_archiver.failed_count` rising),
  the age of the last successful base backup, and WAL retained by the
  replication slot (Phase 3's finding).
- **A logical dump per tenant** is *not* the backup; it is how one tenant is
  restored without rewinding everyone. Take it from a restored copy of the
  cluster (below), not from production under load.

## Restoring one tenant

A tenant is a schema, `t_<tenant id>`, owned by its own role, plus its row in
`proxydb.tenants`. Restore beside the live one, check, then swap.

1. **Get the schema at the right moment.** Restore the cluster to that moment
   on a scratch host (PITR, next section), then dump just the tenant:
   `pg_dump -n t_<id> -Fc -f tenant.dump`. On the drill: 818 KB, under a
   second.
2. **Restore into a scratch database** with the same collation, and
   `proxydb_fn` first, because the tenant's views and defaults call it:

   ```bash
   createdb drill_restore -T template0 -E UTF8 --lc-collate=C --lc-ctype=C
   pg_dump -n proxydb_fn -Fc -f fn.dump <cluster> && pg_restore -d drill_restore --no-owner fn.dump
   pg_restore -d drill_restore --no-owner tenant.dump
   ```
3. **Check it.** Row count per table against what you expect, posted journal
   entries, and the ledger triggers and views, which guard the books:

   | Check | Drill result (Berlin88) |
   |---|---|
   | Tables, rows per table | 256 tables, 3,120 rows, every count identical |
   | Posted journal entries | 98 |
   | Ledger triggers | 14 |
   | Views | 10 |

   Then run works-core's integrity checks against it (works-server's
   `runLedgerIntegrityCheck` once it is live): `hash_chain` proves no posted
   entry changed.
4. **Swap.** Put the tenant in `offline` maintenance (works-admin), rename the
   live schema aside (`ALTER SCHEMA t_<id> RENAME TO t_<id>_replaced`),
   restore the dump into the production database, grant it back to the
   tenant's role (`ALTER SCHEMA … OWNER TO`, and the role's grants as the
   registry creates them), lift maintenance. Keep `_replaced` until the
   tenant confirms. Never restore over the live schema in place.

## Point-in-time recovery for the cluster

1. **Pick the moment**, in UTC, just before the damage. `recovery_target_time`
   stops *before* the first transaction that committed after it.
2. **Restore the newest base backup older than that** into an empty data
   directory and mark it for recovery (`touch recovery.signal`).
3. **Start Postgres on it** with the archive and the target:

   ```bash
   postgres -D <restored> \
     -c "restore_command=cp /archive/%f %p" \
     -c "recovery_target_time=2026-11-03 03:24:38.9+00" \
     -c recovery_target_action=promote
   ```

   With the official image, set `PGDATA` to the restored directory, or its
   entrypoint thinks the cluster is uninitialised and refuses to start.
4. **Check the log and the data.** The drill's log read *"recovery stopping
   before commit of transaction 742, time 03:24:41"* (the bad delete) and
   *"selected new timeline ID: 2"*; the row written before the base backup
   and the one written after it, before the target, were both there, and the
   delete and the bad row were not.
5. **Point proxydb at it** only after step 4, with clients restarted or left
   to redial (`client::Connection`). Rebuild replicas from the new primary:
   they are on the old timeline.

## Drill log

- **2026-11-03**: one-tenant restore of Berlin88 from the native stack's
  `b88stack` database (2 s end to end, table above); PITR on a throwaway
  `postgres:17-alpine` with `archive_mode=on` (base backup, a good write,
  target, a delete and a bad row, recovery to the target: good rows back,
  damage gone). Not yet rehearsed: pgBackRest itself, and a restore at
  production size, which sets the recovery-time objective.
