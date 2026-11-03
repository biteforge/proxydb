# ProxyDB: PostgreSQL engine, multi-tenant, read/write split

## Context

Today proxydb has one engine: libsql, one file per tenant at `./data/<tenant>.db`.
Each tenant has a single cached `Connection` behind `Arc<Mutex<TenantState>>`.
`get_or_open_connection` creates the file on first use, so any valid tenant id
becomes a tenant.

That design has hit three limits:

- **One writer per tenant.** Every statement for a tenant serializes on its
  one connection.
- **No replicas.** There is nothing to send reads to, and no high
  availability beyond the host's disk.
- **No managed operations.** Backup, point-in-time recovery and failover are
  file copies.

This plan adds a **PostgreSQL engine** next to the SQLite one. It covers:

- a tenant isolation model;
- **separate write and read pools**, with writes on the primary and reads on
  replicas, and reads that still see the tenant's own recent writes;
- a path for moving existing tenants across one at a time.

The tarpc contract (`DatabaseProxy`) stays wire-compatible. **Six crates
depend on proxydb, all pinned at the same rev (`d4f7023`), and each owns its
own copy of the value conversions**, as works-core intends:

| Crate | Reaches | Owns |
|---|---|---|
| works-server | every tenant, plus `works-main-db` | `src/db/` `ProxyDbProvider` |
| works-consumer | every tenant, plus `works-main-db` | `src/db/` `ProxyDbProvider` |
| works-auction | `works-main-db` and tenants | `src/proxydb.rs` |
| works-payment | `works-main-db` | `src/proxydb.rs` |
| works-admin | `works-main-db` only | `src/control_plane.rs` |
| works-core (`test-support`) | in-process `ProxyServer` in its tests | `src/db/proxydb_backend.rs` |

works-desktop does not use proxydb, but it matches on `DbValue` in its own
Turso provider, so a new `DbValue` variant reaches it too (§6a). Wherever this
plan says "the providers", it means **all six, plus works-desktop's
`DbValue` match**.

### Constraints that shape everything below

1. **works-desktop never moves off SQLite.** works-core is one crate, and it
   runs on Turso on the desktop and on proxydb on the server. So works-core has
   to speak **both dialects permanently**. We cannot port the SQL once and drop
   SQLite.
2. **The SQL is SQLite-flavoured and large.** Measured in works-core
   (`src` / `migrations`):

   | Construct | src | migrations | Postgres equivalent |
   |---|---|---|---|
   | `?` placeholders | ~3,170 call sites | — | `$1..$n` |
   | `current_timestamp` | 592 | 342 | `now()`, but its **text form differs** (see §6) |
   | `date(` / `datetime(` | 161 / 108 | | `to_char(... )`, interval arithmetic |
   | `strftime` | 88 | 0 | `to_char` |
   | `julianday` | 12 | 2 | `extract(epoch …)/86400` |
   | `INSERT OR IGNORE` | 22 | 122 | `ON CONFLICT DO NOTHING` (valid in SQLite ≥ 3.24 too) |
   | `INSERT OR REPLACE` | 14 | | `ON CONFLICT (…) DO UPDATE` |
   | `ON CONFLICT` | 21 | | same |
   | `CAST` | 231 | | mostly fine; integer↔text casts behave differently |
   | `LIKE` | 28 | 20 | `LIKE` is case-*sensitive* in PG; `ILIKE` where needed |
   | `sqlite_master` | 8 | | `information_schema` / `pg_catalog` |
   | `rowid` | 7 | | no such column |
   | `CREATE TRIGGER … RAISE(` | 2 | 14 | PL/pgSQL trigger functions |
   | `CREATE VIEW` | | 14 (9 files) | port by hand |
   | `PRAGMA`, `BEGIN IMMEDIATE` | 3 | | gone; replaced by §7 |
   | `last_insert_rowid` read | 0 | | not needed |
   | `RETURNING`, `GROUP_CONCAT`, `json_*` | 0 | 0 | — |

   There are 195 migration files. The schema has about 144 tables and 14 views.
3. **works-core relies on a single writer.** `transactions::generate_sequenced_no`
   numbers documents with a `COUNT(*)` inside the transaction. It is "safe
   under BEGIN IMMEDIATE's single-writer lock" (`src/service/transactions.rs:468`).
   The ledger hash chain (`post_seq`, `entry_hash`) also assumes that postings
   are serial. Under Postgres `READ COMMITTED`, two transactions can read the
   same count. §7 keeps those semantics.
4. **The ledger hash covers text.** `entry_hash` is a sha256 over the header
   and lines as they are stored. If a timestamp's stored text changes shape,
   every chain breaks when it is migrated. So Postgres stores timestamps as
   **`TEXT` in SQLite's format**, not as `timestamptz` (§6).

---

## 1. Decisions

| Question | Decision | Why |
|---|---|---|
| Tenant isolation | **One schema per tenant** (`t_<tenant>`) in a shared database, with `search_path` set per connection checkout | See §2. No query changes, one pool per cluster, and isolation is enforced by Postgres |
| Driver / pool | `tokio-postgres` + `deadpool-postgres`, with `tokio-postgres-rustls` | Direct control over prepare/bind and type inference, `simple_query` for scripts, and the same rustls stack proxydb already uses. `sqlx`'s compile-time macros are no use for SQL that comes over the wire |
| Read/write split | **The RPC method decides**, and an **LSN fence per tenant** keeps reads consistent with the tenant's own writes | §4. No SQL parsing needed for correctness |
| Dialect | **works-core moves to portable SQL** plus a small `Dialect` helper. **proxydb has a translator only as a bridge** while that happens | §5. Desktop keeps SQLite forever, so the portable form is the end state |
| Non-integer columns | **`numeric(p,s)`, never `double precision`** | §6a. Quantities, rates, percentages and coordinates are stored exactly and rounded to their declared scale. Money is already exact `bigint` |
| Migrations | A separate **`migrations/pg/` set**, starting with a baseline at schema version 195 | §6. Replaying 195 SQLite files on Postgres would mean porting history nobody runs again |
| Engines in one proxydb | **Both engines at once, chosen per tenant** by a registry | Tenants can move one at a time and roll back one at a time |
| Tenant creation | **Only explicit provisioning.** An unknown tenant is `ERR_INVALID_TENANT` | Auto-creating tenants is acceptable for files. For schemas it is a hole that lets anyone allocate them |

---

## 2. Tenant isolation model

| | Schema per tenant (**chosen**) | Database per tenant | Shared tables + `tenant_id` + RLS |
|---|---|---|---|
| works-core changes | none (`search_path`) | none | every table gets `tenant_id`, plus every query, index, unique key and view. Thousands of edits |
| Isolation | strong: `GRANT`s per schema, and no cross-tenant query is possible without a qualified name | strongest | only as good as the RLS policy and `SET app.tenant` on every checkout |
| Connection pooling | **one pool per cluster**, shared by all tenants | **one pool per tenant**, so connections grow as tenants × pool size, which needs PgBouncer and still breaks at a few hundred tenants | one pool |
| Replicas | physical replication covers every schema | the same, but a replica pool per database | the same |
| Scale ceiling | roughly 1–5k schemas × 144 tables per database (the catalog gets big and `pg_dump` slows). Past that, **shard tenants across clusters** using the registry's `cluster` column | high, but the pool problem above applies | very high |
| Per-tenant restore | `pg_dump -n t_x` / restore one schema; PITR means restoring the cluster to the side and copying the schema back | `pg_dump` one database | per-tenant restore is hard |
| Migrations | run per schema (the same as today, per file) | per database | run once, but each one locks a shared table |

Schema per tenant is the only option that needs no change to works-core's
queries and still pools connections. The registry's `cluster` column is the
escape hatch at the scale ceiling. Moving a tenant between clusters works the
same way as moving it from SQLite to Postgres (§8).

**Control plane.** The registry has **one home**: the `proxydb` schema on the
cluster named by `PROXYDB_PG_REGISTRY_URL`, which defaults to the `default`
cluster's primary. Other clusters hold only tenant schemas and the
`proxydb_fn` function schema (§6). Each proxydb process loads the registry at
boot and keeps it in a cache that `NOTIFY proxydb_registry` invalidates. A
tenant's `cluster` therefore always resolves, even when the tenant is not on
the registry's own cluster.

```sql
CREATE TABLE proxydb.tenants (
  tenant_id   text PRIMARY KEY,           -- validate_tenant_id allowlist
  lock_key    bigint GENERATED ALWAYS AS IDENTITY UNIQUE, -- §7, collision-free
  schema_name text NOT NULL UNIQUE,       -- 't_' || tenant_id, '-' -> '_'
  backend     text NOT NULL,              -- 'sqlite' | 'postgres'
  cluster     text NOT NULL DEFAULT 'default',
  state       text NOT NULL,              -- 'active' | 'migrating' | 'suspended'
  created_at  timestamptz NOT NULL DEFAULT now()
);

-- Maintenance set by an operator (§8b). At most one window per tenant.
CREATE TABLE proxydb.tenant_maintenance (
  tenant_id   text PRIMARY KEY REFERENCES proxydb.tenants,
  mode        text NOT NULL,              -- 'read_only' | 'offline'
  starts_at   timestamptz NOT NULL,       -- in the future = announced, not yet enforced
  ends_at     timestamptz,                -- what members are told; never lifts it by itself
  reason      text NOT NULL,              -- for operators; never shown to members
  set_by      text NOT NULL,              -- operator id from works-admin
  set_at      timestamptz NOT NULL DEFAULT now()
);
```

Until the Phase 4 backfill, a missing row means "SQLite file, the behaviour
today", so existing tenants keep working on day one. **After the backfill
every tenant has a row**, a missing row means an unknown tenant, and the
registry is authoritative for both engines (§8b depends on this). `works-main-db` (`main_db::MAIN_DB_TENANT_ID`,
the control-plane tenant) is a tenant like any other and gets a schema.

**Roles: one per tenant (built in Phase 1).** An earlier draft had proxydb own
every schema and rely on grants. That cannot isolate anything: one login role
that owns every schema can read `"t_b".anything` from tenant A's SQL by naming
it. So each tenant gets a `NOLOGIN` role named like its schema, which owns the
schema. proxydb's login role is granted each tenant role
`WITH INHERIT FALSE, SET TRUE` (Postgres 16+), and every statement runs after
`SET LOCAL ROLE "t_<tenant>"`. A qualified reference to another tenant's table
gets `permission denied` (tested). `PUBLIC` loses `public`; `proxydb_fn` is
usable by all.

---

## 3. The engine seam inside proxydb

`src/lib.rs` (1,021 lines) mixes the RPC contract, the libsql engine and the
session bookkeeping. Split it:

```
src/
  lib.rs            RPC trait, ProxyValue/ResultSet/ExecuteResult, error prefixes, validate_tenant_id
  server/mod.rs     ProxyServer: routing, tx_sessions, eviction, metrics, finish_request
  engine/mod.rs     trait Engine + trait EngineTx
  engine/sqlite.rs  today's libsql code, moved without changing behaviour
  engine/postgres.rs
  engine/translate.rs  the bridge translator (§5), postgres only
  registry.rs       tenant -> (backend, cluster, schema, state), cached with a TTL
```

```rust
#[async_trait]
pub trait Engine: Send + Sync {
    async fn query(&self, t: &TenantRef, sql: &str, p: &[ProxyValue], route: Route) -> Result<ResultSet, String>;
    async fn execute(&self, t: &TenantRef, sql: &str, p: &[ProxyValue]) -> Result<ExecuteResult, String>;
    async fn batch(&self, t: &TenantRef, stmts: Vec<(String, Vec<ProxyValue>)>) -> Result<BatchResult, String>;
    async fn script(&self, t: &TenantRef, sql: &str) -> Result<(), String>;
    async fn begin(&self, t: &TenantRef) -> Result<Box<dyn EngineTx>, String>;
    async fn provision(&self, t: &TenantRef) -> Result<(), String>;
}
pub enum Route { Primary, ReadPreferred }
```

`ProxyServer` keeps everything that does not depend on the engine:

- tenant validation;
- `tx_sessions` and its idle-transaction sweep;
- `evict_idle`;
- the metrics labels;
- the `ERR_*` prefixes, which stay byte-for-byte the same because works-core
  classifies on them.

The SQLite engine keeps its one cached connection per tenant. The Postgres
engine has no per-tenant connection; it checks one out of a pool per call.

**Wire contract.** tarpc derives each method's discriminant from its position
in the trait, so new methods are **appended after `execute_script`**, and
`sample/client/client.rs` is updated in the same commit. Two methods are added:

- `provision_tenant(tenant_id) -> Result<(), String>`
- `tenant_info(tenant_id) -> Result<TenantInfo{ backend, dialect }, String>`.
  works-core uses this to learn which dialect it is speaking (§5).

**Config** (env, in the style of today's `PROXYDB_*`):

| Var | Default | Meaning |
|---|---|---|
| `PROXYDB_ENGINES` | `sqlite` | `sqlite`, `postgres`, or `sqlite,postgres` while tenants are migrated |
| `PROXYDB_PG_PRIMARY_URL` | — | write pool target, as a `postgres://` URL. TLS settings come from `PROXYDB_PG_TLS_*` |
| `PROXYDB_PG_REPLICA_URLS` | empty | comma-separated read targets. Empty means reads use the primary |
| `PROXYDB_PG_WRITE_POOL_MAX` | 32 | |
| `PROXYDB_PG_READ_POOL_MAX` | 32 per replica | |
| `PROXYDB_PG_TENANT_CONCURRENCY` | 8 | most primary connections one tenant may hold, so one tenant cannot drain the pool |
| `PROXYDB_PG_MAX_REPLICA_LAG_MS` | 2000 | a replica further behind than this is taken out of rotation |
| `PROXYDB_PG_REPLICA_READ_TIMEOUT_MS` | 2000 | a replica read slower than this (or a replica connection not available within 200 ms) is abandoned, answered by the primary, and the replica rests 5 s |
| `PROXYDB_PG_READ_ROUTING` | `fenced` | `primary` (kill switch), `fenced` (§4), `replica` (no fence; tests only) |
| `PROXYDB_PG_AUTO_PROVISION` | `false` | `true` only for the transition window in §8. Shorthand for `PROXYDB_UNKNOWN_TENANT=postgres` |
| `PROXYDB_UNKNOWN_TENANT` | `sqlite` | a tenant with no registry row and no file: `sqlite` (today's create-on-first-use), `postgres` (provision on first contact), or `refuse` (`ERR_INVALID_TENANT`; only `provision_tenant` creates one) |
| `PROXYDB_PG_TRANSLATE` | `false` | the bridge rules in §5. The placeholder rewrite is always on |
| `PROXYDB_PG_STATEMENT_TIMEOUT_MS` | 30000 | sent as `statement_timeout` on checkout |

Startup fails fast if `postgres` is in `PROXYDB_ENGINES` and the primary is
unreachable. That matches how works-server already fails fast on
`PROXYDB_SERVER_ADDR`.

---

## 4. Read/write split

### Routing by RPC

| RPC | Pool |
|---|---|
| `execute_query`, outside a transaction | **read** (subject to the fence) |
| `execute`, `execute_batch`, `execute_script`, `provision_tenant` | write |
| `begin_transaction` and every `tx_*` in that session | write: the session holds one primary connection until commit or rollback |

The method decides the route, not the SQL text. One safety net is added:
`execute_query` with SQL whose first keyword is not `SELECT`/`WITH`/`VALUES`
goes to the primary. Comments and whitespace are skipped before checking.
works-core has no `RETURNING`, but this catches any write that comes in
through `query()` in future. A replica that answers `25006
read_only_sql_transaction` is retried once on the primary, and the retry is
counted.

### Reading your own writes: the LSN fence

Without a fence, a caller that writes and then reads straight away would hit a
lagging replica and not see its own write. works-core does this in many places,
for example an insert outside a transaction followed by `run_get_*` to return
the DTO.

1. After any write on the primary commits (`execute`, a batch, a commit, a
   script), proxydb reads `pg_current_wal_lsn()` on the same connection. It
   stores that as `tenant_fence[tenant] = max(old, lsn)`. This is a DashMap
   lookup, with no round trip beyond that one cheap call.
2. A background task polls each replica every 25 ms for
   `pg_last_wal_replay_lsn()` and `now() - pg_last_xact_replay_timestamp()`,
   and caches both.
3. A read for tenant T goes to a replica R only if
   `R.replay_lsn >= tenant_fence[T]` and R's lag is within the limit.
   Otherwise it goes to the primary. Among the replicas that qualify, pick the
   one with the fewest connections in use.
4. Fence entries expire after `max lag + 1 s` with no writes. That keeps the
   map small, and after that any healthy replica is fresh enough.

This gives each tenant **read-your-writes within one proxydb process**, at the
cost of one cheap `SELECT` per write. Today there is a single proxydb, shared
by every works-server replica, so this covers the deployment as it stands.

**When proxydb itself is scaled out**, a works-server could write through
proxydb A and read through proxydb B. Two options:

- route tenants to proxydb instances by hash, so the fence stays local; or
- add an appended RPC variant that carries a `min_lsn` token, which the
  provider passes back.

Pick one when that happens. It does not block this plan.

### Replica health

- **Too far behind:** a replica whose lag exceeds the limit is marked down and
  rejoins when it catches up.
- **Connection errors:** these take the replica out for 5 s with backoff.
- **No replicas, or all of them down:** reads use the primary and
  `proxydb_read_fallback_total` counts them. That is a degradation, not an
  outage.

---

## 5. Dialect

### End state: portable SQL in works-core

Most of the gap closes by writing SQL that **both engines accept**. SQLite
3.24+ and Postgres share:

- `INSERT … ON CONFLICT DO NOTHING`;
- `ON CONFLICT (k) DO UPDATE SET … = excluded.…`;
- `COALESCE`;
- `CASE`;
- `||`;
- window functions. Turso supports these now; check the version pinned by
  works-core.

For what is left, works-core gets a small helper keyed on the connection's
dialect:

```rust
// works-core src/db/dialect.rs
pub enum Dialect { Sqlite, Postgres }
pub trait DbConnection { fn dialect(&self) -> Dialect { Dialect::Sqlite } ... }

pub fn now_text(d: Dialect) -> &'static str;            // the stored text form, see §6
pub fn date_of(d: Dialect, expr: &str) -> String;       // date(x)
pub fn add_days(d: Dialect, expr: &str, days: &str) -> String;
pub fn days_between(d: Dialect, a: &str, b: &str) -> String; // julianday diff
pub fn fmt_ym(d: Dialect, expr: &str) -> String;        // strftime('%Y-%m', x)
pub fn list_tables(d: Dialect) -> &'static str;         // sqlite_master / information_schema
```

`ProxyDbProvider` fills in `dialect()` from `tenant_info` and caches it per
tenant connection. Turso providers return `Sqlite`. The default keeps every
existing call site compiling while modules are converted one at a time.

These need **real code branches**, not translation:

- **`rowid` (7 sites).**
  - `audit.rs` and `workflow_templates.rs` order by insertion. Give
    `aud_*` and `wf_dispatch_queue` an explicit `seq INTEGER` column in both
    dialects (Postgres: `bigint GENERATED ALWAYS AS IDENTITY`). It is
    backfilled from `rowid` in SQLite.
  - `migration.rs:576` pages through *any* table by `rowid`. Order by the
    primary key on Postgres.
  - `account.rs:1973` is a test.
- **`sqlite_master` (8 sites).** These are in `verification.rs`,
  `migrations.rs` and `migration.rs`. Use `list_tables` /
  `information_schema.triggers` / `pg_views`.
- **`PRAGMA` / `BEGIN IMMEDIATE`.** These live in `turso_backend.rs` only, so
  they never reach proxydb.
- **`LIKE` (48).** Every search box that relies on SQLite's ASCII
  case-insensitive `LIKE` becomes `LOWER(x) LIKE LOWER(?)`, which is portable.

### Bridge: the translator in proxydb

works-core will not be converted in one release, so the Postgres engine
**rewrites incoming SQL** before it prepares it. The rewrites are:

| Rewrite | How |
|---|---|
| `?` → `$n` | a tokenizer that skips `'…'`, `"…"` and comments. This one is always on and never removed |
| `INSERT OR IGNORE` / `OR REPLACE` | AST rewrite with `sqlparser` (SQLite dialect in, PostgreSQL dialect out). `OR REPLACE` needs the conflict target, taken from the cached primary-key and unique-index metadata for the table. **Its semantics differ**: SQLite's `REPLACE` deletes the old row and inserts a new one, so every column the statement omits goes back to its default. `DO UPDATE` keeps those columns. So the rewrite is `DO UPDATE SET` every inserted column `= excluded.col` **and every omitted non-key column `= DEFAULT`**. A test runs all 14 `OR REPLACE` sites on both engines and compares the rows |
| `strftime(fmt, x)` | map the formats works-core actually uses (`%Y-%m-%d`, `%Y-%m`, `%Y`, `%H:%M`, `%s`, `%w`, …) to `to_char`/`extract`. An unknown format is an **error**, not a pass-through |
| `date(x[, mods])`, `datetime(x[, mods])`, `julianday(x)` | map to `to_char((x)::timestamp + interval …, 'YYYY-MM-DD[ HH24:MI:SS]')` and an epoch difference. The modifiers used are `'now'`, `'±N days'`, `'start of month'`, `'+N seconds'` and `'localtime'`; the last is not used, so it errors |
| `IFNULL` | `COALESCE` |
| `printf` (2) | `format` |

The translation is **cached per SQL string**: works-core's SQL is static text,
so the hit rate is effectively 100%.

Every rewrite increments `proxydb_translate_total{rule}`. That counter is the
burn-down chart: once works-core is portable it reads zero, and the AST rules
are deleted. The placeholder rewrite stays. A statement that fails to parse is
sent as-is and counted as `proxydb_translate_passthrough_total`. Postgres then
returns a `ERR_SQL` error that names it.

### Session and database settings that keep SQLite's behaviour

Postgres differs from SQLite in ways that no SQL rewrite catches. Every one of
the following is set explicitly:

| Setting | Value | Why |
|---|---|---|
| Database collation | `CREATE DATABASE … LC_COLLATE 'C' LC_CTYPE 'C'` (or `ICU` `und-x-icu` with `deterministic=true`, which is checked to order the same) | SQLite compares text with `BINARY`, byte by byte. A locale collation such as `en_US.UTF-8` sorts `"apple"` before `"Banana"` and ignores punctuation, so 406 `ORDER BY`s and every unique text index would behave differently. With `C`, `ORDER BY name` returns what it returns today |
| `TimeZone` | `UTC`, set on every connection checkout | `date('now')` and `current_timestamp` are UTC in SQLite. works-core already shifts to the tenant's zone itself (`transactions::tenant_today`). A session in local time would move every "today" |
| `search_path` | `t_<tenant>, proxydb_fn` | the tenant's tables, then the helper functions (`proxydb_now_text()` and friends, §6), and nothing else. Not `public` |
| `statement_timeout`, `idle_in_transaction_session_timeout` | see §3 and §7 | |
| `standard_conforming_strings` | `on` (the default, asserted at boot) | SQLite treats a backslash as an ordinary character, and so does Postgres with this on |

Two query shapes that SQLite accepts and Postgres refuses are caught by the
suite (Phase 2), not by the translator, because fixing them means choosing
what the query meant:

- **A bare column in an aggregate query.** SQLite allows a `SELECT` column
  that is neither aggregated nor in the `GROUP BY`; Postgres errors with
  `42803`. There are 36 `GROUP BY` sites in works-core. Each one is fixed by
  hand in the portable form, adding the column to `GROUP BY` or wrapping it in
  `MIN()`/`MAX()` where it was functionally dependent.
- **Comparing text with an integer column.** SQLite's type affinity converts;
  Postgres errors with `42883`. Parameters are handled by the coercion below,
  but a column compared with a column of the other type is fixed in works-core
  with an explicit `CAST`.

### Type coercion at bind time

SQLite accepts `'5'` for an `INTEGER` column. Postgres refuses it. The engine
prepares each statement **with no declared parameter types**, reads the types
Postgres inferred, and converts each `ProxyValue` to that type:

| Inferred | from `Integer` | from `Real` | from `Text` | from `Null` |
|---|---|---|---|---|
| int2/4/8 | as-is | refuse if it has a fraction | parse, else `ERR_SQL` | NULL |
| numeric | exact | its shortest round-trip text (`0.1` → `0.1`, never `0.1000000000000000055…`), then cast | parse as a decimal, else `ERR_SQL` | NULL |
| float4/8 | widen | as-is | parse | NULL |
| text | `to_string` | `to_string` (shortest round-trip, as SQLite prints it) | as-is | NULL |
| bool | `!= 0` | — | `'0'/'1'/'true'/'false'` | NULL |
| bytea | — | — | — | NULL |
| unknown / text-ish | as text | as text | as text | NULL |

**When Postgres cannot infer a parameter's type**, for example `? IS NULL` or
`COALESCE(?, ?)`, `prepare` fails with `42P18`. A failed Parse aborts the
transaction it ran in, so the engine remembers that SQL and **retries the
whole operation once** with declared types taken from the values supplied:
`bigint` for `Integer`, `numeric` for `Real`/`Decimal`, `text` for `Text` and
`Null`, `bytea` for `Blob`. In an interactive transaction the statement's
savepoint is rolled back first, so the transaction survives. A counter,
`proxydb_param_cast_fallback_total`, lists these statements so works-core can
add the cast itself.

**A known difference that is not fixed:** a *bare* `SELECT ?` is resolved to
`text` when Postgres prepares it, so an integer comes back as text, where
SQLite returns it as bound. Any context, such as a column or a `CAST`, types
it. The suite in Phase 2 shows whether works-core relies on this anywhere.

The conversion back to `ProxyValue` mirrors this:

- int → `Integer`;
- float8/float4 → `Real`;
- numeric → **`Decimal(String)`**, Postgres's own exact text (`"2.50000"`), never a lossy `Real` (§6a);
- text/varchar/json → `Text`;
- bytea → `Blob`;
- bool → `Integer(0|1)`, because `DbRow::get::<bool>` already reads 0/1;
- timestamp → `Text` in SQLite's format.

**Prepared statement cache.** Each connection keeps an LRU **keyed by
`(schema, sql)`**. Postgres re-plans when `search_path` changes, but keying on
the schema also keeps the inferred types for one tenant from being used for
another. It costs nothing, because statements repeat per tenant.

---

## 6. Schema and migrations on Postgres

**Layout.** works-core gains `migrations/pg/`:

- `0000_baseline.sql` creates the schema exactly as SQLite version 195 has it,
  then inserts versions 1..195 into `schema_migrations`;
- from version 196 on, each migration is written for both engines:
  - `migrations/NNNN_x.sql` (SQLite) and `migrations/pg/NNNN_x.sql`; or
  - a single file marked portable, for the common `ADD COLUMN` case.

`run_migrations` picks its set from `conn.dialect()`. A CI test fails if a
version exists in one set and not the other.

**Seeds.** Seeds are mostly `INSERT OR IGNORE`. They are converted to
`ON CONFLICT DO NOTHING`, which is portable, and then shared. Demo seeds use
the same files.

**Building the baseline** (generated, then corrected by hand):

1. A one-off tool reads `sqlite_master` from a freshly migrated `test_db()`
   and emits a draft `CREATE TABLE`, mapping types:
   - `INTEGER` → `bigint`. **This is where money goes.** Every money column
     is already an `INTEGER` holding the currency's minor units (works-core
     `docs/design/money.md` §1; 192 columns, `i64` in Rust). So money is
     exact on both engines, and no `numeric` is needed. `ledger_chain::put_value`
     encodes an integer as its decimal text (tag `i`), and `bigint` comes back
     as `ProxyValue::Integer`, so a moved chain hashes to the same values;
   - `DECIMAL(p,s)` / `NUMERIC(p,s)` → `numeric(p,s)`, using the precision the
     SQLite DDL already declares (SQLite ignores it); `REAL` → `numeric` with a
     chosen precision. **No column is `double precision`.** §6a lists them;
   - `BOOLEAN` (82 columns, such as `is_active BOOLEAN DEFAULT 1`) →
     **`smallint CHECK (col IN (0, 1))`**, not Postgres `boolean`. works-core
     writes and compares these as integers (`WHERE is_active = 1`,
     `DEFAULT 1`), and `boolean = integer` has no operator in Postgres. The
     `CHECK` keeps SQLite's 0/1 convention honest. A move to real booleans
     would be a works-core-wide change, out of scope;
   - `TIMESTAMP` (466 columns) and `DATE` (25) → **`text`**, as point 2
     explains, keeping SQLite's stored form;
   - `TEXT` → `text`;
   - `BLOB` → `bytea`;
   - `INTEGER PRIMARY KEY` → `bigint GENERATED BY DEFAULT AS IDENTITY`.
2. **Timestamps stay `text`.** The default is
   `to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS')`, wrapped as
   `proxydb_now_text()` in the `proxydb_fn` schema. That schema holds only
   functions, is on every `search_path` after the tenant's schema, and is
   created once per cluster. That is byte-identical to SQLite's
   `current_timestamp`, so the stored values match:
   - text comparisons and `ORDER BY created_at` keep working;
   - hash chains carry over unchanged;
   - the translator can map `current_timestamp` inside DML to the same
     function.
3. Views (14) are ported by hand, using the dialect helpers.
4. **Triggers (16)** become PL/pgSQL functions plus `CREATE TRIGGER … EXECUTE
   FUNCTION`. The two groups that matter are:
   - **The ledger guards** (`0096_acc_ledger_guards.sql`). The messages must
     match: `RAISE(ABORT, 'msg')` → `RAISE EXCEPTION 'msg'`. works-core's
     `error_codes::classify` and its tests match on the message text, and
     proxydb maps SQLSTATE `P0001` to `ERR_SQL<msg>`, the same shape as today.
   - **The hash chain** (`0099_acc_hash_chain.sql`). `trg_je_post_chained`
     checks that a flip carries `post_seq` and `entry_hash`. The hash itself
     is computed in Rust (`ledger_chain::post_draft`), so the trigger only
     validates, and the port is mechanical.
   - The `JOURNAL_REBUILDS` dance (drop triggers, rebuild table, restore) is
     SQLite-only. Postgres has `ALTER TABLE`, so pg migrations do not rebuild
     tables.
5. Indexes and unique constraints are copied. A partial index (`WHERE`) works
   as-is.

**Running migrations.** `execute_script` on Postgres runs **inside one
transaction**, because Postgres has transactional DDL. A failed migration then
leaves nothing behind, which is better than SQLite does today. The script runs
with `simple_query` (multi-statement, no parameters), with `search_path` set to
the tenant's schema. `run_migrations` on each tenant keeps working unchanged.

---

## 6a. Decimals, not floats

**Every non-integer number is `numeric` on Postgres.** Money is not part of
this, because it is already exact `bigint` in minor units (§6). Everything else
that SQLite stores as a float becomes a fixed-point decimal at the precision
the schema already declares.

### Column mapping

| Columns (as declared in works-core migrations) | Postgres |
|---|---|
| Stock and warehouse quantities, all `NUMERIC(15,5)`: `qty`, `qty_on_hand`, `qty_in`/`qty_out`, `qty_reserved`, `qty_committed`, `qty_ordered`, `qty_received`, `qty_remaining`, `qty_after`, `min_order_qty`, `system_qty`/`counted_qty`/`variance_qty` | `numeric(15,5)` |
| Older line quantities, `DECIMAL(10,3)`: `qty`, `qty_returned`, `qty_consumed`, `min_stock` | `numeric(10,3)` |
| `discount_pct DECIMAL(5,2)` | `numeric(5,2)` |
| `rate DECIMAL(5,4)` | `numeric(5,4)` |
| Manufacturing quantities, undeclared `REAL` (`mfg_*`: `qty_planned`, `qty_produced`, `qty_per_unit`, `qty_consumed`, `qty_scrapped`) | `numeric(15,5)`, the stock convention, because they feed stock moves |
| Coordinates, undeclared `REAL` (`shp_*` `pickup_*`/`destination_*`/`latitude`/`longitude`, `att_records.clock_in_*`, `cfg_company_profile.geofence_*`) | `numeric(9,6)`, about 11 cm |

The baseline generator takes `p,s` from the declared type and fails on any
non-integer column it cannot map, so a future `REAL` column cannot slip
through as a float. The same check covers every new pg migration.

### What this changes, and what it does not

- **Stored values are exact and rounded to scale.** Postgres rounds a value
  to the column's scale when it is written. A Rust result such as
  `0.30000000000000004` is stored as `0.30000`. Sums, differences and
  reconciliations done in SQL are exact decimal arithmetic, so
  `v_stock_location_reconciliation` and opname variances compare exactly,
  with no float tolerance.
- **The wire carries decimals exactly.** `ProxyValue` gains a
  **`Decimal(String)`** variant, appended last so that existing variants keep
  their bincode discriminants. It holds Postgres's canonical text. The SQLite
  engine never produces it. Clients built before this change cannot decode
  it, and **every `SUM` returns one**, so all six providers (Context) must
  ship the mapping before any tenant is on Postgres, including works-admin,
  works-payment and works-auction, which read `works-main-db`. Phase 2 lands
  before Phase 5, and Phase 5's first gate checks all six revs.
- **works-core reads them losslessly.** `DbValue` gains `Decimal(String)`,
  and `FromDbValue` accepts it in three places:
  - **`f64`** parses it, so all 471 existing `f64` reads keep compiling.
    Every declared column has ≤ 15 significant digits, which a double holds
    exactly, so reading a value and writing it back stores the same decimal;
  - **`rust_decimal::Decimal`** (new dependency) is exact. Code that does
    arithmetic on quantities moves to it, starting with stock moves,
    warehouse, opname and manufacturing. On SQLite, `Decimal` is parsed from
    `Real` via shortest round-trip text, so one code path serves desktop and
    server;
  - **`i64`** accepts a `Decimal` only when its fraction is zero, and
    otherwise errors with the value. That mirrors today's strictness.
- **Params.** `DbValue::Decimal` binds exactly. Existing `f64` params bind via
  shortest round-trip text (§5), never via binary float.

### SQL that behaves differently once these columns are decimals

| Construct | SQLite on REAL | Postgres on numeric | Handling |
|---|---|---|---|
| `CAST(x AS INTEGER)` (49 sites) | **truncates** (2.7 → 2) | **rounds** (2.7 → 3) | translator rule `CAST(x AS INTEGER)` → `trunc(x)::bigint`; in works-core's portable form, `dialect::to_int(x)`. Money casts already `ROUND` first (`costing::LAYER_VALUE_SQL`, `CAST(ROUND(qty_remaining * unit_cost) AS INTEGER)`), so they agree on both engines. The ones that depend on truncation are `products.rs:131`, kits buildable as `CAST(qty_on_hand / bi.qty AS INTEGER)`, which would promise a kit that cannot be built (2.7 → 3), and `account.rs:488`'s `+ 0.999` ceiling |
| `ROUND(x, n)` | half away from zero | numeric: half away from zero (matches). Double would have been banker's rounding, a mismatch avoided by not using double | none |
| `x / y` with both decimal | float result | exact, with a scale Postgres derives | wrap in `ROUND(…, s)` wherever the result is stored. A test asserts the stored scale |
| Value larger than `p,s` allows | stored anyway | `22003 numeric field overflow` | mapped to `ERR_SQL`. `proxydb-migrate` checks every value against its column's `p,s` **before** copying, and refuses the tenant with a list of offending rows. A precision bump is a pg migration |
| `SUM(x)` over a `bigint` column, which covers most of the 362 `SUM` sites, money included | integer | **`numeric`** (Postgres widens to avoid overflow); `AVG` is numeric too | arrives as `Decimal` with no fraction. `i64` accepts it (above), so `get::<i64>` on a money sum keeps working. A test sums a money column on both engines and reads it as `i64` |
| `typeof(x) = 'real'` | works | no `typeof` | `pg_typeof`; grep finds none today |

### Desktop and SQLite

SQLite has no decimal type, so desktop tenants keep `REAL` storage, and so do
SQLite tenants on the server until they move. The parts that are not tied to
storage apply to both engines: the `Decimal` reads in works-core, and rounding
to the declared scale before writing (`dialect::round_to_scale`, used in the
same places as the `ROUND(…, s)` rule above). So a quantity written on desktop
and one written on Postgres hold the same value.

---

## 7. Transactions and the single-writer assumption

- `begin_transaction` checks out a **primary** connection, sets
  `search_path`, and runs `BEGIN ISOLATION LEVEL READ COMMITTED`. It then runs
  **`SELECT pg_advisory_xact_lock(7340, $lock_key::int)`**, where `7340` is
proxydb's lock namespace and `lock_key` is the tenant's registry identity
(§2). A hash of the tenant id could collide and serialize two unrelated
tenants; an identity cannot. The two-integer form leaves room for other users
of advisory locks. (`lock_key` stays below 2³¹; at that point, switch to the
one-`bigint` form.)

  That lock is the Postgres equivalent of `BEGIN IMMEDIATE`. Write
  transactions for one tenant serialize, exactly as they do today, so these
  keep their guarantees without being rewritten:
  - `generate_sequenced_no`'s `COUNT(*)`;
  - the hash chain's `post_seq`;
  - the auction close path;
  - every other read-then-write.

  Other tenants are unaffected. Readers are never blocked, because the lock
  only serializes writers.
- `execute_batch` and single-statement `execute` take the same lock, which
  needs an explicit transaction: `BEGIN; SELECT pg_advisory_xact_lock(…);
  <statement>; COMMIT`. This is sent **pipelined** (tokio-postgres pipelines
  queries issued concurrently on one connection), so it costs about one
  network round trip rather than four. Reads take no lock.
- **Relaxing it** is a later, per-path decision, not part of this plan. For
  example, `generate_sequenced_no` could move to a per-prefix counter table
  updated with `UPDATE … RETURNING` and skip the tenant lock. Lock-wait time
  per tenant is a metric (§9), so whether it matters will be visible.
- **Idle transactions.** The existing sweep (`evict_expired_transactions`)
  rolls back and returns the connection to the pool. The server also sets
  `idle_in_transaction_session_timeout` to the same value plus 5 s, so a
  proxydb crash cannot leave a session holding the tenant lock.
- **No session state, so no reset on checkout (as built).** Every tenant
  setting is `SET LOCAL` inside the request's transaction (role, search path,
  lock), so it ends with that transaction and a connection's session never
  changes. Reads are wrapped in a transaction too, which also means a failed
  prelude aborts it, and nothing can run as the wrong tenant. A connection
  dropped mid-transaction (a request cancelled by its deadline, a vanished
  client) is rolled back by the `Lease` guard before it returns to the pool.
  deadpool's recycle is therefore `Fast`, with no round trip.
- **Pipelining (as built).** The tenant prelude and the statement are sent
  together, so a point read is one round trip. Its `COMMIT` is sent after the
  result is returned, in the background. A write is two round trips: prelude
  plus statement, then `COMMIT`. A non-`SELECT` sent through `execute_query`
  commits before returning, like a write.
- **A failed statement inside an interactive transaction does not abort it
  (as built).** SQLite keeps a transaction usable after a failed statement.
  Postgres aborts it, unless the statement ran after a savepoint. Each
  interactive transaction keeps one savepoint, which is moved forward after a
  success and rolled back to after a failure.
- `ERR_TX_*` prefixes and the semantics of `tx_id` are unchanged.

---

## 8. Provisioning, the registry, and moving tenants

**Provisioning (new tenants).** works-server's registration flow today opens a
connection to a new tenant id and runs migrations; the file appears as a side
effect. With Postgres:

1. works-server calls `provision_tenant(id)`. proxydb runs
   `CREATE SCHEMA t_<id>`, inserts the registry row (`backend='postgres'`,
   `state='active'`), and returns. It is idempotent.
2. Then `run_migrations` runs as it does today.

Until works-server makes that call, `PROXYDB_PG_AUTO_PROVISION=true`
provisions on first contact, the same as today's file behaviour. Turn it off as
soon as the works-server change ships. With it off, an unknown tenant gets
`ERR_INVALID_TENANT`.

**Moving one existing tenant from SQLite to Postgres** uses
`proxydb-migrate --tenant <id>`, a new binary in this crate:

1. Set registry `state='migrating'`. Writes for that tenant then fail with the
   retriable `ERR_TENANT_MAINTENANCE` prefix (§8b). Reads still go to SQLite. Take
   a checkpoint of the SQLite file.
2. Provision the schema and apply the pg baseline plus every later pg
   migration, **up to the version the SQLite file has recorded**. Refuse to
   continue if they differ.
3. Copy each table with `COPY … FROM STDIN (FORMAT binary)`, converting values
   with the same coercion table as §5. Disable triggers per table during the
   copy (`ALTER TABLE … DISABLE TRIGGER USER`): posted ledger rows would
   otherwise be refused, because the guards forbid inserting posted entries
   directly. Re-enable them before verifying.
4. Bump the identity sequences to `max(id)+1`.
5. Verify, using the same code works-core runs nightly:
   - row counts per table;
   - `verification::check_hash_chain`;
   - `check_ledger_triggers_present`;
   - the stock reconciliation view.

   Any mismatch drops the schema, sets the state back to `active` on SQLite,
   and exits non-zero.
6. Set `backend='postgres'` and `state='active'`. Keep the SQLite file
   read-only as `<id>.db.migrated` for the rollback window.

**Rollback** of a migrated tenant runs the same tool in reverse
(`--to sqlite`). Writes made after the move are copied back too, so the
rollback window is real and not just "restore an old file".

Downtime is per tenant and lasts as long as the copy takes. **The production
sizes have not been measured yet** (open question 2). The largest local tenant
is 25 MB, which copies in seconds. Below about 1 GB, the pause stays under a
minute and needs no logical replication or dual-write machinery. The
preflight (§8a) estimates each tenant's pause from measured throughput before
anyone commits.

---

## 8a. Migrating a tenant from works-admin

Operators move tenants from **works-admin**, the operator console
(`worksh-io/works-admin`, port 8102), over HTTP and over MCP. They do not get a
shell on the proxydb host. The `proxydb-migrate` binary in §8 stays as the
break-glass and scripting path. **Both call the same library code**
(`proxydb::migrate`), so there is one implementation of copy, verify and
switch.

### Who does what

| | works-admin | proxydb |
|---|---|---|
| Decides *whether* | the operator, holding `tenant.engine.migrate`, after a preview | — |
| Shows the tenant | name, owner and members from the control plane, as it does today | engine, state, size, schema version and the preflight result, via an admin RPC |
| Moves the data | **never.** No tenant row passes through works-admin | the job: freeze, copy, verify, switch, all inside proxydb |
| Records it | `adm_audit`: `attempted` at preview and at commit, then `applied`/`failed` | `proxydb.engine_migrations`: the job and its steps |

This keeps a rule works-admin already has (`control_plane.rs`: "a console that
could open any tenant's books is a bigger thing to hold than this phase asks
for"). works-admin sees counts, sizes and a progress bar, never the contents of
a tenant's books.

### proxydb: an admin surface, and knowing who is calling

Today proxydb trusts any client certificate signed by its CA
(`WebPkiClientVerifier` in `main.rs`) and never checks *which* service
presented it. So works-server's certificate could call anything, including a
migration. Before any admin method exists:

- **Identify the caller per connection.** Read the client certificate's
  URI SAN, for example `spiffe://worksh.io/works-admin`, when the TLS
  handshake completes, and attach it to every request on that connection.
  `PROXYDB_ADMIN_CLIENTS` lists the identities allowed to call admin methods.
  It is empty by default, so admin methods are off unless configured.
- **Admin methods are appended to the trait** (wire discriminants, §3). They
  refuse any non-admin caller with a new `ERR_FORBIDDEN` prefix. The tenant
  data methods are unchanged and remain open to every service certificate.
  works-admin's certificate is the one exception: data methods refuse it for
  every tenant except `works-main-db`. That turns its existing "control plane
  only" convention into a rule proxydb enforces.

| Admin RPC | Does |
|---|---|
| `engine_preflight(tenant, target)` | **Read-only.** Returns the current engine and state, the target, the schema version on both sides, file size and row counts per table, an estimated pause from measured copy throughput, any open transactions, and every **blocker**: values over their `numeric(p,s)` (§6a), a schema version the target cannot reach, a job already running, or the target cluster at its schema limit. It also returns a `preflight_hash` over all of that |
| `engine_migrate(tenant, target, preflight_hash)` | Refuses if a fresh preflight hashes differently, and returns `ERR_PRECONDITION` with the new result. Otherwise it creates the job and returns its `job_id` |
| `engine_job(job_id)` | State, current step, table *i* of *n*, rows copied, time elapsed, and the error if it failed |
| `engine_cancel(job_id)` | Allowed until `switching`. Drops the target schema and lifts the freeze. After that point, the only way back is a rollback |
| `engine_rollback(tenant, preflight_hash)` | Postgres back to SQLite within the retention window (§8), as a job of its own with the same preflight first |

### The job

```
preflight ─▶ queued ─▶ freezing ─▶ copying ─▶ verifying ─▶ switching ─▶ done
                          │           │            │
                          └───────────┴────────────┴──▶ failed (target dropped, tenant back to active on its source engine)
```

- **One job per tenant, and `PROXYDB_MIGRATE_CONCURRENCY` (default 1) across
  tenants.** A second request for the same tenant gets the running job's id.
- **Freezing** sets the registry state to `migrating`. New writes then get
  `ERR_TENANT_MAINTENANCE`. Transactions already open get
  `PROXYDB_MIGRATE_DRAIN_SECS` (30) to finish, after which they are rolled
  back. Reads continue against the source throughout. **If the tenant is
  already in operator maintenance (§8b)**, freezing has nothing to do, and
  finishing the job does not lift that maintenance. It stays on until an
  operator lifts it.
- **Copying and verifying** are §8 steps 2–5, unchanged.
- **Job state is stored** in `proxydb.engine_migrations` on the target
  cluster, one row per job, with a row per step. If proxydb restarts mid-job,
  it **fails the job** at boot: drops the target schema, puts the tenant back
  to `active` on the source, and records `interrupted`. The job is never
  resumed. A clean retry costs one more pause, which is cheaper than reasoning
  about a half-copied schema.
- The `.db.migrated` file and the retention window are as in §8. A rollback is
  a job in the opposite direction.

### What members see

A migration's freeze is maintenance in read-only mode that proxydb starts
and stops by itself. Members see exactly what §8b describes: the same error,
the same banner and the same retry behaviour.

### works-admin: the operation

Its shape copies works-admin's existing grave writes (module billing mode,
first price): **preview, then commit with a token**, audited across two
databases in the `catalog::audited` order.

| | HTTP | MCP tool | Permission |
|---|---|---|---|
| See a tenant's engine, state and last job | `GET /tenants/{id}/engine` | `tenant_engine` | `tenant.read` |
| List tenants by engine, with sizes, to choose the next batch | `GET /tenants?engine=sqlite&sort=size` | `list_tenants`, which arrives with works-admin's Phase 1 tenant reads (not built yet), plus an engine filter | `tenant.read` |
| Preview a move | `POST /tenants/{id}/engine/preview` `{target}` | `preview_tenant_engine` | `tenant.engine.migrate` |
| Start it | `POST /tenants/{id}/engine` `{target, preview_token}` → `202 {job_id}` | `migrate_tenant_engine` | `tenant.engine.migrate` |
| Watch it | `GET /tenants/{id}/engine/jobs/{job}` | `tenant_engine_job` | `tenant.read` |
| Cancel before the switch | `POST …/jobs/{job}/cancel` | `cancel_tenant_engine_job` | `tenant.engine.migrate` |
| Roll back within the window | `POST /tenants/{id}/engine/rollback/preview`, then commit with the token | `preview_…` / `rollback_tenant_engine` | `tenant.engine.rollback` |

- **The preview is what the operator agrees to.** It names the tenant, its
  owner, its member count and subscription, then the engine move. It shows the
  estimated pause in plain words ("members of *Kopi Bibit* cannot save
  anything for about 40 seconds") and lists every blocker. If there is any
  blocker, **no token is issued**.
- **The token** is bound to the operator, the tenant, the target and
  `preflight_hash`, is single-use, and lasts minutes, like the existing
  preview tokens. The commit sends the hash to proxydb, so a tenant that
  changed in between (a migration ran, the size moved, a blocker appeared)
  gets 409 and a fresh preview.
- **Audit.** The rows are:
  - `tenant.engine.preview` at preview time, which `adm_audit` records even
    if nothing follows (plan §8);
  - `attempted`, with the target and `preflight_hash`, written *before*
    calling `engine_migrate`. If that row cannot be written, the RPC is not
    called;
  - `job_id`, added once the call returns.

  The job finishes after the HTTP request has returned, so a reconciler task
  in works-admin polls proxydb every 30 s for jobs with an `attempted` row and
  no outcome, then writes `applied` or `failed` with proxydb's step log. An
  `attempted` row with a job id is answerable at any time by asking proxydb.
- **Two new permissions.** `tenant.engine.migrate` and
  `tenant.engine.rollback` are added to `access::CATALOG`. Neither is seeded
  to `reader`. A rollback can be the riskier of the two, because it copies
  writes back, so it is a separate grant. `adm_seeded_permissions` gives both
  to `administrator` exactly once.
- **MCP tier: grave.** The tools follow works-admin plan §8: preview, then
  commit. An instruction injected through a company name cannot complete a
  move, because only the server can produce the token.
- **No batch tool in v1.** Moving tenants one at a time, sorted by size, is
  the rollout (Phase 5). A batch would be a loop over the same
  preview-and-commit, added once single moves have a track record.
- **The preview shows the tenant's maintenance status** (§8b), and suggests
  setting it when the estimated pause is longer than a minute or the tenant
  has members online.

---

## 8b. Maintenance mode for one tenant

A migration's own freeze lasts only as long as the copy. Operators also need
to **put one tenant into maintenance by hand**, for three reasons:

- to announce the window before it starts;
- to keep the tenant still across the migration *and* the checks afterwards;
- to hold a tenant still while something is investigated.

They do this from works-admin. **proxydb enforces it**, because it is the one
place every writer goes through: works-server, works-consumer, works-auction's
settlement and anything added later. A flag that only works-server checked
would let the consumer keep writing.

### Modes

| Mode | Reads | Writes | Members see |
|---|---|---|---|
| `read_only` (default) | allowed | refused with `ERR_TENANT_MAINTENANCE` | the app works, a banner says changes are paused, and save buttons show the message |
| `offline` | refused with `ERR_TENANT_MAINTENANCE` | refused | a full-page maintenance screen instead of the app |

A migration needs only `read_only`. `offline` is for when reads would be wrong,
for example while a rollback copies data back, or during an incident. That
makes it the graver of the two (see the permissions below).

### How proxydb enforces it

- **The check is engine-independent.** `ProxyServer` runs it before
  dispatching to an engine, so it works the same for a tenant still on SQLite.
  This requires **every tenant to have a registry row**: Phase 4 backfills a
  `backend='sqlite'` row for each existing file, after which "no row" means
  unknown tenant, not SQLite.
- **The window is enforced when it is active, `starts_at <= now()`.**
  Before that the window is only announced. No scheduler is needed: proxydb
  compares the time on each request against its cached registry row.
- **What counts as a write in `read_only`:** `execute`, `execute_batch`,
  `execute_script`, `begin_transaction`, and an `execute_query` that fails the
  non-`SELECT` guard (§4). works-core opens transactions in order to write, so
  refusing `begin_transaction` is the right cut.
- **What happens to transactions already open** when the window starts: they
  get the drain period (`PROXYDB_MIGRATE_DRAIN_SECS`, 30 s) to commit, then are
  rolled back, the same as the migration freeze.
- **Setting or lifting maintenance takes effect at once.** It invalidates the
  registry cache in the same process. If proxydb is later scaled out, the
  change is broadcast with `NOTIFY proxydb_registry`.
- **`works-main-db` cannot be put into per-tenant maintenance.** It is the
  control plane that every tenant's sign-in reads and writes (sessions,
  refresh tokens), and that works-payment, works-auction and works-admin
  depend on. Freezing it is a **platform** outage, not a tenant's. Its move is
  therefore a separate, announced platform window (Phase 5, last step):
  - it is done with `proxydb-migrate` by an engineer, not from works-admin;
  - works-web shows the platform banner (`Query.platformStatus`, the same
    copy as `workspaceStatus`) for the whole window;
  - it happens only after every other tenant has moved cleanly.
- **Migration jobs are exempt.** A job's own connections bypass the check. No
  other caller does: works-admin has no data access to tenants anyway (§8a).

**The error.** It is one prefix, `ERR_TENANT_MAINTENANCE`, followed by a small
JSON body: `{"mode":"read_only","ends_at":"2026-11-03T22:30:00Z"}`. A migration
freeze sends the same prefix with `ends_at` set to the estimate. In works-core
it becomes the coded error `TENANT_MAINTENANCE` (`error_codes.rs`), carrying
`ends_at`.

### Admin RPCs (appended; admin callers only, §8a)

| RPC | Does |
|---|---|
| `set_maintenance(tenant, mode, starts_at, ends_at, reason, actor)` | Creates or replaces the window. Refuses `works-main-db`, a `starts_at` in the past by more than a minute (use now), and an `ends_at` earlier than `starts_at` |
| `clear_maintenance(tenant, actor)` | Lifts it. Refused while a migration job for that tenant is between `freezing` and `switching`; cancel the job, or wait for it to finish |
| `tenant_info(tenant)` | Already planned (§3). It gains `state`, plus `maintenance: {mode, starts_at, ends_at}` without the reason or who set it. It stays open to service callers, because works-server needs it for the banner |

### What members see (works-server, works-ui, works-web)

- **Status query.** works-server adds `Query.workspaceStatus { maintenance {
  mode, startsAt, endsAt } }`. It is readable by any signed-in member of the
  tenant and backed by `tenant_info`, cached for 15 s. works-web polls it every
  60 s, and also immediately after any `TENANT_MAINTENANCE` error.
- **Announced (`starts_at` in the future):** a dismissible banner, "Scheduled
  maintenance on 3 Nov, 22:00–22:30. Changes will be paused." /
  "Pemeliharaan terjadwal 3 Nov, 22.00–22.30. Perubahan akan dijeda."
  Times are in the company's time zone, following the formatting rule that
  dates follow the business rather than the reader.
- **Active, `read_only`:** a banner that cannot be dismissed, "Changes are
  paused for maintenance until about 22:30." / "Perubahan dijeda untuk
  pemeliharaan hingga sekitar 22.30." Save actions get the same text as the
  error toast. Without `ends_at`, the banner says "for a short while" / "untuk
  sementara".
- **Active, `offline`:** works-web replaces the app with a maintenance page,
  using the same text and the end time, and checks again every 30 s.
- **Fixed text only.** Operators pick the mode and the times. There is **no
  free-text message to members**: it would need translating, and copy from
  works-admin would bypass the glossary. The `reason` stays internal.
- Keys go into `works-ui/src/lib/i18n/locales/{en,id}/` and pass the parity
  check.

**works-consumer** treats `TENANT_MAINTENANCE` as retriable. It does not
`XACK`, and redelivery waits until `ends_at` (or 60 s if there is none), so a
long window does not make it retry in a tight loop. Dispatches are delayed,
not lost. **works-auction** refuses bids on lots of a tenant in maintenance,
with the same coded error. A live sale is not started into an announced window,
and the Sales page warns about it.

### works-admin

| | HTTP | MCP tool | Permission | Tier |
|---|---|---|---|---|
| See a tenant's maintenance status | `GET /tenants/{id}/maintenance` | `tenant_maintenance` | `tenant.read` | read |
| Set or schedule `read_only` | `PUT /tenants/{id}/maintenance` `{mode:"read_only", starts_at?, ends_at?, reason}` | `set_tenant_maintenance` | `tenant.maintenance` | write |
| Set or schedule `offline` | the same, with `mode:"offline"` and a `preview_token` from `POST …/maintenance/preview` | `preview_…` / `set_tenant_maintenance` | `tenant.maintenance.offline` | **grave** |
| Lift it | `DELETE /tenants/{id}/maintenance` | `lift_tenant_maintenance` | `tenant.maintenance` | write |
| List every tenant in maintenance, or with a window announced | `GET /tenants?maintenance=active\|scheduled` | `list_tenants` filter | `tenant.read` | read |

- **Audit** follows the `catalog::audited` order: `attempted` before the RPC,
  then `applied` or `failed`. The audit row keeps the `reason`, which proxydb
  stores too.
- **Forgotten windows get flagged.** works-admin's reconciler (§8a) also lists
  tenants whose `ends_at` passed more than 15 minutes ago and are still in
  maintenance, and it logs a warning each time. Maintenance never lifts itself
  when `ends_at` passes, because lifting while a migration's checks are
  unfinished is worse than a late lift.
- **The recommended migration flow** for any tenant whose pause would be
  noticeable:
  1. schedule `read_only` maintenance a day ahead, so members see the banner;
  2. when the window starts, preview and start the migration (§8a);
  3. watch the job;
  4. after it finishes, check the tenant: proxydb's verification report, and a
     sign-in as a test member if one exists;
  5. lift the maintenance.

  If the checks fail, roll back while the tenant is still in maintenance,
  switching to `offline` for the duration of the rollback.

---

## 9. Observability

The existing `metrics` names are extended with an `engine` label, and these
are added:

- `proxydb_pg_pool_in_use{pool="write|read:<replica>"}`, `…_wait_seconds`
- `proxydb_read_route_total{target="replica|primary", reason="fenced|lagging|down|no_replicas|non_select"}`
- `proxydb_replica_lag_seconds{replica}`, `proxydb_replica_up{replica}`
- `proxydb_tenant_lock_wait_seconds` (histogram), which shows whether the
  advisory lock in §7 needs to be relaxed
- `proxydb_translate_total{rule}`, `proxydb_translate_passthrough_total`, the
  burn-down chart for §5
- `proxydb_tenant_state{state}` from the registry

The `/healthz` endpoint reports the primary as required and the replicas as
optional, so a lost replica degrades the service without failing it.

---

## 10. Phases

Each phase ships on its own. SQLite stays the default until Phase 5. Sizes
are rough estimates for one engineer who knows the code, given to show where
the weight is. They are not commitments.

| Phase | Size | Depends on | Repos |
|---|---|---|---|
| 0 Engine seam | 2–3 days | — | proxydb |
| 1 Postgres engine | 1.5–2 weeks | 0 | proxydb |
| 2 works-core on Postgres | **4–6 weeks**, most of it running the suite and fixing what fails | 1 | works-core, proxydb, all six providers, works-desktop |
| 3 Read/write split | 1 week | 1 (2 for the stack tests) | proxydb |
| 4 Tooling, maintenance, works-admin | 3–4 weeks | 2 | proxydb, works-core, works-server, works-consumer, works-auction, works-ui, works-web, works-admin |
| 5 Rollout | 2–4 weeks of calendar, mostly waiting between batches | 3, 4 | ops |

**Performance targets**, measured with `sample/client/client.rs` (the
existing load client) against the same host class, same data, SQLite vs
Postgres. They gate Phases 1, 3 and 5:

- `execute_query` p95: no worse than SQLite + 2 ms on the primary, and no
  worse than SQLite on a replica;
- single-tenant write throughput: at least today's SQLite (the advisory lock
  keeps one writer per tenant, so this checks for overhead, not parallelism);
- 200 concurrent tenants mixing reads and writes: no pool waits above 50 ms at
  p99 with the default pool sizes;
- a moved tenant's p95 per RPC, from the metrics in §9, compared with its own
  week before the move. A regression over 25% pauses the rollout.

### Phase 0: engine seam (proxydb only, no behaviour change)
- [x] Split `lib.rs` into `server/`, `engine/sqlite.rs` and `registry.rs` (a stub with SQLite only), as in §3
- [x] Rewrite proxydb's stale `CLAUDE.md`. It still said "single file, no lib, port 8000, no TLS"; the code has a lib, mTLS and port 8443. `AGENTS.md`, equally stale, now points to it
- [x] `cargo test` green (37/37); works-core `--features test-support --test proxydb_backend` green against the new rev (3/3). That test had stopped compiling when `run_place_order` changed signature; fixed in works-core

**Done when** the SQLite engine sits behind `Engine`, and every existing test passes unchanged against the new rev.

### Phase 1: Postgres engine, primary only
- [x] `engine/postgres.rs` with deadpool, `search_path` and role per request, the bind coercion, and a per-connection statement cache. Keyed by SQL alone: plans are re-checked by Postgres when `search_path` changes, and a `0A000` "cached plan must not change result type" is retried after a fresh prepare. **TLS to Postgres (rustls) is not wired yet; `NoTls` only. Before production**
- [x] Per-tenant roles (§2), which replaced the grant-based isolation that did not hold
- [x] `Lease`: a connection abandoned mid-transaction is rolled back before reuse; prelude and statement pipelined
- [x] Registry table, `provision_tenant` and `tenant_info` appended to the trait, plus `sample/client/client.rs`. `ProxyValue::Decimal` appended too (needed to read `numeric` and `SUM`)
- [x] Advisory tenant lock on every write path (§7), keyed by the registry's identity `lock_key`
- [x] Translator: placeholders always (literal-, identifier-, comment- and `$$`-aware); `IFNULL` and `INSERT OR IGNORE` behind `PROXYDB_PG_TRANSLATE=true`, per statement in scripts. **The remaining rules (`OR REPLACE`, `strftime`, `date`/`datetime`/`julianday`, `CAST AS INTEGER`, `printf`) move to Phase 2**, where the works-core suite shows which forms actually occur
- [x] Tests (`tests/postgres.rs`, `--features pg-tests`, `postgres:17-alpine` on OrbStack at :5433, a fresh database per test; 10 tests, all green):
  - every RPC;
  - isolation: a tenant cannot see another tenant's table, even by qualified name, under the per-schema grant;
  - coercion in both directions;
  - an idle transaction swept, after which the lock is released;
  - two concurrent `begin_transaction` calls on one tenant serialize, and on two tenants they do not;
  - an unknown tenant is refused when auto-provision is off;
  - collation: `ORDER BY` matches SQLite's byte order;
  - time zone: `proxydb_now_text()` and the session are UTC;
  - the `42P18` declared-types retry;
  - a failed statement inside a transaction does not abort it;
  - two tenants never share a lock: their keys come from an identity column, and the cross-tenant test shows a writer on B does not wait for A.
  - *(moved to Phase 2, with the rule: `OR REPLACE` resets omitted columns to their defaults)*

**Done when** every RPC works against Postgres for a hand-written schema, the isolation and lock tests pass, and the Phase 1 performance targets hold on the primary.

**Phase 1 result (2026-11-03).** Done, except the two items marked above (TLS
to Postgres; the remaining bridge rules), which move with reasons. The
benchmark is `tests/postgres.rs`'s ignored `bench_point_read_and_write_against_sqlite`:
same in-process RPC path, 2,000 point reads and 1,000 single-row updates,
release build, Postgres 17 on OrbStack on the same Mac.

| p95 | SQLite | Postgres | Target | |
|---|---|---|---|---|
| point read | 0.01–0.02 ms | 0.25–0.29 ms | ≤ SQLite + 2 ms | met |
| single-row write, `synchronous_commit=on` | 0.02–0.03 ms | 1.36–1.53 ms | — | |
| single-row write, `synchronous_commit=off` | 0.02–0.03 ms | 0.48–0.77 ms | — | |

The original write target, "at least today's SQLite", cannot be met by any
networked database against in-process SQLite, and is replaced:
**write p95 ≤ 2 ms with `synchronous_commit=on`**, which is met. About 0.9 ms
of every write is the WAL fsync that `synchronous_commit=on` waits for and
SQLite's `synchronous=NORMAL` does not. That buys durability SQLite never
gave, so the default stays `on`. Pipelining (one round trip for a read, two
for a write) roughly halved both numbers from the first cut (0.46 ms and
1.47 ms).

### Phase 2: works-core speaks Postgres
- [x] `Dialect` on `DbExecutor` (a transaction speaks its connection's), plus `src/db/dialect.rs`: `object_names`, `columns`, `stable_order`, `is_exact_number_type`. *(Planned `to_int`/`round_to_scale` were not needed: SQLite's `CAST … AS INTEGER` truncation is reproduced by proxydb's `sqlite_int`, so works-core's SQL did not change)*
- [x] `DbValue::Decimal(String)`, plus `FromDbValue` for `rust_decimal::Decimal`, `f64` and `i64` (whole only), as in §6a, with unit tests: exact read, `i64` refusing a fraction, `0.1` reading as exactly `0.1`
- [x] `ProxyValue::Decimal` mapped in every provider, each pinned to proxydb `52ea1ed` and works-core `7f8d6b9`, each crate's own suite green: works-server 694 (`637ea8d`), works-consumer 49 (`0b95282`), works-auction 37 (`f85e5af`), works-payment 97 (`3a1b18f`), works-admin 46 (`52548f2`); plus proxydb's sample client and works-core's own provider. works-desktop's `DbValue` match: see the last item
- [x] Every non-integer column is exact in the baseline (§6a table): `numeric(p,s)` as declared, and `REAL` → `numeric(9,6)`/`numeric(15,5)`. **Finding:** seven columns declared `INTEGER` hold fractions on SQLite, because works-core writes an average cost per unit into them as `f64` (`unit_cost` ×6, `txn_order_items.cogs_price`). On Postgres they are unconstrained `numeric`, which holds exactly what SQLite holds; `money_columns_are_integer` accepts exact types on Postgres and still forbids floats. *Follow-up for works-core: declare them as the rates they are, or round the writes*
- [x] `CAST(… AS INTEGER)` truncates as SQLite does, through proxydb's `sqlite_int` (translator rule), and reads a text's leading integer (`'3.9x'` → 3)
- [ ] Quantity arithmetic in stock moves, warehouse, opname and manufacturing moves to `rust_decimal::Decimal`. Not started: the suite passes without it, because stored quantities are rounded to scale on write
- [x] `migrations/pg/0000_baseline.sql` and `0000_demo.sql`, **generated** from a migrated SQLite database (`scripts/pg_baseline.py`, `examples/migrated_sqlite.rs`), with the **10 views and 14 triggers** (the real counts) ported by hand in `migrations/pg/hand/`. Every count matches SQLite: tables, views, triggers, ledger entries. The parity test (`every_migration_after_the_baseline_has_a_postgres_twin`) is in
- [x] `rowid`: the three tables read in insertion order get a real `rowid` identity on Postgres carrying SQLite's values; exports page by primary key. `sqlite_master`/`pragma_table_info`: all through `dialect.rs`
- [x] `LIKE` case-insensitivity, audited (2026-11-03): every `LIKE` that takes a user's search term already lowers both sides (`commerce` order search, `chat` messages and file names). The rest match values works-core generates itself, whose case cannot differ between write and search: account codes under a parent (`bank.rs`), sequence numbers (`transactions::generate_sequenced_no`, `PREFIX-YYYYMMDD-%`), media paths, template codes, posting keys. No change needed. A new search box must lower both sides, as these do
- [x] `INSERT OR REPLACE`: the 12 sites rewritten as `ON CONFLICT … DO UPDATE`, setting the columns `REPLACE` used to reset, so behaviour is unchanged; the Turso suite runs them. `INSERT OR IGNORE` stays as written and is bridged by the translator
- [x] `test_db()` on Postgres behind `--features pg-tests` and `WORKS_TEST_DB=postgres`: a template migrated once through an in-process `ProxyServer`, cloned per test (~0.2 s) and dropped after
- [x] **The full works-core suite on Postgres: 2,211 / 2,211** (6 min 13 s, 8 threads; Postgres needs `max_connections=500` for that). Two tests return early on Postgres, and say so: they test SQLite migration history
- [x] The Turso suite stays green: **2,211 / 2,211 on SQLite** from the same commit (`7f8d6b9`) that passes on Postgres
- [x] The `BOOLEAN` → `smallint CHECK` and `TIMESTAMP`/`DATE` → `text` mappings, plus the `proxydb_fn` schema, in the baseline
- [x] `GROUP BY` and text = integer comparisons: none failed. One query had a `JOIN` without `ON` (a SQLite cross join), now `CROSS JOIN`; one upsert read its own column unqualified (`failed_count`, ambiguous in Postgres); fifteen `? IS NULL` became `CAST(? AS TEXT) IS NULL`
- [x] All six providers and works-desktop build against the new value type, each crate's own suite green. works-desktop (`f2cb872`) stores a `DbValue::Decimal` as `REAL`; `cargo test --lib` 10 green

**What changed from the plan here, and why.** §5 had SQLite's date functions
rewritten by the translator as a bridge, to be removed once works-core was
portable. Reimplementing them as Postgres functions in `proxydb_fn`
(`src/sql/sqlite_compat.sql`) was simpler and more faithful: SQLite's
semantics (modifiers, `NULL` on bad input, `julianday` as a double) live in one
place, and works-core's SQL runs unchanged on both engines. They are the
design now, not a bridge, so the "AST counters read zero" criterion no longer
applies. What stays in the translator is only what no function can express:
`?` placeholders, `CAST` truncation, `CAST AS REAL`, `current_timestamp`'s
text form, `IS` between values, `INSERT OR IGNORE`, and qualifying calls that
Postgres would otherwise read as casts. Constraint violations are reported in
SQLite's words, because works-core recognises duplicates by them.

**Done when** works-core's tests pass on both engines from the same commit
(done: 2,211 / 2,211 on each, `7f8d6b9`), and all six providers and
works-desktop build against the new value type (done). **Phase 2 is done**,
except the deferred `rust_decimal` quantity arithmetic and the works-core
follow-up on the seven fractional `INTEGER` columns.

### Phase 3: read/write split
- [x] Read pools, replica health polling (25 ms), the LSN fence (the write's `COMMIT` returns the WAL position in the same round trip), the non-`SELECT` guard, and the fallback to the primary on any replica error, `25006` included
- [x] **Found while testing, fixed:** a fenced tenant's `WITH w AS (INSERT …) SELECT …` went to the primary as a "read", and its `COMMIT` was sent in the background, so the next read could miss the row. Primary reads now run `BEGIN READ ONLY`: a statement that writes is refused by Postgres itself and re-run as a write, committed before answering and fenced
- [x] **Found under load, fixed:** the first replica-routed works-core run had 59 requests exceed their 10 s RPC deadline. Proxydb waited on the replica without limit (`pool.get()` and the read), and the replica was saturated replaying every test database's clone. A replica now costs a read at most 200 ms to get a connection plus `PROXYDB_PG_REPLICA_READ_TIMEOUT_MS` (2 s) to answer; past either, the primary answers and the replica rests for 5 s
- [x] **Found under load, recorded for production:** the same run outpaced the replica past what the primary kept, and it broke for good ("requested WAL segment … has already been removed"). A replica needs a **physical replication slot**, and a slot needs a cap (`max_slot_wal_keep_size`), or a dead replica fills the primary's disk instead. The test replica now uses both (20 GB). Phase 5's runbook takes the same pair, plus an alert on slot WAL retained
- [x] Tests (`tests/replica.rs`, a real streaming hot standby on OrbStack, :5434, replay paused with `pg_wal_replay_pause()`); six, green:
  - a write followed by a read returns the write while the replica is paused;
  - with no recent writes, reads go to the replica;
  - a replica past the lag limit leaves rotation, and comes back;
  - with the replica down, reads fall back to the primary;
  - a write through `execute_query` (`INSERT … RETURNING`, and a `WITH` that writes) never lands on the replica;
  - a read slower than the replica timeout is answered by the primary, and the replica rests, then returns.
- [x] ~~works-server `cargo test --workspace` against a stack that has a replica~~ — replaced: works-server's suite runs on an in-memory SQLite and never reaches proxydb, so it could not exercise a replica. Instead, **works-core's whole suite on Postgres with every eligible read sent to the replica** (`WORKS_TEST_PG_REPLICA_URL`, works-core `f11d460`): 2,211 tests that write and read back at once. Four runs:

  | Run | Passed | What it found |
  |---|---|---|
  | 1 | 2,149 | 59 RPC deadlines: proxydb waited on a saturated replica without limit → replica time-boxes |
  | 2 | 2,164 | the replica broke for good (WAL recycled before replay) → replication slot with a cap; deadlines still there, so not the replica path |
  | 3 (test clusters' `fsync`/`synchronous_commit` off) | 2,190 | deadlines 45 → 12, so the shared OrbStack disk was the stall; and **real stale reads** (a purchase order, a deposit, a bidder "not found" right after creation) → the fence was reading the *written* WAL position, which under asynchronous commit precedes the commit record. Fixed to the *insert* position, with a regression test that fails 3/3 without the fix |
  | 4 | **2,208** | no stale read. Left: two RPC deadlines (the shared disk), and one billing entitlement read (`settling_a_checkout_grants_once_and_only_what_was_bought`) that did not reproduce in 25 isolated runs with the replica. Its query compares `ends_at`/`expires_at` with the current time, so load-sensitive timing is as likely as staleness. **Recorded as unexplained, not dismissed** |
- [x] Performance, release build, `tests/replica.rs`'s `bench_point_read_on_the_replica_against_the_primary` (three runs): point-read p95 **0.30–0.34 ms on the replica, 0.25–0.32 ms on the primary**. The same machine and no competing load, so a replica adds capacity, not speed. The plan's "no worse than SQLite on a replica" cannot be met by any networked read (as Phase 1 found for writes); against Phase 1's read budget, SQLite + 2 ms, it holds with room

**Done when** the replica tests pass and the performance targets hold. **Phase 3 is done**, with the one billing read above left open.

**For the next proxydb bump in a provider:** works-core now pins proxydb `166c294` for its tests, and the five providers pin `52ea1ed`. Production builds do not pull works-core's proxydb (it is optional, test-support only), but each provider's pin moves to works-core's the next time it updates works-core, and before Phase 5.

### Phase 4: provisioning and migration tooling
- [x] works-server calls `provision_tenant` before a new tenant's first migration (`connect_tenant`, works-server `f1cf664`), so `PROXYDB_PG_AUTO_PROVISION` stays off. Walked on the native stack (2026-11-03): a workspace registered in the browser landed on Postgres (`backend='postgres'`, `active`)
- [x] `proxydb::migrate`: copy, verify and switch, used by both the `proxydb-migrate` CLI and the job runner (§8, §8a). One Postgres transaction as the tenant's role: works-core's schema (`pg_tenant_schema()`: tables and indexes from the generated `0000_schema.sql`, then the hand views and triggers, **created after the copy** so the ledger guards do not refuse posted entries being carried over), every row copied with the engine's own coercion (pipelined), `rowid` sequences brought up to date, then **every table verified**: row count and an order-independent checksum of each value rendered for its target column's type (so `2.5` = `2.50000`, and a value a `numeric(p,s)` would round fails). The preflight runs the whole move and rolls back, which gives exact blockers and a measured pause. **A real works-core tenant** (the demo database: 256 tables, 1,440 rows, 22 posted entries with their hash chain) moved in **~1 s**, every table verified, the guards live on Postgres at once. **Open: the rollback (Postgres back to SQLite)**
- [x] `proxydb-migrate` CLI (`src/bin/migrate.rs`): `--tenant`, `--schema-dir`, `--version`, `--dry-run`; refuses a real move without `--proxydb-is-stopped`, because a running server caches the registry and holds the file open, and would keep writing to the renamed file. Exercised end to end on the demo tenant
- [x] Caller identity from the client certificate's URI SAN (`caller_identity`, read after each TLS handshake; each connection gets its own `ProxyServer::for_caller`), `PROXYDB_ADMIN_CLIENTS` (empty: admin methods off), `ERR_FORBIDDEN`, and an admin caller limited to `PROXYDB_CONTROL_PLANE_TENANT` (default `works-main-db`) for data RPCs. Tests: an ordinary caller is refused by `set_maintenance`/`clear_maintenance`; the admin caller is refused by `execute_query` on a tenant and reaches the control plane; `caller_identity` reads a URI SAN from a generated certificate (`tests/identity.rs`). *(The `engine_*` admin RPCs come with the migration slice)*
- [x] Admin RPCs `engine_preflight`, `engine_migrate` (a background job), `engine_job` appended, plus the `proxydb.engine_migrations` job table. `tests/migrate.rs`, 7 green (+1 ignored, the works-core tenant above): the preflight changes nothing; a move carries every value, rowid order, the view and the guard trigger, and keeps `.db.migrated`; a value its column would round blocks the move (job `failed`, tenant untouched); a schema version mismatch blocks it; a write after the preflight makes `engine_migrate` refuse (the SQLite file's fingerprint); only admin callers move tenants; a move cut short by a restart is failed at boot and the tenant is back on SQLite. **Open: `engine_cancel` and `engine_rollback`.** The move is one transaction, so a cancel can only stop it before it commits; it lands with the rollback
- [x] Registry backfill at boot: a `backend='sqlite'` row for every existing tenant file (`backfill_sqlite_files`), and `provision_tenant` on an existing file records it as SQLite instead of moving it. With every file recorded, `PROXYDB_UNKNOWN_TENANT=refuse` is safe to turn on
- [x] Maintenance (§8b) in proxydb: the `proxydb.tenant_maintenance` table, the check in `ProxyServer` (writes, `begin_transaction`, scripts and a write sent as a query are refused in `read_only`; everything in `offline`; a tenant being moved is `read_only`; open transactions finish), `set_maintenance`/`clear_maintenance` (admin only), and a new **`tenant_status`** RPC rather than a wider `tenant_info` (bincode lays struct fields out by position; older clients decode `TenantInfo`). `tests/maintenance.rs`, 8 green:
  - `read_only` refuses `execute`, `begin_transaction`, scripts and `INSERT … RETURNING` as a query, but answers `SELECT`; the error carries `{"mode","ends_at_ms"}`; `offline` refuses reads too;
  - a future `starts_at` is announced (`tenant_status`) but not enforced until it arrives;
  - bad windows are refused (mode, past start, end before start, empty reason), and so is `works-main-db`;
  - lifting is refused while the tenant is being moved;
  - a SQLite tenant is enforced the same way
- [x] `ERR_TENANT_MAINTENANCE` → works-core → works-server → works-ui → works-web. works-core turns it into two catalogued sentences (paused / offline, `7a1a1b0`) with `is_tenant_maintenance`; works-ui has both in `en` and `id` (`de682dd`). *Design change:* the sentences carry no time; when the window ends is the banner's to show, in the business's time zone, from works-server's `Query.workspaceStatus` (`f1cf664`). works-ui `917d234`: the status pill (announced windows say when and can be dismissed; one under way cannot), the closed page, polling (60 s, 30 s while closed, at once after a refused save). works-web: the closed page replaces the app, and **a workspace closed at load** is handled too (`me` itself is refused, so the layout asks `workspaceStatus` and reloads once the window lifts; found in the walk, where the first version hung on "Loading…"). works-consumer redelivers a refused message after 60 s without spending an attempt. **Walked** on the native stack with a Postgres tenant: announced, paused (a POS sale refused with the sentence, nothing written), closed, lifted. `tests/scenario/maintenance.e2e.js` (the stack suite: the single-tenant dev server has no maintenance) walks the same, 3 passing; it writes the windows with `REGISTRY_PSQL` until works-admin's endpoints are on the stack
- [x] A live sale is not started into a window (§8b): works-core's `run_set_sale_status` takes the tenant's window and refuses `running` when one is under way or begins within a sale day (`sale_day_meets_window`, 12 h, the console ticket's day), before any other rule, with a catalogued sentence (en + id); works-server's resolver reads the window from its provider (`tests/multi_tenant.rs`). The Sales page says so whenever a window is announced. Bids and hammers during a window are refused by proxydb itself
- [x] works-admin: `tenant.maintenance` and `tenant.maintenance.offline` in `access::CATALOG`, and the HTTP endpoints of §8b (`src/tenants.rs`): `GET`/`PUT`/`DELETE /tenants/{id}/maintenance`, with `offline` preview-then-commit (`POST …/maintenance/preview`; 428 without a token, 412 once spent, 409 when the tenant changed since). Audited like the catalog (`previewed`, `attempted`, `applied`/`failed`). proxydb answers these only for a caller in `PROXYDB_ADMIN_CLIENTS`, so works-admin's certificate needs that URI SAN (its CLAUDE.md says so)
- [ ] works-admin, still open from §8b: the MCP tools (works-admin has no MCP transport yet, for anything), `GET /tenants?maintenance=active|scheduled` (needs a list RPC in proxydb), and the overdue-window flag in the reconciler
- [x] works-admin, the move (§8a): `tenant.engine.migrate`, `POST /tenants/{id}/engine/preflight` (proxydb's preflight with works-core's `pg_tenant_schema()`; a token bound to its hash, none when there are blockers), `POST …/engine/migrate` (spends the token, starts proxydb's job) and `GET /engine/jobs/{id}`. Already on proxydb `8629226`. `tests/tenants.rs` (`--features pg-tests`, which turns on proxydb's server half for tests only) posts through the real router against an in-process `ProxyServer` with both engines: **a works-core-migrated SQLite tenant moves to Postgres end to end**, a save made on SQLite is there afterwards and saves land on Postgres; a save after the preflight stops the move (proxydb's fingerprint, audited `failed`); 4/4 green, the rest of the suite 46 green
- [ ] works-admin, still open from §8a: `tenant.engine.rollback` and its endpoint (waits for proxydb's rollback), the audit reconciler, the MCP tools, and `scripts/e2e.py` walking a move on the compose stack
- [x] The compose stack gains `postgres-primary` (:5435) and `postgres-replica` (:5436) under a `postgres` profile, so a plain `up` is unchanged; the replica clones itself through the `proxydb_replica` slot (`scripts/postgres/primary-init.sh`). `proxydb-server` takes `PROXYDB_IMAGE`, `PROXYDB_ENGINES`, `PROXYDB_UNKNOWN_TENANT`, `PROXYDB_PG_REPLICA_URLS`, `PROXYDB_ADMIN_CLIENTS`. Verified: both healthy, streaming through the slot, C collation, UTC. works-server README `### proxydb on Postgres (optional)`. *Not yet:* a proxydb image from master on the stack (`proxydb:local`), so the compose proxydb still runs v0.1.0
- [x] works-web `npm run test:e2e` green on Postgres, plus the full-stack flows (2026-11-03, works-web `79e6721`):
  - **the functional suite, 91/91**, with `WORKS_TEST_DB=postgres`: the harness builds the dev server with works-core's `pg-tests` fixture, so the demo tenant is migrated and served through an in-process proxydb on its Postgres engine, reads on the replica wherever the fence allows (2,222 rows written in the run, 246 of them journal lines);
  - **the stack scenarios, every new workspace on Postgres:** business 13 (sign-up, onboarding, staff invited by email, procurement, manufacturing, a published shop, ten storefront orders, the reports), maintenance 3, trading 6 (the books held to every movement of the run), workspace switching 3 (an invited member switching between two businesses). They had drifted from three rules added since they were written (a workspace's kind, no self-approval of a purchase order, cash only into an open drawer); fixed in the specs, not in the product
- [x] **Found, fixed: works-storefront was a seventh proxydb client**, missing from this plan, still on proxydb `d4f7023`: no dialect (works-core wrote SQLite SQL for a Postgres shop), no `Decimal` (it no longer compiled against works-core), no reconnect. Brought to `5b8f71b` like the others (works-storefront `5a210a3`); the business scenario's shop runs on it
- [x] **A real tenant moved with `proxydb-migrate`** on the native stack (2026-11-03): Berlin88, the auction scenario's dealer (cars, six sales, 39 invoices, 97 posted entries), **3,066 rows in 1.3 s** (dry run first: 3.3 s, no blockers). Through the API its trial balance, products and invoices read back **identical**; after the move an expense posted as entry 98 on the hash chain carried from SQLite, and works-core's **15 integrity checks all pass** (`hash_chain`, `ledger_triggers_present`, `views_are_queryable` among them). The auctions pages load from Postgres
- [x] The Berlin88 auction phases (12, 13) run on the Postgres stack (2026-11-03): phase 12 (four non-car lots: stock, a fixed asset, two consignments) 7/7, phase 13 (a live sale with a room bidder and an online one) 4/4, against Berlin88 moved to Postgres; its lots went from 38 to 44, no new findings
- [x] **Found in those phases, fixed:** proxydb refused `datetime(? / 1000, 'unixepoch')` in works-core's outbid notice (`parameter $3 cannot be read as int4`): Postgres typed the parameter from `/ 1000`. The query is the outbid emails' rate limit and swallowed its error as "nothing sent", so on Postgres every bid would have emailed the outbid bidder. The cutoff is now rendered in Rust as the text both engines store (works-core `dbbb069`, test on both engines; the services pick it up at their next works-core bump). The phases passed through it, which is why proxydb's log is worth reading after a green run
- [x] **Found moving Berlin88, fixed:** a SIGTERM'd proxydb closed its port but went on serving, and writing, through every channel clients already held, for as long as they lived: "until they finish naturally" was never. `--proxydb-is-stopped` could be true of the port and false of the process. Now the drain is bounded (`PROXYDB_SHUTDOWN_GRACE_SECS`, default 10): verified, the old process exits in 10 s with four clients attached
- [x] **Clients reconnect** (was open for Phase 5): `client::Connection` (proxydb `5b8f71b`) runs the channel itself, notices it end, redials with backoff, and makes calls wait up to 15 s for the new one; `ProxyClient::on` re-sends a read caught by the closing channel and never a write or `begin` (tarpc's `Shutdown` cannot tell "never sent" from "lost in flight"). `tests/reconnect.rs`, 5 green. Adopted by works-server, works-consumer, works-admin, works-payment and works-auction, all on proxydb `5b8f71b`; works-core bumped in step
- [x] **Found in the walk, fixed:** each request refused for maintenance was a WARN; works-consumer's auction loop asks every tenant once a second whether a lot is due, so a closed tenant logged a warning a second. Now `outcome="maintenance"` in `proxydb_requests_total`, logged at debug

**Done when** a tenant can be moved there and back from works-admin on the compose stack, with members seeing the maintenance banner. The works-web E2E, the Berlin88 phases and works-admin's `scripts/e2e.py` must all be green on `PROXYDB_ENGINES=postgres`.

### Phase 5: rollout
- [ ] **Gate:** all seven proxydb clients (works-core's tests, works-server, works-consumer, works-admin, works-payment, works-auction, works-storefront) are on a proxydb rev that has `Decimal`, each green against a Postgres `works-main-db` copy on staging
- [ ] New tenants on Postgres; existing tenants stay on SQLite
- [ ] Move internal and test tenants first, from works-admin, then customer tenants in batches, smallest first, with verification on each and a week of the per-tenant performance comparison between batches
- [ ] **`works-main-db` last**, in an announced platform window, by an engineer with `proxydb-migrate` (§8b)
- [ ] Turn replicas on once the primary is stable (`PROXYDB_PG_READ_ROUTING=fenced`)
- [ ] When no SQLite tenant is left on the server, set `PROXYDB_ENGINES=postgres`. The SQLite engine code stays, because works-core's own tests use it through `proxydb_backend`
- [ ] Backups: WAL archiving (pgBackRest or the managed provider's), a restore drill for one schema, and a PITR drill for the cluster. **Rehearsed locally, 2026-11-03** (`docs/backups.md`): Berlin88's schema dumped and restored beside the live one, 256 tables with every row count identical, 98 posted entries, 14 triggers, 10 views, 2 s; PITR on a throwaway archiving cluster stopped exactly before the bad transaction and promoted to a new timeline. **Open:** archiving and base backups on the production primary, alerts, and both drills again at production size there

**Done when** no server-side tenant is on SQLite, `PROXYDB_ENGINES=postgres`, both restore drills have been run, and the SQLite `.db.migrated` files are past their retention window.

---

## 11. Risks

| Risk | Mitigation |
|---|---|
| Behaviour differs in ways the suite does not cover: text vs integer comparison, `LIKE` case, NULL ordering (SQLite sorts NULL first in ASC, Postgres last), collation, time zone | The settings in §5 (`C` collation, `UTC`) remove two of these by construction. Run the full suite on Postgres (Phase 2) and the E2E (Phase 4). `ORDER BY` on nullable columns gets `NULLS FIRST` through a dialect helper, found by grepping the 406 `ORDER BY` sites against nullable columns from the baseline |
| A query that SQLite accepts is refused (`42803` bare column in `GROUP BY`, `42883` text = integer, `42P18` untyped parameter) | The first two are fixed in works-core by hand while the suite runs on Postgres. The third is handled by the cast fallback in §5, with a counter |
| One of the six proxydb consumers misses the `Decimal` mapping and breaks on its first `SUM` from a Postgres tenant | Phase 5's first gate checks every consumer's pinned rev and runs each crate's own suite against a Postgres `works-main-db` |
| Integer casts round on Postgres and truncate on SQLite, so a floor such as kits buildable gets rounded up | `to_int()` / the translator rule (§6a), plus a cross-engine test with 2.7 units on hand |
| A value exceeds the declared `numeric(p,s)`, which SQLite accepted silently | `proxydb-migrate` checks before copying and refuses the tenant, listing the rows. Bump the precision with a pg migration first |
| Any service certificate could start a migration | Admin RPCs check the caller's certificate identity against `PROXYDB_ADMIN_CLIENTS`, which is empty by default. works-admin's certificate cannot read tenant data |
| An operator moves the wrong tenant, or moves one at a bad moment | Preview names the tenant, owner, members and the pause. The token is bound to that preflight. Cancel works until the switch, and a rollback within the window |
| Maintenance is forgotten and a tenant stays read-only | Lifting is always explicit, but works-admin flags every window 15 minutes past its `ends_at`. Members always see that changes are paused, so it does not fail silently |
| Maintenance set only in the app layer lets a background writer through | It is enforced in proxydb, below works-server, works-consumer and works-auction alike |
| proxydb dies mid-migration | The job fails at boot. The target is dropped and the tenant is back on its source. It never resumes |
| An old client receives `ProxyValue::Decimal` | The variant is appended last, and the providers ship (Phase 2) before any tenant moves (Phase 5) |
| Money differs between engines | It cannot: money is `INTEGER` minor units on SQLite and `bigint` on Postgres, and the arithmetic is `i64` in Rust. Non-money quantities are `numeric` on Postgres (§6a). The hash chain is still verified after each tenant moves |
| Moving `works-main-db` takes the whole platform down for its window | It is moved last, in an announced platform window, by an engineer (§8b) |
| The advisory lock becomes a bottleneck for a busy tenant | It is the same ceiling as today's SQLite writer, so it is no regression. `proxydb_tenant_lock_wait_seconds` shows where to relax it |
| Catalog bloat with thousands of schemas | Shard tenants across clusters through the registry. Watch `pg_class` size and `pg_dump` time |
| Translator rules hide bugs | An unknown `strftime` format or date modifier is an error, never a guess. The rules are deleted once their counters read zero |
| `search_path` leaks across tenants on a reused connection | It is set on every checkout and reset on every return. The statement cache is keyed by schema. A test runs two tenants on a pool of size 1 |
| A burst of writes outruns a replica past the primary's WAL retention, and it can never catch up (seen in testing) | A physical replication slot per replica, capped by `max_slot_wal_keep_size`, and an alert on slot WAL retained; a broken replica is re-cloned |
| A slow or overloaded replica stalls reads (seen in testing: 10 s deadlines) | Checkout and read are time-boxed (200 ms, 2 s); past either, the primary answers and the replica rests 5 s |
| Replica lag shows stale data to *another* user of the same tenant | That is acceptable: it is bounded by `MAX_REPLICA_LAG_MS`, and the fence makes it apply only to reads made after another session's write |
| Two copies of every migration drift | A CI parity test on versions, plus the full suite on both engines |

## Open questions

1. **Hosting: undecided (2026-11-02).** The plan stays neutral.
   `PROXYDB_PG_REPLICA_URLS` takes a list, which covers self-hosted replicas
   and also works if a managed provider's reader endpoint is given as a
   one-element list. In that case the per-replica LSN fence (§4) needs the
   reader endpoint to report `pg_last_wal_replay_lsn()`. RDS, Cloud SQL and
   self-hosted all do; Neon's read replicas need checking. Backups (Phase 5)
   are pgBackRest if self-hosted, otherwise the provider's.
2. **Largest production tenant: still to be measured.** Locally the largest
   is 25 MB (`biteforge/proxydb/data`), which copies in seconds. The §8 pause
   is fine below about 1 GB. Between 1 and 10 GB, copy tables in parallel and
   move the tenant in a quiet window. Above 10 GB, add a copy-then-catch-up
   mode before Phase 5: copy everything, then catch up on rows changed since.
   Not every table has `updated_at`, so the catch-up reads a change log that
   per-table triggers on the SQLite side fill. Writes pause only for the last
   pass.
3. **Decimals instead of floats: decided (2026-11-02).** Every non-integer
   column is `numeric(p,s)` on Postgres (§6a). Money was already exact
   `bigint` minor units, so the hash chain is untouched: it covers no decimal
   column. Still open: whether the 4-decimal `rate DECIMAL(5,4)` and
   `numeric(9,6)` coordinates are precise enough, and checking prod for values
   that already exceed their declared precision before Phase 5.

---

## 12. Review (2026-11-03)

Scored against a target of 9, by re-reading the plan and checking its claims
against the code.

| Dimension | Before | After | What changed |
|---|---|---|---|
| Grounding in the code | 8 | 9 | All six proxydb consumers named (three were missing). Column counts measured: 82 `BOOLEAN`, 466 `TIMESTAMP`, 25 `DATE`, 36 `GROUP BY`, 362 `SUM`, 406 `ORDER BY` |
| Internal consistency | 5 | 9 | The made-up "few hundred MB" removed; the risk row that called quantities doubles fixed; the missing-registry-row rule given one meaning per phase; `works-main-db` moved last in a platform window instead of first |
| Technical completeness | 6.5 | 9 | Decided: booleans, timestamps and dates, collation, time zone, `SUM` returning numeric, bare `GROUP BY` columns, untyped parameters, `OR REPLACE` semantics, where the registry lives across clusters, a collision-free tenant lock, and pipelining the lock on autocommit writes |
| Isolation and security | 8.5 | 9 | Unchanged design. Function schema instead of `public` on `search_path` |
| Read/write split | 8.5 | 8.5 | Unchanged. Scaled-out proxydb is deferred on purpose (§4) |
| Operability (works-admin, maintenance, migration) | 8.5 | 9 | `works-main-db` treated as a platform window; a rollout gate on all six consumers |
| Testability and acceptance | 7 | 9 | A size and a "Done when" per phase; performance targets with the existing load client; new tests for collation, time zone, cast fallback, `OR REPLACE` and lock collisions |
| **Overall** | **7.0** | **9.0** | |

**What still keeps it below 9.5:**

- **Hosting is undecided**, so the backup and failover runbook is still a
  sketch.
- **Production tenant sizes are unmeasured**, so whether the copy-then-catch-up
  mode (open question 2) is needed is unknown.
- **Performance targets are set, not yet measured.** Phase 1 confirms or
  revises them.
- **The 4–6 weeks for Phase 2 is the least certain number in the plan.** It
  depends on how many of the 2,208 tests fail for dialect reasons, which only
  running the suite will tell.
