# CLAUDE.md

Guidance for Claude Code (claude.ai/code) working in this repository.

## What this is

proxydb is the multi-tenant database proxy behind Worksh.io's server side.
works-server, works-consumer, works-auction, works-payment and works-admin
send SQL to it over **tarpc + bincode on mutual TLS** (port **8443**), naming a
tenant on every call; proxydb runs it against that tenant's database and
returns typed rows (`ProxyValue`).

The SQLite engine keeps **one libsql file per tenant** at
`./data/<tenant_id>.db`, opened on first use. A PostgreSQL engine with
schema-per-tenant and a read/write split is being built —
**read [`docs/plan/postgres.md`](docs/plan/postgres.md) before changing the
engine, the registry, or the RPC contract.** Its phase checklists are the
progress tracker.

## Layout

| Path | What |
|---|---|
| `src/lib.rs` | The contract: `ProxyValue`, `ResultSet`/`ExecuteResult`/`BatchResult`, the `DatabaseProxy` tarpc trait, the `ERR_*` prefixes, `validate_tenant_id` |
| `src/client.rs` | `proxydb::client`: an sqlx-flavoured client bound to one tenant, plus `connect_mtls` |
| `src/server/mod.rs` | `ProxyServer`: validation, routing to an engine, interactive transaction sessions and their idle sweep, metrics, `serve_connection` |
| `src/engine/` | `Engine`/`EngineTx` traits; `sqlite.rs` (libsql-rusqlite on blocking threads), `postgres.rs` (schema + role per tenant, advisory lock per write), `translate.rs` (`?`→`$n` and the SQLite bridge rules) |
| `src/registry.rs` | Which engine holds a tenant; the `proxydb.tenants` table on Postgres, and provisioning |
| `src/server/listen.rs` | The mTLS listener (`serve_tls`, `tls_acceptor`): concurrent, time-limited handshakes |
| `src/main.rs` | The `proxydb-server` binary: env, sweeps, `/metrics` and health on 9090, graceful shutdown |
| `sample/client/` | `proxydb-client` (a load client) and `proxydb-client-transaction-example` |
| `tests/` | Integration tests over an in-process channel (`tests/common`) |

Everything server-side is behind the `server` feature (default on).
Consumers depend with `default-features = false` and get only the contract
and the client.

## Commands

```bash
cargo test                                  # ~93 tests, no network
cargo check --lib --no-default-features    # the client-only build every worksh-io consumer uses;
                                            # `cargo test` builds `server` and never sees a missing cfg gate
cargo test --no-default-features --features server   # the lite build (no Postgres engine); keeps the
                                            # `postgres` cfg gates honest. Image: --build-arg
                                            # CARGO_FEATURES="--no-default-features --features server"

# The Postgres engine, against a real Postgres (OrbStack, port 5433):
docker run -d --name proxydb-pg-primary -p 5433:5432 \
  -e POSTGRES_USER=proxydb -e POSTGRES_PASSWORD=proxydb-dev -e POSTGRES_DB=proxydb \
  -e POSTGRES_INITDB_ARGS="--locale=C --encoding=UTF8" postgres:17-alpine
PROXYDB_TEST_PG_URL=postgres://proxydb:proxydb-dev@localhost:5433/proxydb \
  cargo test --features pg-tests --no-fail-fast   # --no-fail-fast: cargo stops at the first failing binary
# The read/write split against a real streaming replica on :5434:
docker network create proxydb-pg; docker network connect proxydb-pg proxydb-pg-primary
docker exec proxydb-pg-primary psql -U proxydb -d proxydb -c \
  "CREATE ROLE replicator WITH REPLICATION LOGIN PASSWORD 'replicator-dev'"
docker exec proxydb-pg-primary sh -c "echo 'host replication replicator all scram-sha-256' >> \$PGDATA/pg_hba.conf"
docker exec proxydb-pg-primary psql -U proxydb -d proxydb -c "SELECT pg_reload_conf()"
docker run -d --name proxydb-pg-replica --network proxydb-pg -p 5434:5432 -e PGPASSWORD=replicator-dev \
  --user postgres --entrypoint sh postgres:17-alpine -c 'rm -rf /var/lib/postgresql/data/* &&
  pg_basebackup -h proxydb-pg-primary -U replicator -D /var/lib/postgresql/data -R -X stream -c fast &&
  chmod 0700 /var/lib/postgresql/data && exec postgres -D /var/lib/postgresql/data -c max_connections=500'
PROXYDB_TEST_PG_URL=... PROXYDB_TEST_PG_REPLICA_URL=postgres://proxydb:proxydb-dev@localhost:5434/proxydb \
  cargo test --features pg-tests --test replica
# (start the primary with -c wal_level=replica -c max_wal_senders=5 -c max_connections=500)
# Its benchmark (Phase 1's performance gate), release build:
PROXYDB_TEST_PG_URL=... cargo test --release --features pg-tests --test postgres bench -- --ignored --nocapture
cargo build --no-default-features --lib     # what the six consumers compile
cargo build --release --bin proxydb-server

# pgvector (works-core native-agents.md §8.2): the hand-made :5433 is stock
# postgres:17-alpine and also holds the native stack's b88stack database, so
# the vector test uses a throwaway pgvector one rather than a recreated :5433:
docker run -d --name pxv-pgvector -e POSTGRES_USER=proxydb -e POSTGRES_PASSWORD=proxydb-dev \
  -e POSTGRES_DB=proxydb -p 5499:5432 pgvector/pgvector:pg17
PROXYDB_TEST_PG_URL=... PROXYDB_TEST_PGVECTOR_URL=postgres://proxydb:proxydb-dev@localhost:5499/proxydb \
  cargo test --features pg-tests --test pgvector
# A vector parameter is text cast through text: `$1::text::vector`. Bound
# straight to `$1::vector` the driver sends text bytes as binary.

# External databases (lean-runtime L7): a TLS Postgres on :5437 with a
# locally made CA (certs/pg-tls/, gitignored; other-ca.crt is a second CA
# for the "wrong CA" test). Make the certs once:
#   cd certs/pg-tls && openssl req -x509 -newkey rsa:2048 -nodes -days 3650 -subj "/CN=proxydb pg-tls test CA" -keyout ca.key -out ca.crt
#   openssl req -newkey rsa:2048 -nodes -subj "/CN=localhost" -keyout server.key -out server.csr
#   printf "subjectAltName=DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth\n" > ext.cnf
#   openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 3650 -extfile ext.cnf -out server.crt
#   openssl req -x509 -newkey rsa:2048 -nodes -days 3650 -subj "/CN=some other CA" -keyout other-ca.key -out other-ca.crt
docker run -d --name proxydb-pg-tls -p 5437:5432 -e POSTGRES_USER=proxydb -e POSTGRES_PASSWORD=proxydb-dev \
  -e POSTGRES_DB=proxydb -e POSTGRES_INITDB_ARGS="--locale=C --encoding=UTF8" -v "$PWD/certs/pg-tls":/tls:ro \
  postgres:17-alpine sh -c 'cp /tls/server.crt /tls/server.key /var/lib/postgresql/ && chown postgres /var/lib/postgresql/server.* &&
  chmod 600 /var/lib/postgresql/server.key && exec docker-entrypoint.sh postgres -c ssl=on
  -c ssl_cert_file=/var/lib/postgresql/server.crt -c ssl_key_file=/var/lib/postgresql/server.key'
PROXYDB_TEST_PG_URL=... PROXYDB_TEST_PG_TLS_URL=postgres://proxydb:proxydb-dev@localhost:5437/proxydb \
  cargo test --features pg-tests --test external   # without the TLS URL these tests print a skip line and pass

# The works-core integration test against a local checkout, without editing
# works-core's Cargo.toml:
cd ../../worksh-io/works-core && cargo test --features test-support --test proxydb_backend \
  --config 'patch."https://github.com/biteforge/proxydb".proxydb.path="../../biteforge/proxydb"'
```

## Runtime configuration

| Var | Default | |
|---|---|---|
| `PROXYDB_TLS_CERT`, `PROXYDB_TLS_KEY`, `PROXYDB_TLS_CLIENT_CA` | — (required) | mTLS; `docs/cert.md` generates a local set |
| `PROXYDB_IDLE_TIMEOUT_SECS` | 1800 (`small` 300) | idle SQLite connections are evicted |
| `PROXYDB_TX_TIMEOUT_SECS` | 30 | an interactive transaction idle this long is rolled back |
| `PROXYDB_METRICS_ADDR` | `0.0.0.0:9090` | Prometheus `/metrics` and health |
| `PROXYDB_ENGINES` | `sqlite` | `sqlite`, `postgres`, or both; the Postgres variables are in `docs/plan/postgres.md` §3 |
| `PROXYDB_TLS_HANDSHAKE_TIMEOUT_SECS` | 10 | a connection that hasn't finished its TLS handshake by then is closed |
| `PROXYDB_MAX_HANDSHAKES` | 64 | TLS handshakes in progress at once |
| `PROXYDB_PROFILE` | `standard` | `small` sets the lean defaults below (docs/plan/lean-runtime.md §8); each variable still overrides it |
| `PROXYDB_SQLITE_CACHE_KB` | 20000 (`small` 2000) | page cache per tenant connection |
| `PROXYDB_SQLITE_MAX_OPEN` | 512 (`small` 32) | tenants kept open; past it the least recently used idle one is closed |
| `PROXYDB_SQLITE_READERS` | 0 (`small` 2) | read-only connections per tenant beside the writer: `execute_query` reads don't wait for writes or open transactions |
| `PROXYDB_SQLITE_READER_CACHE_KB` | 2000 (`small` 512) | page cache per reader |
| `PROXYDB_SQLITE_THREADS` | usable cores | SQLite calls running at once; more than the CPU quota only adds throttling |
| `PROXYDB_SQLITE_STMT_CACHE` | 64 (`small` 32) | prepared statements kept per tenant connection |
| `PROXYDB_SQLITE_HEAP_MB` | 0 (`small` 48) | process-wide soft ceiling on SQLite's memory |
| `PROXYDB_SQLITE_TEMP_STORE` | `memory` (`small` `file`) | where sorts and temporary indexes go |
| `PROXYDB_MAX_RESULT_MB` | 0 = none (`small` 32) | a bigger result is refused with `ERR_SQL`; counts a batch's results together. Also sets the frame limit |
| `PROXYDB_MAX_FRAME_MB` | 64 | the largest request, when a result cap is set (one limit covers both directions, so it is at least 2 × the result cap + 1 MiB) |
| `PROXYDB_MAX_INFLIGHT` | 1024 (`small` 64) | requests that may wait on a tenant at once; tx_query/tx_execute/commit/rollback never wait for a slot |
| `PROXYDB_COMMIT_KEY_TTL_HOURS` | 24 | how long a keyed batch's key answers `commit_status` |
| `PROXYDB_PG_REPLICA_POLL_MS` | 25 (`small` 200) | how often replica lag is polled; slower means more fenced reads go to the primary, never a stale one |
| `PROXYDB_WORKER_THREADS` | one per usable core | tokio worker threads |
| `PROXYDB_PG_CLUSTERS` | none | more Postgres clusters beside the registry's (`default`): `name=postgres://…\|replicas=postgres://…,…;name2=…` |
| `PROXYDB_PG_PLACE` | `fewest` | where new Postgres tenants go: the cluster with the fewest, or a cluster's name |
| `PROXYDB_SECRET_KEY` | none | 64 hex characters (`openssl rand -hex 32`); seals external databases' URLs in the registry. Without it nothing can be registered, and a registered tenant's requests fail with `ERR_DB_CONNECT` |
| `PROXYDB_PG_EXTERNAL_POOL_MAX` | 3 | connections per external database |
| `PROXYDB_PG_EXTERNAL_BACKOFF_SECS` | 30 | after 3 failed connects in a row, an external tenant's requests fail at once for this long |
| `PROXYDB_PG_IDLE_SECS` | 300 (`small` 60) | pooled Postgres connections idle longer are closed |
| `PROXYDB_PG_CHECKOUT_TIMEOUT_MS` | 5000 | how long a Postgres request waits for its tenant permit and a pooled connection, then fails with `ERR_DB_CONNECT` |
| `PROXYDB_SHUTDOWN_GRACE_SECS` | 10 | after SIGTERM, how long connected clients may keep using their channels before they are closed |
| `PROXYDB_REQUIRE_PGVECTOR` | off | `1`: the Postgres engine refuses to boot without pgvector. Boot always creates it in `proxydb_fn` when the image carries it (`pgvector/pgvector:pg17`). Switch on in every environment before works-core's migration 0161 ships (works-core `docs/plan/native-agents.md` §8.2) |

The listen port is hardcoded to **8443**.

## Rules that are easy to break

- **The tarpc trait is position-sensitive.** Each method's wire discriminant
  comes from its position, so new methods are **appended**, never inserted,
  and `sample/client/client.rs` — which keeps its own copy of the trait — is
  updated in the same commit. The same holds for `ProxyValue` variants.
- **`ERR_*` prefixes are an API.** works-core classifies errors by them.
  Change the text and callers misclassify silently.
- **Consumers pin a rev**, and works-server and works-consumer must pin the
  same one. A change here reaches nobody until each bumps its `rev`.
- **SQLite runs on blocking threads, never on the async workers**
  (lean-runtime L3). The engine is `libsql-rusqlite` (imported as
  `rusqlite`), the synchronous API over the same libsql C core, so FTS5,
  the vector type and vector indexes are unchanged. Every call goes
  through `SqliteEngine::run` (or `SqliteTx::call`): a `rusqlite` call on
  an async task stalls every tenant behind it.
- **Transactions are plain BEGIN IMMEDIATE / COMMIT / ROLLBACK, ended
  with `end_tx`.** There is no transaction object, so nothing can panic
  on Drop. `run` rolls back anything a call leaves open, and a connection
  that can't be rolled back is closed (`wedged`), never reused. A
  `SqliteTx` dropped without commit or rollback is rolled back before its
  tenant lock goes.
- **An external cluster (`ext:<tenant>`, L7) has no tenant role**: the
  customer's login owns the schema, so every prelude and move goes through
  `engine::postgres::set_role`, which leaves `SET LOCAL ROLE` out there.
  Don't write `SET LOCAL ROLE` by hand. Its engine is built on first use
  (`ProxyServer::cluster_engine`), so `all_pg()` lists only those built so far.
- **Readers (L4) answer what `reads_only` says reads**, and anything a
  reader can't answer runs on the writer: a `query_only` refusal, a "no
  such table" (the writer's TEMP tables), and connection-scoped functions
  (`last_insert_rowid()`, `changes()`). A test that needs a read to *wait*
  for a transaction must set `readers = 0` (`common::spawn_test_server_with`).
- **Keep SQLite's error wording**: ``SQL Error: SQLite failure: `<msg>` ``
  and "Execute returned rows", as the async libsql crate printed them
  (`sql_text`). works-core matches inside these.
- **Keyed batches answer "did it commit?"** (`execute_batch_keyed`,
  `commit_status`, `ProxyClient::batch_keyed`; lean-runtime C). The key is
  written to `_proxydb_commits` inside the batch's own transaction.
  Engine moves skip that table; keep it out of anything that lists a
  tenant's tables.
- **A failed commit may have landed.** When `commit_transaction` or a
  batch fails with `ERR_TX_COMMIT` or a transport error, the commit may
  still have been applied (the connection died after the server committed).
  Never resend it: read something back to find out. The client never
  resends a commit.
- **A request runs in its own task** (`serve_connection`): a panic fails
  that request and counts `proxydb_request_panics_total`; it no longer ends
  the process. Dropping the connection future still aborts its requests.
- **Never write a tenant's `.db` file while the server is running** — a
  concurrent writer outside proxydb corrupts it. Stop the server first.
- **"Stopped" means the process has exited, not that 8443 is closed.** On
  SIGTERM the listener closes at once, but channels clients already hold are
  served for up to `PROXYDB_SHUTDOWN_GRACE_SECS`. Before that bound existed
  they were served for as long as the client lived, so a "stopped" proxydb
  kept writing. Wait for the pid (`proxydb-migrate --proxydb-is-stopped`
  depends on it).
- **A long-running client uses `client::Connection`, not `connect_mtls`.** A
  tarpc client is bound to one channel, and a restart closes every channel:
  a service holding a `connect_mtls` client fails every call ("the connection
  to the server was already shutdown") until it is restarted itself.
  `Connection` runs the channel, notices it end, redials with backoff, and
  makes calls wait up to 15 s for the new one. `ProxyClient::on(&conn, t)`
  sends a read caught by the closing channel once more; it never re-sends
  `execute`, `execute_script` or `begin`, because tarpc reports a request
  lost in flight as the same `Shutdown` as one never sent, and the server may
  have run it. Raw RPCs: `conn.client().await?.tenant_info(...)`.
  `tests/reconnect.rs`.
- Container builds use `--locked`: keep `Cargo.lock` in step with `Cargo.toml`.
