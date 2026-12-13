//! How much proxydb may use (docs/plan/lean-runtime.md D2, L1).
//!
//! `PROXYDB_PROFILE=small|standard` picks the defaults; every variable below
//! still overrides its profile's value. `standard` (the default) keeps
//! proxydb's behaviour from before the plan, except where a bound was
//! missing entirely.

use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Profile {
    Standard,
    Small,
}

impl Profile {
    pub fn parse(s: &str) -> Result<Self, String> {
        match s.trim() {
            "" | "standard" => Ok(Profile::Standard),
            "small" => Ok(Profile::Small),
            other => Err(format!("PROXYDB_PROFILE must be standard or small, not {other:?}")),
        }
    }
}

/// The SQLite engine's limits.
#[derive(Debug, Clone)]
pub struct SqliteOptions {
    /// Page cache per connection, KiB (`PROXYDB_SQLITE_CACHE_KB`).
    pub cache_kb: u64,
    /// Connections kept open at once; past it, the least recently used idle
    /// tenant is closed (`PROXYDB_SQLITE_MAX_OPEN`). 0 = no cap.
    pub max_open: usize,
    /// Sorts and temporary indexes spill to files rather than RAM.
    pub temp_store_file: bool,
    /// The largest result a statement may return, bytes
    /// (`PROXYDB_MAX_RESULT_MB`). 0 = no cap. Shared with the Postgres engine.
    pub max_result_bytes: usize,
    /// Prepared statements kept per connection (`PROXYDB_SQLITE_STMT_CACHE`).
    pub stmt_cache: usize,
    /// Read-only connections per tenant beside its writer
    /// (`PROXYDB_SQLITE_READERS`, lean-runtime L4). 0 = every read waits for
    /// the writer, as before.
    pub readers: usize,
    /// Page cache per reader, KiB (`PROXYDB_SQLITE_READER_CACHE_KB`).
    pub reader_cache_kb: u64,
    /// SQLite calls running at once (`PROXYDB_SQLITE_THREADS`); 0 = one per
    /// core the process may use. More than the CPU quota buys nothing but
    /// throttling, which every request then pays for.
    pub threads: usize,
}

impl Default for SqliteOptions {
    // The environment's settings (so a server built without `with_tuning`,
    // as tests build it, follows PROXYDB_* too), or `standard`'s if they
    // don't parse.
    fn default() -> Self {
        Tuning::from_env().map_or_else(|_| Tuning::for_profile(Profile::Standard).sqlite, |t| t.sqlite)
    }
}

#[derive(Debug, Clone)]
pub struct Tuning {
    pub profile: Profile,
    pub sqlite: SqliteOptions,
    /// A process-wide ceiling on SQLite's own memory, MiB
    /// (`PROXYDB_SQLITE_HEAP_MB`): page caches recycle pages instead of
    /// growing past it. 0 = off.
    pub sqlite_heap_mb: u64,
    /// Idle SQLite connections are closed after this long.
    pub idle_timeout: Duration,
    /// The largest inbound frame (one request), bytes (`PROXYDB_MAX_FRAME_MB`).
    pub max_frame_bytes: usize,
    /// Requests served at once that may wait on a tenant
    /// (`PROXYDB_MAX_INFLIGHT`). 0 = no cap.
    pub max_inflight: usize,
    pub max_handshakes: usize,
    pub pg_write_pool_max: usize,
    pub pg_read_pool_max: usize,
    /// Pooled Postgres connections idle longer than this are closed
    /// (`PROXYDB_PG_IDLE_SECS`).
    pub pg_idle: Duration,
    /// How often replica lag is polled (`PROXYDB_PG_REPLICA_POLL_MS`).
    pub pg_replica_poll: Duration,
    /// Tokio worker threads (`PROXYDB_WORKER_THREADS`); 0 = one per core the
    /// process may use.
    pub worker_threads: usize,
    /// How long commit keys are kept (`PROXYDB_COMMIT_KEY_TTL_HOURS`).
    pub commit_key_ttl: Duration,
}

const MIB: usize = 1 << 20;

impl Tuning {
    pub fn for_profile(profile: Profile) -> Self {
        match profile {
            Profile::Standard => Tuning {
                profile,
                sqlite: SqliteOptions {
                    cache_kb: 20_000,
                    max_open: 512,
                    temp_store_file: false,
                    // D12: set from the proxydb_result_bytes histogram once
                    // it has run on the stack; no cap until then.
                    max_result_bytes: 0,
                    stmt_cache: 64,
                    // D5: opt-in on standard until soaked on the stack.
                    readers: 0,
                    reader_cache_kb: 2_000,
                    threads: 0,
                },
                sqlite_heap_mb: 0,
                idle_timeout: Duration::from_secs(1800),
                max_frame_bytes: 64 * MIB,
                max_inflight: 1024,
                max_handshakes: 64,
                pg_write_pool_max: 32,
                pg_read_pool_max: 32,
                pg_idle: Duration::from_secs(300),
                pg_replica_poll: Duration::from_millis(25),
                worker_threads: 0,
                commit_key_ttl: Duration::from_secs(24 * 3600),
            },
            Profile::Small => Tuning {
                profile,
                sqlite: SqliteOptions {
                    cache_kb: 2_000,
                    max_open: 32,
                    temp_store_file: true,
                    max_result_bytes: 32 * MIB,
                    stmt_cache: 32,
                    readers: 2,
                    reader_cache_kb: 512,
                    threads: 0,
                },
                sqlite_heap_mb: 48,
                idle_timeout: Duration::from_secs(300),
                max_frame_bytes: 64 * MIB,
                max_inflight: 64,
                max_handshakes: 16,
                pg_write_pool_max: 8,
                pg_read_pool_max: 4,
                pg_idle: Duration::from_secs(60),
                pg_replica_poll: Duration::from_millis(200),
                worker_threads: 0,
                commit_key_ttl: Duration::from_secs(24 * 3600),
            },
        }
    }

    /// The profile named by `PROXYDB_PROFILE`, then each variable that is
    /// set. `get` reads a variable (the environment, or a map in tests).
    pub fn from_vars(get: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let profile = Profile::parse(&get("PROXYDB_PROFILE").unwrap_or_default())?;
        let mut t = Tuning::for_profile(profile);
        fn num<T: std::str::FromStr>(get: &impl Fn(&str) -> Option<String>, name: &str) -> Result<Option<T>, String> {
            match get(name).map(|v| v.trim().to_string()).filter(|v| !v.is_empty()) {
                None => Ok(None),
                Some(v) => v.parse().map(Some).map_err(|_| format!("{name} must be a number, not {v:?}")),
            }
        }
        if let Some(v) = num(&get, "PROXYDB_SQLITE_CACHE_KB")? {
            t.sqlite.cache_kb = v;
        }
        if let Some(v) = num(&get, "PROXYDB_SQLITE_MAX_OPEN")? {
            t.sqlite.max_open = v;
        }
        if let Some(v) = num::<usize>(&get, "PROXYDB_MAX_RESULT_MB")? {
            t.sqlite.max_result_bytes = v * MIB;
        }
        if let Some(v) = get("PROXYDB_SQLITE_TEMP_STORE") {
            t.sqlite.temp_store_file = match v.trim() {
                "file" => true,
                "memory" => false,
                other => return Err(format!("PROXYDB_SQLITE_TEMP_STORE must be file or memory, not {other:?}")),
            };
        }
        if let Some(v) = num(&get, "PROXYDB_SQLITE_READERS")? {
            t.sqlite.readers = v;
        }
        if let Some(v) = num(&get, "PROXYDB_SQLITE_READER_CACHE_KB")? {
            t.sqlite.reader_cache_kb = v;
        }
        if let Some(v) = num(&get, "PROXYDB_SQLITE_THREADS")? {
            t.sqlite.threads = v;
        }
        if let Some(v) = num(&get, "PROXYDB_SQLITE_STMT_CACHE")? {
            t.sqlite.stmt_cache = v;
        }
        if let Some(v) = num(&get, "PROXYDB_SQLITE_HEAP_MB")? {
            t.sqlite_heap_mb = v;
        }
        if let Some(v) = num(&get, "PROXYDB_IDLE_TIMEOUT_SECS")? {
            t.idle_timeout = Duration::from_secs(v);
        }
        if let Some(v) = num::<usize>(&get, "PROXYDB_MAX_FRAME_MB")? {
            t.max_frame_bytes = v.max(1) * MIB;
        }
        if let Some(v) = num(&get, "PROXYDB_MAX_INFLIGHT")? {
            t.max_inflight = v;
        }
        if let Some(v) = num(&get, "PROXYDB_MAX_HANDSHAKES")? {
            t.max_handshakes = v;
        }
        if let Some(v) = num(&get, "PROXYDB_PG_WRITE_POOL_MAX")? {
            t.pg_write_pool_max = v;
        }
        if let Some(v) = num(&get, "PROXYDB_PG_READ_POOL_MAX")? {
            t.pg_read_pool_max = v;
        }
        if let Some(v) = num(&get, "PROXYDB_PG_IDLE_SECS")? {
            t.pg_idle = Duration::from_secs(v);
        }
        if let Some(v) = num(&get, "PROXYDB_PG_REPLICA_POLL_MS")? {
            t.pg_replica_poll = Duration::from_millis(v);
        }
        if let Some(v) = num::<u64>(&get, "PROXYDB_COMMIT_KEY_TTL_HOURS")? {
            t.commit_key_ttl = Duration::from_secs(v * 3600);
        }
        if let Some(v) = num(&get, "PROXYDB_WORKER_THREADS")? {
            t.worker_threads = v;
        }
        Ok(t)
    }

    pub fn from_env() -> Result<Self, String> {
        Tuning::from_vars(|k| std::env::var(k).ok())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn vars(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let m: HashMap<String, String> = pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        move |k| m.get(k).cloned()
    }

    #[test]
    fn standard_is_the_default_and_keeps_todays_behaviour() {
        let t = Tuning::from_vars(vars(&[])).unwrap();
        assert_eq!(t.profile, Profile::Standard);
        assert_eq!(t.sqlite.cache_kb, 20_000);
        assert_eq!(t.idle_timeout, Duration::from_secs(1800));
        assert_eq!(t.sqlite.max_result_bytes, 0);
        assert!(!t.sqlite.temp_store_file);
        assert_eq!((t.pg_write_pool_max, t.pg_read_pool_max), (32, 32));
    }

    #[test]
    fn small_sets_the_small_defaults_and_each_variable_still_wins() {
        let t = Tuning::from_vars(vars(&[("PROXYDB_PROFILE", "small"), ("PROXYDB_SQLITE_MAX_OPEN", "8")])).unwrap();
        assert_eq!(t.sqlite.cache_kb, 2_000);
        assert_eq!(t.sqlite.max_open, 8);
        assert_eq!(t.sqlite.max_result_bytes, 32 * MIB);
        assert_eq!(t.sqlite_heap_mb, 48);
        assert_eq!(t.max_inflight, 64);
    }

    #[test]
    fn replica_poll_and_worker_threads_are_read() {
        let t = Tuning::from_vars(vars(&[])).unwrap();
        assert_eq!((t.pg_replica_poll, t.worker_threads), (Duration::from_millis(25), 0));
        let t = Tuning::from_vars(vars(&[("PROXYDB_PROFILE", "small")])).unwrap();
        assert_eq!(t.pg_replica_poll, Duration::from_millis(200));
        let t = Tuning::from_vars(vars(&[("PROXYDB_PG_REPLICA_POLL_MS", "50"), ("PROXYDB_WORKER_THREADS", "2")])).unwrap();
        assert_eq!((t.pg_replica_poll, t.worker_threads), (Duration::from_millis(50), 2));
        assert_eq!(Tuning::from_vars(vars(&[])).unwrap().sqlite.stmt_cache, 64);
        assert_eq!(Tuning::from_vars(vars(&[("PROXYDB_PROFILE", "small")])).unwrap().sqlite.stmt_cache, 32);
        assert_eq!(Tuning::from_vars(vars(&[("PROXYDB_SQLITE_STMT_CACHE", "8")])).unwrap().sqlite.stmt_cache, 8);
        assert_eq!(Tuning::from_vars(vars(&[("PROXYDB_SQLITE_THREADS", "3")])).unwrap().sqlite.threads, 3);
    }

    #[test]
    fn a_bad_value_is_refused_by_name() {
        let e = Tuning::from_vars(vars(&[("PROXYDB_MAX_INFLIGHT", "lots")])).unwrap_err();
        assert!(e.contains("PROXYDB_MAX_INFLIGHT"), "{e}");
        assert!(Tuning::from_vars(vars(&[("PROXYDB_PROFILE", "tiny")])).is_err());
    }
}
