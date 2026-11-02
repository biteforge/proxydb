// ---------------------------------------------------------
// Tenant registry (docs/plan/postgres.md §2)
// ---------------------------------------------------------
// Which engine holds a tenant. Phase 0 has only the SQLite engine, so every
// valid tenant resolves to it; the Postgres registry table replaces this
// lookup in Phase 1.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Backend {
    Sqlite,
    Postgres,
}

impl Backend {
    pub fn as_str(self) -> &'static str {
        match self {
            Backend::Sqlite => "sqlite",
            Backend::Postgres => "postgres",
        }
    }
}

#[derive(Default)]
pub(crate) struct Registry;

impl Registry {
    pub(crate) async fn resolve(&self, _tenant_id: &str) -> Result<Backend, String> {
        Ok(Backend::Sqlite)
    }
}
