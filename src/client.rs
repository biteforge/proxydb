// ---------------------------------------------------------
// sqlx-flavored ergonomic client
// ---------------------------------------------------------
// Wraps the raw tarpc-generated `DatabaseProxyClient` with query/get/select/
// execute plus begin/commit/rollback, mirroring sqlx's Pool/Transaction
// split. This only wraps the existing stringly-typed ResultSet/ExecuteResult
// wire types — there's no generic FromRow/typed deserialization here (that's
// sqlx's derive-macro territory, intentionally out of scope).

use crate::{DatabaseProxyClient, ExecuteResult, ResultSet};
use std::sync::Arc;
use tarpc::context;

/// A single row from a `query`/`select`/`get` result. Column names are
/// shared (via `Arc`) across every row from the same call rather than
/// duplicated per row.
#[derive(Debug, Clone)]
pub struct Row {
    columns: Arc<[String]>,
    values: Vec<String>,
}

impl Row {
    pub fn get(&self, column: &str) -> Option<&str> {
        self.columns
            .iter()
            .position(|c| c == column)
            .and_then(|i| self.values.get(i))
            .map(String::as_str)
    }

    pub fn column(&self, index: usize) -> Option<&str> {
        self.values.get(index).map(String::as_str)
    }

    pub fn columns(&self) -> &[String] {
        &self.columns
    }
}

// Shared by ProxyClient and Transaction so the ResultSet -> Vec<Row>
// conversion isn't duplicated between them.
fn rows_from_result_set(result: ResultSet) -> Vec<Row> {
    let columns: Arc<[String]> = result.columns.into();
    result
        .rows
        .into_iter()
        .map(|values| Row {
            columns: columns.clone(),
            values,
        })
        .collect()
}

/// Ergonomic wrapper around a raw `DatabaseProxyClient` bound to one tenant.
/// Autocommit only — for a multi-statement interactive transaction, use
/// `begin()`.
#[derive(Clone)]
pub struct ProxyClient {
    inner: DatabaseProxyClient,
    tenant_id: String,
}

impl ProxyClient {
    pub fn new(inner: DatabaseProxyClient, tenant_id: impl Into<String>) -> Self {
        ProxyClient {
            inner,
            tenant_id: tenant_id.into(),
        }
    }

    /// Raw query, returning every column and row as-is.
    pub async fn query(&self, sql: &str) -> anyhow::Result<ResultSet> {
        self.inner
            .execute_query(context::current(), self.tenant_id.clone(), sql.to_string())
            .await?
            .map_err(anyhow::Error::msg)
    }

    /// All rows, wrapped for column-name access.
    pub async fn select(&self, sql: &str) -> anyhow::Result<Vec<Row>> {
        Ok(rows_from_result_set(self.query(sql).await?))
    }

    /// The first row, or `None` if the query returned no rows.
    pub async fn get(&self, sql: &str) -> anyhow::Result<Option<Row>> {
        Ok(self.select(sql).await?.into_iter().next())
    }

    /// A mutating statement (INSERT/UPDATE/DELETE), autocommit. Returns
    /// affected-row metadata instead of rows.
    pub async fn execute(&self, sql: &str) -> anyhow::Result<ExecuteResult> {
        self.inner
            .execute(context::current(), self.tenant_id.clone(), sql.to_string())
            .await?
            .map_err(anyhow::Error::msg)
    }

    /// Opens an interactive transaction on this tenant. See `Transaction`'s
    /// docs for the locking tradeoff this implies.
    pub async fn begin(&self) -> anyhow::Result<Transaction> {
        let tx_id = self
            .inner
            .begin_transaction(context::current(), self.tenant_id.clone())
            .await?
            .map_err(anyhow::Error::msg)?;
        Ok(Transaction {
            inner: self.inner.clone(),
            tx_id,
            finished: false,
        })
    }
}

/// An open interactive transaction. Holds the tenant's connection lock
/// server-side for its entire lifetime, so every other request for this
/// tenant — including other `begin()` calls — queues behind it until
/// `commit()`/`rollback()` runs (or the server's idle-transaction timeout,
/// `PROXYDB_TX_TIMEOUT_SECS`, force-rolls it back). Keep transactions short.
///
/// `commit`/`rollback` consume `self` by value, matching sqlx: once a
/// transaction ends there's no lingering handle left to misuse.
pub struct Transaction {
    inner: DatabaseProxyClient,
    tx_id: String,
    finished: bool,
}

impl Transaction {
    pub async fn query(&self, sql: &str) -> anyhow::Result<ResultSet> {
        self.inner
            .tx_query(context::current(), self.tx_id.clone(), sql.to_string())
            .await?
            .map_err(anyhow::Error::msg)
    }

    pub async fn select(&self, sql: &str) -> anyhow::Result<Vec<Row>> {
        Ok(rows_from_result_set(self.query(sql).await?))
    }

    pub async fn get(&self, sql: &str) -> anyhow::Result<Option<Row>> {
        Ok(self.select(sql).await?.into_iter().next())
    }

    pub async fn execute(&self, sql: &str) -> anyhow::Result<ExecuteResult> {
        self.inner
            .tx_execute(context::current(), self.tx_id.clone(), sql.to_string())
            .await?
            .map_err(anyhow::Error::msg)
    }

    pub async fn commit(mut self) -> anyhow::Result<()> {
        self.finished = true;
        self.inner
            .commit_transaction(context::current(), self.tx_id.clone())
            .await?
            .map_err(anyhow::Error::msg)
    }

    pub async fn rollback(mut self) -> anyhow::Result<()> {
        self.finished = true;
        self.inner
            .rollback_transaction(context::current(), self.tx_id.clone())
            .await?
            .map_err(anyhow::Error::msg)
    }
}

impl Drop for Transaction {
    fn drop(&mut self) {
        // Best-effort only: Drop can't do async work, so this can't actually
        // commit/rollback over the network. It just warns for the "forgot to
        // call commit/rollback but the process kept running" case. The real
        // safety net against a dropped connection or a crashed client is the
        // server's idle-transaction timeout sweep (PROXYDB_TX_TIMEOUT_SECS),
        // since Drop never runs at all if the process just dies.
        if !self.finished {
            tracing::warn!(
                tx_id = %self.tx_id,
                "Transaction dropped without commit()/rollback() — the tenant's \
                 connection stays locked server-side until PROXYDB_TX_TIMEOUT_SECS \
                 expires and force-rolls it back"
            );
        }
    }
}

// RPC-driven paths (query/get/select/execute/begin/commit/rollback) need a
// real server and are covered as integration tests in
// tests/transactions.rs. What's unit-testable here without one is the pure
// ResultSet -> Row conversion.
#[cfg(test)]
mod tests {
    use super::*;

    fn sample_result_set() -> ResultSet {
        ResultSet {
            columns: vec!["id".to_string(), "name".to_string()],
            rows: vec![
                vec!["1".to_string(), "alice".to_string()],
                vec!["2".to_string(), "bob".to_string()],
            ],
        }
    }

    #[test]
    fn rows_from_result_set_maps_columns_and_values() {
        let rows = rows_from_result_set(sample_result_set());
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].get("id"), Some("1"));
        assert_eq!(rows[0].get("name"), Some("alice"));
        assert_eq!(rows[1].get("id"), Some("2"));
        assert_eq!(rows[1].get("name"), Some("bob"));
    }

    #[test]
    fn rows_from_empty_result_set_is_empty() {
        let empty = ResultSet {
            columns: vec!["id".to_string()],
            rows: vec![],
        };
        assert!(rows_from_result_set(empty).is_empty());
    }

    #[test]
    fn row_get_returns_none_for_unknown_column() {
        let rows = rows_from_result_set(sample_result_set());
        assert_eq!(rows[0].get("does_not_exist"), None);
    }

    #[test]
    fn row_column_returns_value_by_index_and_none_out_of_range() {
        let rows = rows_from_result_set(sample_result_set());
        assert_eq!(rows[0].column(0), Some("1"));
        assert_eq!(rows[0].column(1), Some("alice"));
        assert_eq!(rows[0].column(2), None);
    }

    #[test]
    fn row_columns_returns_column_names() {
        let rows = rows_from_result_set(sample_result_set());
        assert_eq!(
            rows[0].columns().to_vec(),
            vec!["id".to_string(), "name".to_string()]
        );
    }

    #[test]
    fn rows_share_the_same_columns_allocation() {
        // Every row from the same call should point at the same underlying
        // Arc<[String]> rather than each carrying its own copy of the
        // column names.
        let rows = rows_from_result_set(sample_result_set());
        assert!(Arc::ptr_eq(&rows[0].columns, &rows[1].columns));
    }
}
