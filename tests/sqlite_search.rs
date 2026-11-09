//! Search on the SQLite engine (works-core docs/plan/native-agents.md §8.1,
//! V8): FTS5 and libsql's vector type, vector functions and vector index
//! all work through proxydb, and vectors travel as plain `Blob`s, so no new
//! `ProxyValue` variant is needed. The last test pins the shadow-table names
//! both indexes create, which `migrate`'s skip list relies on (§8.3).

mod common;

use common::spawn_test_server;
use proxydb::{DatabaseProxyClient, ProxyValue, ResultSet};
use tarpc::context;

const T: &str = "tenant";

async fn q(client: &DatabaseProxyClient, sql: &str, params: Vec<ProxyValue>) -> ResultSet {
    client
        .execute_query(context::current(), T.to_string(), sql.to_string(), params)
        .await
        .expect("rpc call")
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn f32_blob(v: &[f32]) -> Vec<u8> {
    v.iter().flat_map(|x| x.to_le_bytes()).collect()
}

#[tokio::test]
async fn fts5_ranks_the_matching_note_first() {
    let (client, _dir) = spawn_test_server().await;
    q(&client, "CREATE VIRTUAL TABLE notes_fts USING fts5(title, body)", vec![]).await;
    q(&client, "INSERT INTO notes_fts (title, body) VALUES ('Collections policy', 'Remind a customer seven days after the due date.'), ('Opening hours', 'We open at seven in the morning.')", vec![]).await;
    let r = q(
        &client,
        "SELECT title FROM notes_fts WHERE notes_fts MATCH ? ORDER BY bm25(notes_fts)",
        vec![ProxyValue::Text("customer due".into())],
    )
    .await;
    assert_eq!(r.rows, vec![vec![ProxyValue::Text("Collections policy".into())]]);
}

#[tokio::test]
async fn an_f32_blob_column_takes_vector32() {
    let (client, _dir) = spawn_test_server().await;
    q(&client, "CREATE TABLE chunks (id INTEGER PRIMARY KEY, emb F32_BLOB(3))", vec![]).await;
    q(&client, "INSERT INTO chunks (emb) VALUES (vector32('[0.1, 0.2, 0.3]'))", vec![]).await;
    let r = q(&client, "SELECT emb FROM chunks", vec![]).await;
    assert_eq!(r.rows, vec![vec![ProxyValue::Blob(f32_blob(&[0.1, 0.2, 0.3]))]], "a vector comes back as its little-endian f32 bytes");
}

#[tokio::test]
async fn vector_distance_cos_reads_a_plain_blob_of_little_endian_f32() {
    let (client, _dir) = spawn_test_server().await;
    // The canonical store is a plain BLOB column (works-core knw_note_chunks);
    // the functions must read it without the F32_BLOB type.
    q(&client, "CREATE TABLE chunks (id INTEGER PRIMARY KEY, embedding BLOB)", vec![]).await;
    for (id, v) in [(1, [1.0f32, 0.0, 0.0]), (2, [0.0, 1.0, 0.0]), (3, [0.9, 0.1, 0.0])] {
        q(&client, "INSERT INTO chunks (id, embedding) VALUES (?, ?)", vec![ProxyValue::Integer(id), ProxyValue::Blob(f32_blob(&v))]).await;
    }
    let r = q(
        &client,
        "SELECT id FROM chunks ORDER BY vector_distance_cos(embedding, ?) LIMIT 2",
        vec![ProxyValue::Blob(f32_blob(&[1.0, 0.0, 0.0]))],
    )
    .await;
    assert_eq!(r.rows, vec![vec![ProxyValue::Integer(1)], vec![ProxyValue::Integer(3)]]);
}

#[tokio::test]
async fn a_libsql_vector_index_answers_vector_top_k() {
    let (client, _dir) = spawn_test_server().await;
    q(&client, "CREATE TABLE dx_chunk_vec (id INTEGER PRIMARY KEY, emb F32_BLOB(3))", vec![]).await;
    q(&client, "CREATE INDEX dx_chunk_vec_idx ON dx_chunk_vec (libsql_vector_idx(emb, 'metric=cosine'))", vec![]).await;
    for (id, v) in [(1, "[1,0,0]"), (2, "[0,1,0]"), (3, "[0.9,0.1,0]")] {
        q(&client, "INSERT INTO dx_chunk_vec (id, emb) VALUES (?, vector32(?))", vec![ProxyValue::Integer(id), ProxyValue::Text(v.into())]).await;
    }
    let r = q(
        &client,
        "SELECT t.id FROM vector_top_k('dx_chunk_vec_idx', vector32('[1,0,0]'), 2) AS v JOIN dx_chunk_vec t ON t.rowid = v.id",
        vec![],
    )
    .await;
    let mut ids: Vec<ProxyValue> = r.rows.into_iter().map(|mut r| r.remove(0)).collect();
    ids.sort_by_key(|v| match v { ProxyValue::Integer(i) => *i, _ => 0 });
    assert_eq!(ids, vec![ProxyValue::Integer(1), ProxyValue::Integer(3)]);
}

#[tokio::test]
async fn the_shadow_tables_are_the_ones_the_migrate_skip_list_names() {
    let (client, _dir) = spawn_test_server().await;
    q(&client, "CREATE VIRTUAL TABLE dx_note_fts USING fts5(title, body)", vec![]).await;
    q(&client, "CREATE TABLE dx_chunk_vec (id INTEGER PRIMARY KEY, emb F32_BLOB(3))", vec![]).await;
    q(&client, "CREATE INDEX dx_chunk_vec_idx ON dx_chunk_vec (libsql_vector_idx(emb, 'metric=cosine'))", vec![]).await;
    let r = q(&client, "SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name", vec![]).await;
    let names: Vec<String> = r.rows.into_iter().map(|row| if let ProxyValue::Text(s) = &row[0] { s.clone() } else { panic!() }).collect();
    for expected in [
        "dx_chunk_vec",
        "dx_chunk_vec_idx_shadow",
        "dx_note_fts",
        "dx_note_fts_config",
        "dx_note_fts_content",
        "dx_note_fts_data",
        "dx_note_fts_docsize",
        "dx_note_fts_idx",
        "libsql_vector_meta_shadow",
    ] {
        assert!(names.iter().any(|n| n == expected), "{expected} missing from {names:?}");
    }
    let meta = q(&client, "SELECT name FROM libsql_vector_meta_shadow", vec![]).await;
    assert_eq!(meta.rows, vec![vec![ProxyValue::Text("dx_chunk_vec_idx".into())]]);
}
