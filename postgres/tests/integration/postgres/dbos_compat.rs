//! DBOS-on-tursopg compatibility probes (issues #134–#136).

use crate::common::TempDatabase;
use turso_core::Value;
use turso_pg::Connection;

fn rows(conn: &Connection, sql: &str) -> Vec<Vec<Value>> {
    conn.prepare(sql).unwrap().run_collect_rows().unwrap()
}

/// Issue #134: autocommit simple-query writes must survive reconnect.
#[turso_macros::test]
fn autocommit_writes_persist_after_reconnect(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE ac_probe (id int PRIMARY KEY, v int)")
        .unwrap();
    conn.execute("INSERT INTO ac_probe VALUES (1, 42)")
        .unwrap();
    drop(conn);

    let conn = db.connect_postgres();
    assert_eq!(
        rows(&conn, "SELECT v FROM ac_probe WHERE id = 1"),
        [[Value::from_i64(42)]]
    );
}

/// Issue #135 (PostgreSQL: two SKIP LOCKED workers get different rows).
#[turso_macros::test]
fn gap_row_lock_skip_locked_tursopg_returns_duplicate_claims(db: TempDatabase) {
    let writer = db.connect_postgres();
    writer
        .execute("CREATE TABLE queue (id int PRIMARY KEY, payload text)")
        .unwrap();
    for id in 1..=5 {
        writer
            .execute(format!(
                "INSERT INTO queue VALUES ({id}, 'job-{id}')"
            ))
            .unwrap();
    }
    let a = db.connect_postgres();
    let b = db.connect_postgres();
    a.execute("BEGIN").unwrap();
    b.execute("BEGIN").unwrap();
    let claim = "SELECT id FROM queue ORDER BY id FOR UPDATE SKIP LOCKED LIMIT 1";
    let id_a = rows(&a, claim)[0][0].to_string();
    let id_b = rows(&b, claim)[0][0].to_string();
    assert_eq!(
        id_a, id_b,
        "tursopg currently drops FOR UPDATE SKIP LOCKED; PostgreSQL returns different rows"
    );
}