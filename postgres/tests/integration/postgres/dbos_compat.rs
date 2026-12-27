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
fn row_lock_skip_locked_workers_claim_distinct_rows(db: TempDatabase) {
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
    assert_ne!(
        id_a, id_b,
        "FOR UPDATE SKIP LOCKED should give each transaction a different row"
    );
}

/// DBOS listen-notify migrations install AFTER INSERT triggers that call `pg_notify`.
#[turso_macros::test]
fn after_insert_row_trigger_runs_plpgsql(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("CREATE TABLE dbos_notify_t (destination_uuid text, topic text)")
        .unwrap();
    conn.execute(
        "CREATE FUNCTION dbos_notify_t_function() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('dbos_notifications_channel', NEW.destination_uuid || '::' || NEW.topic);
    RETURN NEW;
END;
$$",
    )
    .unwrap();
    conn.execute(
        "CREATE TRIGGER dbos_notify_t_trigger AFTER INSERT ON dbos_notify_t \
         FOR EACH ROW EXECUTE FUNCTION dbos_notify_t_function()",
    )
    .unwrap();
    conn.execute("INSERT INTO dbos_notify_t VALUES ('dest', 'topic')")
        .unwrap();
}

/// DBOS migrations fire `pg_notify` from triggers; the function and statement must run.
#[turso_macros::test]
fn notify_and_pg_notify_execute_without_error(db: TempDatabase) {
    let conn = db.connect_postgres();
    conn.execute("NOTIFY dbos_notifications_channel, 'probe'")
        .unwrap();
    conn.execute("SELECT pg_notify('dbos_workflow_events_channel', 'id::key')")
        .unwrap();
}