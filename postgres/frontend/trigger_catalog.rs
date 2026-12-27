//! Row triggers created with `CREATE TRIGGER`, stored like user functions.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use turso_core::namespace::NamespaceId;
use turso_core::schema::Schema;
use turso_core::security::roles::RoleId;
use turso_core::{
    CatalogApply, CmdContext, Insn, LimboError, Numeric, ProgramBuilder, Value, MAIN_DB_ID,
};
use turso_pg_catalog::errcodes::{ERRCODE_DUPLICATE_OBJECT, ERRCODE_UNDEFINED_TABLE};
use crate::catalog_writer::{CatalogWriter, RowRegs};
use crate::error::sqlstate_error;
use turso_pg_catalog::errcodes::ERRCODE_READ_ONLY_SQL_TRANSACTION;
use crate::oids::FIRST_NORMAL_OBJECT_ID;
use crate::schema_init::TableInit;
use crate::schema_state::{change_schema_state, emit_catalog_apply, schema_state};

const TRIGGERS_TABLE_NAME: &str = "__turso_internal_triggers";

const CREATE_TRIGGERS_TABLE_SQL: &str = "CREATE TABLE __turso_internal_triggers (\
    oid INTEGER PRIMARY KEY, \
    tgname TEXT NOT NULL, \
    tgrelid INTEGER NOT NULL, \
    tgfoid INTEGER NOT NULL, \
    tgtype INTEGER NOT NULL, \
    sql TEXT NOT NULL)";

const TGNAME_COLUMN: usize = 1;
const TGRELID_COLUMN: usize = 2;
const TGFOID_COLUMN: usize = 3;
const TGTYPE_COLUMN: usize = 4;
const SQL_COLUMN: usize = 5;

pub(crate) const TABLE_INIT: TableInit = TableInit {
    table: TRIGGERS_TABLE_NAME,
    statements: &[CREATE_TRIGGERS_TABLE_SQL],
};

#[derive(Debug, Clone)]
pub(crate) struct RowTrigger {
    pub(crate) oid: i64,
    pub(crate) name: String,
    pub(crate) table_oid: i64,
    pub(crate) function_oid: i64,
    pub(crate) tgtype: i16,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct TriggerCatalog {
    by_oid: BTreeMap<i64, RowTrigger>,
    by_table: HashMap<i64, Vec<i64>>,
    by_table_name: HashMap<(i64, String), i64>,
}

impl TriggerCatalog {
    pub(crate) fn new(rows: &[Vec<Value>]) -> turso_core::Result<Self> {
        let mut catalog = Self::default();
        for row in rows {
            catalog.insert(trigger_from_row(row)?);
        }
        Ok(catalog)
    }

    fn insert(&mut self, trigger: RowTrigger) {
        self.by_table_name
            .insert((trigger.table_oid, trigger.name.clone()), trigger.oid);
        self.by_table
            .entry(trigger.table_oid)
            .or_default()
            .push(trigger.oid);
        self.by_oid.insert(trigger.oid, trigger);
    }

    pub(crate) fn after_insert_row(&self, table_oid: i64) -> impl Iterator<Item = &RowTrigger> {
        self.by_table
            .get(&table_oid)
            .into_iter()
            .flat_map(|oids| oids.iter())
            .filter_map(|oid| self.by_oid.get(oid))
            .filter(|t| matches_after_insert_row(t.tgtype))
    }

    pub(crate) fn get_on_table(&self, table_oid: i64, name: &str) -> Option<&RowTrigger> {
        self.by_table_name
            .get(&(table_oid, name.to_string()))
            .and_then(|oid| self.by_oid.get(oid))
    }
}

pub(crate) fn schema_state_query(schema: &Schema) -> Option<String> {
    schema
        .get_btree_table(NamespaceId::ROOT, TRIGGERS_TABLE_NAME)
        .is_some()
        .then(|| {
            format!(
                "SELECT oid, tgname, tgrelid, tgfoid, tgtype FROM {TRIGGERS_TABLE_NAME}"
            )
        })
}

/// `tgtype` matches PostgreSQL's `TRIGGER_FOR_AFTER` + `TRIGGER_FOR_INSERT` + `TRIGGER_FOR_ROW`.
pub(crate) fn matches_after_insert_row(tgtype: i16) -> bool {
    const ROW: i16 = 1;
    const BEFORE: i16 = 2;
    const INSERT: i16 = 4;
    const INSTEAD: i16 = 64;
    let timing = tgtype & (BEFORE | INSTEAD);
    (tgtype & ROW) != 0 && timing == 0 && (tgtype & INSERT) != 0
}

pub(crate) fn encode_tgtype(row: bool, timing: i32, events: i32) -> i16 {
    let mut tgtype = 0i16;
    if row {
        tgtype |= 1;
    }
    tgtype |= (timing as i16) & (2 | 64);
    tgtype |= events as i16;
    tgtype
}

pub(crate) fn emit_create_trigger(
    program: &mut ProgramBuilder,
    ctx: &CmdContext<'_>,
    trigger: &RowTrigger,
    sql: &str,
) -> turso_core::Result<()> {
    if schema_state(ctx.schema)
        .and_then(|state| state.triggers.get_on_table(trigger.table_oid, &trigger.name))
        .is_some()
    {
        return Err(sqlstate_error(
            ERRCODE_DUPLICATE_OBJECT,
            format!("trigger \"{}\" for relation already exists", trigger.name),
            None,
        ));
    }
    let writer = open_triggers_writer(program, ctx.schema)?;
    let row = writer.alloc_row_with_oid(program, ctx)?;
    program.emit_insn(Insn::String8 {
        value: trigger.name.clone(),
        dest: row.column(TGNAME_COLUMN),
    });
    program.emit_int(trigger.table_oid, row.column(TGRELID_COLUMN));
    program.emit_int(trigger.function_oid, row.column(TGFOID_COLUMN));
    program.emit_int(i64::from(trigger.tgtype), row.column(TGTYPE_COLUMN));
    program.emit_insn(Insn::String8 {
        value: sql.to_string(),
        dest: row.column(SQL_COLUMN),
    });
    writer.insert(program, &row);
    emit_catalog_apply(
        program,
        TriggerCreated(trigger.clone()),
        vec![row.rowid],
    );
    Ok(())
}

fn open_triggers_writer(
    program: &mut ProgramBuilder,
    schema: &Schema,
) -> turso_core::Result<CatalogWriter> {
    CatalogWriter::open_table(program, schema, TRIGGERS_TABLE_NAME, 0)?.ok_or_else(|| {
        sqlstate_error(
            ERRCODE_READ_ONLY_SQL_TRANSACTION,
            "the database has no triggers table",
            None,
        )
    })
}

fn trigger_from_row(row: &[Value]) -> turso_core::Result<RowTrigger> {
    let [Value::Numeric(Numeric::Integer(oid)), Value::Text(name), Value::Numeric(Numeric::Integer(tgrelid)), Value::Numeric(Numeric::Integer(tgfoid)), Value::Numeric(Numeric::Integer(tgtype))] =
        row
    else {
        return Err(LimboError::Corrupt(format!(
            "invalid row in {TRIGGERS_TABLE_NAME}: {row:?}"
        )));
    };
    if *oid < FIRST_NORMAL_OBJECT_ID {
        return Err(LimboError::Corrupt(format!(
            "trigger oid {oid} is not a user object oid"
        )));
    }
    Ok(RowTrigger {
        oid: *oid,
        name: name.as_str().to_string(),
        table_oid: *tgrelid,
        function_oid: *tgfoid,
        tgtype: i16::try_from(*tgtype).map_err(|_| {
            LimboError::Corrupt(format!("tgtype out of range in {TRIGGERS_TABLE_NAME}"))
        })?,
    })
}

#[derive(Debug, Clone)]
struct TriggerCreated(RowTrigger);

impl CatalogApply for TriggerCreated {
    fn apply(&self, schema: &mut Schema, values: &[Value]) -> turso_core::Result<()> {
        let [Value::Numeric(Numeric::Integer(oid))] = values else {
            return Err(LimboError::InternalError(format!(
                "CREATE TRIGGER read back {values:?}"
            )));
        };
        let mut trigger = self.0.clone();
        trigger.oid = *oid;
        change_schema_state(schema, |state| {
            Arc::make_mut(&mut state.triggers).insert(trigger);
            Ok(())
        })
    }
}

pub(crate) fn undefined_table(name: &str) -> turso_core::LimboError {
    sqlstate_error(
        ERRCODE_UNDEFINED_TABLE,
        format!("relation \"{name}\" does not exist"),
        None,
    )
    .into()
}