use crate::{Error, Result, MAX_INTEGER};
use rusqlite::{Connection, OptionalExtension, Transaction};
use std::{path::Path, time::Duration};

pub(crate) fn open(path: &Path, has_roots: bool) -> Result<Connection> {
    let mut db = Connection::open(path)?;
    db.busy_timeout(Duration::from_secs(5))?;
    db.pragma_update(None, "journal_mode", "WAL")?;
    db.pragma_update(None, "synchronous", "FULL")?;
    db.pragma_update(None, "foreign_keys", "ON")?;
    let tx = db.transaction()?;
    let version: u32 = tx.pragma_query_value(None, "user_version", |row| row.get(0))?;
    match version {
        0 if !has_roots => {
            tx.execute_batch(
                "CREATE TABLE root_map (
                    id TEXT PRIMARY KEY NOT NULL,
                    role INTEGER UNIQUE,
                    kind TEXT NOT NULL CHECK(kind IN ('business','lease','quarantine')),
                    expires_at INTEGER,
                    epoch INTEGER,
                    phase TEXT NOT NULL,
                    CHECK((kind = 'business') = (role IS NOT NULL))
                 );
                 CREATE TABLE root_init (singleton INTEGER PRIMARY KEY CHECK(singleton=1), ready INTEGER NOT NULL);
                 INSERT INTO root_init VALUES (1,0);
                 CREATE TABLE uninstalling (app_id TEXT PRIMARY KEY NOT NULL, generation INTEGER NOT NULL, cid TEXT NOT NULL);
                 CREATE TABLE config_rev (singleton INTEGER PRIMARY KEY CHECK(singleton=1), rev INTEGER NOT NULL);
                 INSERT INTO config_rev VALUES (1,0);
                 CREATE TABLE registry (tid TEXT PRIMARY KEY NOT NULL, record TEXT NOT NULL);
                 CREATE TABLE services (id TEXT PRIMARY KEY NOT NULL, record TEXT NOT NULL);",
            )?;
            tx.pragma_update(None, "user_version", 1)?;
        }
        1 => {
            if has_roots && !tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='cursor_state')",
                [], |row| row.get::<_, bool>(0),
            )? {
                return Err(Error::RecoveryRequired);
            }
        }
        0 => return Err(Error::RecoveryRequired),
        _ => return Err(Error::Io),
    }
    tx.commit()?;
    Ok(db)
}

pub(crate) fn new_rev(tx: &Transaction<'_>) -> Result<u64> {
    let previous: u64 = tx.query_row("SELECT rev FROM config_rev WHERE singleton=1", [], |r| {
        r.get(0)
    })?;
    let next = previous
        .checked_add(1)
        .filter(|n| *n <= MAX_INTEGER)
        .ok_or(Error::Limit)?;
    tx.execute("UPDATE config_rev SET rev=?1 WHERE singleton=1", [next])?;
    Ok(next)
}

pub(crate) fn expect_rev(expected: Option<u64>, actual: Option<u64>) -> Result<()> {
    if let Some(expected) = expected {
        let actual = actual.ok_or(Error::NotFound)?;
        if expected != actual {
            return Err(Error::RevisionMismatch { expected, actual });
        }
    }
    Ok(())
}

pub(crate) fn get_json<T: serde::de::DeserializeOwned>(
    db: &Connection,
    statement: &str,
    key: &str,
) -> Result<Option<T>> {
    let doc: Option<String> = db.query_row(statement, [key], |r| r.get(0)).optional()?;
    doc.map(|s| serde_json::from_str(&s).map_err(|_| Error::Io))
        .transpose()
}

pub(crate) fn all_json<T: serde::de::DeserializeOwned>(
    db: &Connection,
    statement: &str,
) -> Result<Vec<(String, T)>> {
    let mut query = db.prepare(statement)?;
    let rows = query.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?;
    rows.map(|row| {
        let (key, encoded) = row?;
        Ok((key, serde_json::from_str(&encoded).map_err(|_| Error::Io)?))
    })
    .collect()
}
