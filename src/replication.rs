//! Replication primitives: CDC read (primary), raw apply and consistent
//! snapshot/restore (replica), replica state (`stream id` + `applied txn`).
//!
//! Only tables registered through `register_table` / `register_ttl_table` take
//! part: they are the only ones whose key/value types are known, which raw
//! apply and scan need (B-tree order depends on the key type).  The CDC log
//! itself and the replica state table `_repl` are never replicated.

use std::collections::HashSet;
use std::hash::{BuildHasher, Hasher};
use std::sync::Arc;

use hashbrown::HashMap;
use shodh_redb::{ChangeOp, ReadTransaction, ReadableDatabase, StorageError, TableDefinition, TableHandle, WriteTransaction};

use crate::DbError;
use crate::buffer::{FlushTarget, RawKvOp};
use crate::db;
use crate::wrapper::DBWrapper;

/// Replica state table: `"stream"` → 16 bytes, `"applied"` → u64 LE.
const REPL_STATE: TableDefinition<&str, &[u8]> = TableDefinition::new("_repl");
const KEY_STREAM: &str = "stream";
const KEY_APPLIED: &str = "applied";

/// Random id of a primary's change stream. A new database (or restore from a
/// backup) gets a new id, which forces replicas to resync by snapshot.
pub type StreamId = [u8; 16];

/// A replicated key operation (`value = None` → delete).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawOp {
    pub table: String,
    pub key: Vec<u8>,
    pub value: Option<Vec<u8>>,
}

impl RawOp {
    pub fn encoded_len(&self) -> usize {
        self.table.len() + self.key.len() + self.value.as_ref().map_or(0, Vec::len) + 16
    }
}

/// Operations of one committed primary transaction.
#[derive(Debug, Clone)]
pub struct TxnOps {
    pub txn: u64,
    pub ops: Vec<RawOp>,
}

/// Result of [`DBWrapper::cdc_read`].
#[derive(Debug)]
pub enum CdcRead {
    /// Transactions after the requested position (only replicated tables).
    /// `last` is the last transaction id covered by this page, including
    /// transactions that had nothing to replicate; `head` the newest one.
    Page { txns: Vec<TxnOps>, last: u64, head: u64 },
    /// The CDC log no longer reaches back to the requested position.
    Behind,
}

/// Persisted replica state.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReplState {
    pub stream: Option<StreamId>,
    pub applied: u64,
}

/// Transaction-id window per CDC range read (ids are sparse).
const CDC_WINDOW: u64 = 4096;

impl DBWrapper {
    fn target(&self, name: &str) -> Option<Arc<dyn FlushTarget>> {
        self.regular_buf.target(name).or_else(|| self.ttl_buf.target(name))
    }

    /// Names of all registered (replicated) tables, sorted.
    pub fn replicated_tables(&self) -> Vec<String> {
        let mut names = self.regular_buf.table_names();
        names.extend(self.ttl_buf.table_names());
        names.sort_unstable();
        names.dedup();
        names
    }

    /// Tables that exist in the file but are not registered (they would be
    /// silently missing on replicas). Must be empty before replication starts.
    pub fn unregistered_tables(&self) -> Result<Vec<String>, DbError> {
        let registered: HashSet<String> = self.replicated_tables().into_iter().collect();
        let rtx = db!(self.db.begin_read())?;
        let mut out: Vec<String> = db!(rtx.list_tables())?
            .map(|h| h.name().to_owned())
            .filter(|n| n != REPL_STATE.name() && !registered.contains(n))
            .collect();
        out.sort_unstable();
        Ok(out)
    }

    /// Newest transaction id in the CDC log (0 = empty log or CDC off).
    pub fn cdc_head(&self) -> Result<u64, DbError> {
        let rtx = db!(self.db.begin_read())?;
        Ok(db!(rtx.latest_cdc_transaction_id())?.unwrap_or(0))
    }

    /// Replicated transactions after `after` (an id previously returned as
    /// `last`/snapshot position, or 0), up to roughly `max_bytes`; the page
    /// always ends on a transaction boundary.
    pub fn cdc_read(&self, after: u64, max_bytes: usize) -> Result<CdcRead, DbError> {
        let rtx = db!(self.db.begin_read())?;
        let head = db!(rtx.latest_cdc_transaction_id())?.unwrap_or(0);
        if after >= head {
            return Ok(CdcRead::Page { txns: Vec::new(), last: after, head });
        }
        let registered: HashSet<String> = self.replicated_tables().into_iter().collect();
        let mut txns: Vec<TxnOps> = Vec::new();
        let mut bytes = 0usize;
        // `after` is always a logged transaction id (or 0): starting the range
        // at it keeps the engine's retention check exact.
        let mut start = after;
        while start <= head {
            let end = start.saturating_add(CDC_WINDOW - 1).min(head);
            let records = match rtx.read_cdc_range(start, end) {
                Ok(r) => r,
                Err(StorageError::CdcCursorBehindRetention { .. }) => return Ok(CdcRead::Behind),
                Err(e) => return Err(DbError::Redb(e.into())),
            };
            let mut i = 0;
            while i < records.len() {
                let txn = records[i].transaction_id;
                let mut ops = Vec::new();
                while i < records.len() && records[i].transaction_id == txn {
                    let r = &records[i];
                    i += 1;
                    if txn <= after || !registered.contains(&r.table_name) {
                        continue;
                    }
                    let value = match r.op {
                        ChangeOp::Insert | ChangeOp::Update => Some(r.new_value.clone().ok_or_else(|| {
                            DbError::Replication(format!("cdc: put without value in `{}`", r.table_name))
                        })?),
                        ChangeOp::Delete => None,
                        ChangeOp::Corrupted => {
                            return Err(DbError::Replication(format!(
                                "cdc: corrupted record in txn {txn}"
                            )));
                        }
                    };
                    let op = RawOp { table: r.table_name.clone(), key: r.key.clone(), value };
                    bytes += op.encoded_len();
                    ops.push(op);
                }
                if !ops.is_empty() {
                    txns.push(TxnOps { txn, ops });
                    if bytes >= max_bytes {
                        return Ok(CdcRead::Page { txns, last: txn, head });
                    }
                }
            }
            start = end + 1;
        }
        Ok(CdcRead::Page { txns, last: head, head })
    }

    // -- replica state -------------------------------------------------------

    /// Persisted replica state (`Default` on a database that never replicated).
    pub fn repl_state(&self) -> Result<ReplState, DbError> {
        let rtx = db!(self.db.begin_read())?;
        let table = match rtx.open_table(REPL_STATE) {
            Ok(t) => t,
            Err(shodh_redb::TableError::TableDoesNotExist(_)) => return Ok(ReplState::default()),
            Err(e) => return Err(DbError::Redb(e.into())),
        };
        let stream = match db!(table.get(KEY_STREAM))? {
            Some(g) => <StreamId>::try_from(g.value()).ok(),
            None => None,
        };
        let applied = match db!(table.get(KEY_APPLIED))? {
            Some(g) => g.value().try_into().map(u64::from_le_bytes).unwrap_or(0),
            None => 0,
        };
        Ok(ReplState { stream, applied })
    }

    fn put_state(wtx: &WriteTransaction, stream: StreamId, applied: u64) -> Result<(), DbError> {
        let mut table = db!(wtx.open_table(REPL_STATE))?;
        db!(table.insert(KEY_STREAM, stream.as_slice()))?;
        db!(table.insert(KEY_APPLIED, applied.to_le_bytes().as_slice()))?;
        Ok(())
    }

    /// Primary: the stream id of this database, created on first use.
    /// Needs CDC enabled ([`DBWrapper::with_cdc`]): the creating write must be
    /// logged so a fresh log is never empty.
    pub fn repl_stream_id(&self) -> Result<StreamId, DbError> {
        if let Some(id) = self.repl_state()?.stream {
            return Ok(id);
        }
        let mut id = [0u8; 16];
        for chunk in id.chunks_mut(8) {
            // `RandomState` is seeded from the OS per process: unique, not secret.
            let mut h = std::collections::hash_map::RandomState::new().build_hasher();
            h.write_u128(std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_nanos()));
            chunk.copy_from_slice(&h.finish().to_le_bytes());
        }
        let wtx = db!(self.db.begin_write())?;
        Self::put_state(&wtx, id, 0)?;
        db!(wtx.commit())?;
        if self.cdc_head()? == 0 {
            return Err(DbError::Replication("CDC is not enabled: open the primary with DBWrapper::with_cdc".into()));
        }
        Ok(id)
    }

    // -- replica: apply ------------------------------------------------------

    fn apply_ops(&self, wtx: &WriteTransaction, ops: &[RawOp]) -> Result<(), DbError> {
        // Tables are independent: grouping per table keeps per-key order.
        let mut order: Vec<&str> = Vec::new();
        let mut groups: HashMap<&str, Vec<RawKvOp<'_>>> = HashMap::new();
        for op in ops {
            groups
                .entry(op.table.as_str())
                .or_insert_with(|| {
                    order.push(op.table.as_str());
                    Vec::new()
                })
                .push((op.key.as_slice(), op.value.as_deref()));
        }
        for name in order {
            let target = self.target(name).ok_or_else(|| DbError::TableNotFound(name.to_owned()))?;
            target.apply_raw(wtx, &groups[name])?;
        }
        Ok(())
    }

    /// Replica: apply `ops` and advance the persisted position to `to_txn` in
    /// one write transaction (all or nothing).
    pub fn repl_apply(&self, stream: StreamId, ops: &[RawOp], to_txn: u64) -> Result<(), DbError> {
        let wtx = db!(self.db.begin_write())?;
        self.apply_ops(&wtx, ops)?;
        Self::put_state(&wtx, stream, to_txn)?;
        db!(wtx.commit())
    }

    /// Primary: consistent point-in-time view of all replicated tables plus
    /// the CDC position it corresponds to.
    pub fn repl_snapshot(&self) -> Result<ReplSnapshot, DbError> {
        let rtx = db!(self.db.begin_read())?;
        let txn = db!(rtx.latest_cdc_transaction_id())?.unwrap_or(0);
        let mut tables = Vec::new();
        for name in self.replicated_tables() {
            if let Some(t) = self.target(&name) {
                tables.push((name, t));
            }
        }
        Ok(ReplSnapshot { rtx, tables, txn })
    }

    /// Replica: start a full resync. All replicated tables are emptied inside
    /// one write transaction; readers keep seeing the old state until
    /// [`ReplRestore::commit`].
    pub fn repl_restore(&self) -> Result<ReplRestore, DbError> {
        let wtx = db!(self.db.begin_write())?;
        let mut tables = HashMap::new();
        for name in self.replicated_tables() {
            if let Some(t) = self.target(&name) {
                t.clear(&wtx)?;
                tables.insert(name, t);
            }
        }
        Ok(ReplRestore { wtx, tables })
    }
}

/// Consistent read view of the replicated tables (primary side of a snapshot).
pub struct ReplSnapshot {
    rtx: ReadTransaction,
    tables: Vec<(String, Arc<dyn FlushTarget>)>,
    /// CDC position the view corresponds to: replicas continue from here.
    pub txn: u64,
}

impl ReplSnapshot {
    pub fn tables(&self) -> Vec<String> {
        self.tables.iter().map(|(n, _)| n.clone()).collect()
    }

    /// Rows of `table` strictly after `after`, about `max_bytes`; `true` = more.
    pub fn scan(
        &self,
        table: &str,
        after: Option<&[u8]>,
        max_bytes: usize,
    ) -> Result<(Vec<(Vec<u8>, Vec<u8>)>, bool), DbError> {
        let (_, t) = self
            .tables
            .iter()
            .find(|(n, _)| n == table)
            .ok_or_else(|| DbError::TableNotFound(table.to_owned()))?;
        t.scan_raw(&self.rtx, after, max_bytes)
    }
}

/// Replica side of a snapshot: one open write transaction.
pub struct ReplRestore {
    wtx: WriteTransaction,
    tables: HashMap<String, Arc<dyn FlushTarget>>,
}

impl ReplRestore {
    /// Insert snapshot rows of `table`.
    pub fn put(&mut self, table: &str, rows: &[(Vec<u8>, Vec<u8>)]) -> Result<(), DbError> {
        let t = self.tables.get(table).ok_or_else(|| DbError::TableNotFound(table.to_owned()))?;
        let ops: Vec<RawKvOp<'_>> = rows.iter().map(|(k, v)| (k.as_slice(), Some(v.as_slice()))).collect();
        t.apply_raw(&self.wtx, &ops)
    }

    /// Persist stream id + position and commit; makes the snapshot visible.
    pub fn commit(self, stream: StreamId, txn: u64) -> Result<(), DbError> {
        DBWrapper::put_state(&self.wtx, stream, txn)?;
        db!(self.wtx.commit())
    }
}
