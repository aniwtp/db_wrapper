//! CDC read on a primary → raw apply / snapshot restore on a replica.

use db_wrapper::{CdcRead, CommitPolicy, DBWrapper};
use shodh_redb::ttl_table::TtlTableDefinition;
use shodh_redb::{ReadableDatabase, ReadableTable, TableDefinition};
use std::time::Duration;

const ITEMS: TableDefinition<u64, String> = TableDefinition::new("items");
const SESSIONS: TtlTableDefinition<u64, String> = TtlTableDefinition::new("sessions");

fn open(dir: &tempfile::TempDir, name: &str, cdc: bool) -> DBWrapper {
    let path = dir.path().join(name).to_string_lossy().into_owned();
    let db = if cdc {
        DBWrapper::with_cdc(&path, CommitPolicy::Durable, None, 10_000).unwrap()
    } else {
        DBWrapper::new(&path).unwrap()
    };
    db.register_table(ITEMS);
    db.register_ttl_table(SESSIONS, Duration::from_secs(600));
    db
}
fn dump(db: &DBWrapper) -> (Vec<(u64, String)>, Vec<(u64, String)>) {
    let rtx = db.db.begin_read().unwrap();
    let t = rtx.open_table(ITEMS).unwrap();
    let items = t
        .iter()
        .unwrap()
        .map(|r| {
            let (k, v) = r.unwrap();
            (k.value(), v.value())
        })
        .collect();
    let t = rtx.open_ttl_table(SESSIONS).unwrap();
    let ttl = t
        .iter()
        .unwrap()
        .map(|r| {
            let (k, v) = r.unwrap();
            (k.value(), v.value())
        })
        .collect();
    (items, ttl)
}

fn page(primary: &DBWrapper, after: u64) -> (Vec<db_wrapper::TxnOps>, u64) {
    match primary.cdc_read(after, 1 << 20).unwrap() {
        CdcRead::Page { txns, last, .. } => (txns, last),
        CdcRead::Behind => panic!("unexpected Behind"),
    }
}

#[test]
fn stream_apply_matches_primary_including_direct_txn_and_ttl() {
    let dir = tempfile::tempdir().unwrap();
    let primary = open(&dir, "p.redb", true);
    let replica = open(&dir, "r.redb", false);
    let stream = primary.repl_stream_id().unwrap();
    assert_eq!(stream, primary.repl_stream_id().unwrap());

    // Snapshot of the (still almost empty) primary, then stream the rest.
    let snap = primary.repl_snapshot().unwrap();
    let mut restore = replica.repl_restore().unwrap();
    for t in snap.tables() {
        let (rows, more) = snap.scan(&t, None, 1 << 20).unwrap();
        assert!(!more);
        restore.put(&t, &rows).unwrap();
    }
    let mut applied = snap.txn;
    assert!(applied > 0, "stream-id creation must be logged");
    restore.commit(stream, applied).unwrap();
    drop(snap);

    for i in 0..50u64 {
        primary.write(ITEMS, i, format!("v{i}")).unwrap();
    }
    primary.flush_buffers().unwrap();
    primary.write_ttl(SESSIONS, 1, "alive".to_owned(), Duration::from_secs(300)).unwrap();
    primary.flush_buffers().unwrap();
    // Direct transaction bypassing the wrapper buffers must be captured too.
    {
        let wtx = primary.db.begin_write().unwrap();
        {
            let mut t = wtx.open_table(ITEMS).unwrap();
            t.insert(7, "direct".to_owned()).unwrap();
            t.remove(8).unwrap();
        }
        wtx.commit().unwrap();
    }

    let (txns, last) = page(&primary, applied);
    assert!(!txns.is_empty());
    let ops: Vec<_> = txns.iter().flat_map(|t| t.ops.clone()).collect();
    replica.repl_apply(stream, &ops, last).unwrap();
    applied = last;

    assert_eq!(dump(&primary), dump(&replica));
    let state = replica.repl_state().unwrap();
    assert_eq!((state.stream, state.applied), (Some(stream), applied));

    // Idle: nothing new.
    let (txns, last2) = page(&primary, applied);
    assert!(txns.is_empty());
    assert_eq!(last2, applied);
}

#[test]
fn snapshot_restore_replaces_previous_replica_state_atomically() {
    let dir = tempfile::tempdir().unwrap();
    let primary = open(&dir, "p.redb", true);
    let replica = open(&dir, "r.redb", false);
    let stream = primary.repl_stream_id().unwrap();
    for i in 0..300u64 {
        primary.write(ITEMS, i, "x".repeat(100)).unwrap();
    }
    primary.write_ttl(SESSIONS, 9, "s".into(), Duration::from_secs(300)).unwrap();
    primary.flush_buffers().unwrap();

    // Stale garbage on the replica must disappear.
    replica.write(ITEMS, 9999, "stale".into()).unwrap();
    replica.flush_buffers().unwrap();

    let snap = primary.repl_snapshot().unwrap();
    let mut restore = replica.repl_restore().unwrap();
    // Readers still see the old state until commit.
    assert_eq!(replica.get(ITEMS, 9999).unwrap().is_some(), true);
    for t in snap.tables() {
        let mut after: Option<Vec<u8>> = None;
        loop {
            let (rows, more) = snap.scan(&t, after.as_deref(), 2_000).unwrap();
            if let Some((k, _)) = rows.last() {
                after = Some(k.clone());
            }
            restore.put(&t, &rows).unwrap();
            if !more {
                break;
            }
        }
    }
    restore.commit(stream, snap.txn).unwrap();
    assert_eq!(dump(&primary), dump(&replica));
    assert!(replica.get(ITEMS, 9999).unwrap().is_none());
}

#[test]
fn unregistered_tables_are_reported() {
    let dir = tempfile::tempdir().unwrap();
    let primary = open(&dir, "p.redb", true);
    assert!(primary.unregistered_tables().unwrap().is_empty());
    let extra: TableDefinition<u64, u64> = TableDefinition::new("extra");
    let wtx = primary.db.begin_write().unwrap();
    wtx.open_table(extra).unwrap();
    wtx.commit().unwrap();
    assert_eq!(primary.unregistered_tables().unwrap(), vec!["extra".to_owned()]);
}

#[test]
fn unknown_table_in_batch_is_rejected_without_partial_apply() {
    let dir = tempfile::tempdir().unwrap();
    let replica = open(&dir, "r.redb", false);
    let ops = vec![
        db_wrapper::RawOp { table: "items".into(), key: 1u64.to_le_bytes().to_vec(), value: Some(b"a".to_vec()) },
        db_wrapper::RawOp { table: "nope".into(), key: vec![1], value: Some(vec![1]) },
    ];
    assert!(replica.repl_apply([7; 16], &ops, 5).is_err());
    assert!(replica.get(ITEMS, 1).unwrap().is_none());
    assert_eq!(replica.repl_state().unwrap().applied, 0);
}
