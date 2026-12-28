use lsm_tree::{get_tmp_folder, AbstractTree, Config, SeqNo, SequenceNumberCounter};
use std::{
    sync::{
        atomic::{AtomicBool, Ordering::Relaxed},
        mpsc,
    },
    time::Duration,
};
use test_log::test;

/// Whoever holds the version history lock, for example a flush that syncs a new version, does not hold up reads.
#[test]
fn reads_do_not_wait_for_the_version_history_lock() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let tree = Config::new(&folder, Default::default(), Default::default()).open()?;

    tree.insert("a", "1", 0);

    let lock = tree.get_version_history_lock();
    let (tx, rx) = mpsc::channel();

    std::thread::scope(|s| {
        s.spawn(|| {
            let got = tree.get("a", SeqNo::MAX).expect("should read");
            let scanned = tree.iter(SeqNo::MAX, None).count();
            tx.send((got, scanned)).expect("should send");
        });

        let read = rx.recv_timeout(Duration::from_secs(5));
        drop(lock);

        assert_eq!(Ok((Some("1".as_bytes().into()), 1)), read);
    });

    Ok(())
}

/// A sequence number can become visible while a version with a lower one is still being written.
/// A snapshot must see such a version from its first read on, or not at all.
fn snapshots_never_change(
    change: impl Fn(&lsm_tree::AnyTree, u32) -> lsm_tree::Result<()>,
) -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let seqno = SequenceNumberCounter::default();
    let visible_seqno = SequenceNumberCounter::default();
    let tree = Config::new(&folder, seqno.clone(), visible_seqno.clone()).open()?;
    let done = AtomicBool::new(false);

    std::thread::scope(|s| {
        let reader = s.spawn(|| {
            while !done.load(Relaxed) {
                // Something else that shares the counters, such as another tree, moves on
                visible_seqno.fetch_max(seqno.next() + 1);

                let snapshot = visible_seqno.get();
                let first = tree.get("a", snapshot).expect("should read");

                for _ in 0..20 {
                    std::thread::sleep(Duration::from_micros(100));
                    let again = tree.get("a", snapshot).expect("should read");
                    assert_eq!(first, again, "snapshot {snapshot} changed");
                }
            }
        });

        let result = (0..25)
            .take_while(|_| !reader.is_finished())
            .try_for_each(|i| change(&tree, i));

        done.store(true, Relaxed);
        reader.join().expect("snapshots should not change");
        result
    })
}

#[test]
fn ingestion_never_changes_a_snapshot() -> lsm_tree::Result<()> {
    snapshots_never_change(|tree, i| {
        let mut ingestion = tree.ingestion()?;
        ingestion.write("a", i.to_be_bytes())?;
        ingestion.finish()
    })
}

#[test]
fn clear_never_changes_a_snapshot() -> lsm_tree::Result<()> {
    snapshots_never_change(|tree, i| {
        let mut ingestion = tree.ingestion()?;
        ingestion.write("a", i.to_be_bytes())?;
        ingestion.finish()?;
        tree.clear()
    })
}

#[test]
fn drop_range_never_changes_a_snapshot() -> lsm_tree::Result<()> {
    snapshots_never_change(|tree, i| {
        let mut ingestion = tree.ingestion()?;
        ingestion.write("a", i.to_be_bytes())?;
        ingestion.finish()?;
        tree.drop_range::<&str, _>(..)
    })
}
