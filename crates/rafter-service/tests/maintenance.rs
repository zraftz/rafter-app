//! Client admission closes under the same state lock that admits work.

mod support;

use rafter_service::{
    DrainError, DrainStatus, DriverServiceState, DriverUnavailableReason, ReadOptions, WriteOptions,
};
use support::transport::{cluster, elect, settle};
use support::{
    block_on, elected_driver, poll_once, NodeId, ReadConsistency, ReadError, WriteBatchEntry,
    WriteError, WriteFate,
};

fn command() -> (String, String) {
    ("desired".to_owned(), "ready".to_owned())
}

#[test]
fn transport_drain_rejects_new_work_and_lets_admitted_work_finish() {
    let nodes = cluster(&[1, 2, 3]);
    elect(&nodes, NodeId(1));
    let (driver, _) = &nodes[&NodeId(1)];
    let handle = driver.handle();
    let other_handle = driver.handle();
    let mut write = Box::pin(handle.write(command()));
    let mut read = Box::pin(handle.read("desired".to_owned(), ReadConsistency::Linearizable));
    assert!(poll_once(&mut write).is_none());
    assert!(poll_once(&mut read).is_none());

    let pending = other_handle.begin_drain().expect("drain starts");
    assert_eq!(pending, DrainStatus::new(true, 1, 1));
    assert!(!pending.is_drained());
    assert_eq!(handle.begin_drain().expect("drain is idempotent"), pending);
    assert_eq!(driver.service_state(), DriverServiceState::Draining);

    let refused = block_on(handle.write(command())).expect_err("new write is refused");
    assert!(matches!(
        refused,
        WriteError::Unavailable {
            reason: DriverUnavailableReason::Draining,
        }
    ));
    assert_eq!(refused.fate(), WriteFate::NotAppended);
    assert!(matches!(
        block_on(handle.read("desired".to_owned(), ReadConsistency::Local)),
        Err(ReadError::Unavailable {
            reason: DriverUnavailableReason::Draining,
        })
    ));
    assert!(matches!(
        driver.begin_write(command(), WriteOptions::default()),
        Err(WriteError::Unavailable {
            reason: DriverUnavailableReason::Draining,
        })
    ));
    assert!(matches!(
        driver.begin_read("desired".to_owned(), ReadOptions::default()),
        Err(ReadError::Unavailable {
            reason: DriverUnavailableReason::Draining,
        })
    ));

    handle.metrics().expect("metrics stay available");
    driver.tick().expect("Raft ticks during drain");
    settle(&nodes);
    let receipt = poll_once(&mut write)
        .expect("admitted write resolved")
        .expect("admitted write committed and applied");
    let query = poll_once(&mut read)
        .expect("admitted read resolved")
        .expect("admitted read completed its barrier");
    assert!(query.proof.is_some());
    assert!(receipt.index.0 > 0);
    assert!(other_handle
        .drain_status()
        .expect("admitted work has settled")
        .is_drained());
    assert_eq!(
        handle.cancel_drain().expect("cancel works"),
        DrainStatus::new(false, 0, 0)
    );
    let value = block_on(handle.read("desired".to_owned(), ReadConsistency::Local))
        .expect("cancel reopens client admission");
    assert_eq!(value.result.as_deref(), Some("ready"));
}

#[test]
fn abandoned_write_keeps_unknown_fate_during_drain() {
    let nodes = cluster(&[1, 2, 3]);
    elect(&nodes, NodeId(1));
    let (driver, _) = &nodes[&NodeId(1)];
    let handle = driver.handle();
    let (id, mut write) = driver
        .begin_write(command(), WriteOptions::default())
        .expect("write admitted before drain");
    assert!(poll_once(&mut write).is_none());
    assert_eq!(
        handle
            .begin_drain()
            .expect("starts draining")
            .pending_writes,
        1
    );

    assert!(driver.abandon_write(id));
    let error = poll_once(&mut write)
        .expect("abandonment resolves the waiter")
        .expect_err("abandoned write is uncertain");
    assert!(matches!(error, WriteError::UnknownOutcome { .. }));
    assert_eq!(error.fate(), WriteFate::Unresolved);
    assert!(!handle
        .drain_status()
        .expect("still has the admitted proposal")
        .is_drained());

    settle(&nodes);
    assert!(handle
        .drain_status()
        .expect("proposal settled")
        .is_drained());
}

#[test]
fn in_memory_drain_preserves_protocol_and_terminal_shutdown() {
    let driver = elected_driver();
    let handle = driver.handle();
    assert!(handle
        .begin_drain()
        .expect("no requests outstanding")
        .is_drained());

    let outcomes = block_on(driver.write_batch((), vec![WriteBatchEntry::new(command())]));
    assert!(matches!(
        outcomes.as_slice(),
        [Err(WriteError::Unavailable {
            reason: DriverUnavailableReason::Draining,
        })]
    ));
    assert!(matches!(
        block_on(handle.read("desired".to_owned(), ReadConsistency::Linearizable)),
        Err(ReadError::Unavailable {
            reason: DriverUnavailableReason::Draining,
        })
    ));
    handle.metrics().expect("metrics stay available");
    block_on(handle.transfer_leadership(NodeId(2))).expect("transfer can start during drain");
    block_on(handle.shutdown()).expect("shutdown completes during drain");
    assert_eq!(handle.drain_status(), Err(DrainError::ShuttingDown));
    assert_eq!(handle.begin_drain(), Err(DrainError::ShuttingDown));
    assert_eq!(handle.cancel_drain(), Err(DrainError::ShuttingDown));
}

#[test]
fn drained_leader_can_transfer_and_target_can_prove_a_fresh_quorum_read() {
    let nodes = cluster(&[1, 2, 3]);
    elect(&nodes, NodeId(1));
    settle(&nodes);
    let (source, _) = &nodes[&NodeId(1)];
    let (target, _) = &nodes[&NodeId(2)];
    let source = source.handle();
    let target = target.handle();
    let old_term = source.metrics().expect("source metrics").current().term;
    assert!(source.begin_drain().expect("drain source").is_drained());

    block_on(source.transfer_leadership(NodeId(2))).expect("accepted while drained");
    settle(&nodes);

    let mut write = Box::pin(target.write(command()));
    assert!(poll_once(&mut write).is_none());
    settle(&nodes);
    let receipt = poll_once(&mut write)
        .expect("fresh quorum write resolves")
        .expect("target commits and applies");
    assert!(receipt.term > old_term);

    let mut read = Box::pin(target.read_with_options(
        "desired".to_owned(),
        ReadConsistency::Linearizable,
        ReadOptions::default().with_min_applied_index(receipt.index),
    ));
    assert!(poll_once(&mut read).is_none());
    settle(&nodes);
    let query = poll_once(&mut read)
        .expect("new quorum round resolves")
        .expect("target answers a linearizable read");
    let proof = query.proof.expect("read has a quorum proof");
    assert_eq!(proof.issued_by, NodeId(2));
    assert_eq!(proof.term, receipt.term);
    assert!(proof.local_applied_index >= receipt.index);
    assert_eq!(query.result.as_deref(), Some("ready"));
    assert!(
        source
            .metrics()
            .expect("source metrics")
            .current()
            .applied_index
            >= receipt.index
    );
    assert!(source
        .drain_status()
        .expect("source remains drained")
        .is_drained());
}
