//! Writes that survive a failed final commit-metadata publication.

use std::io;

use rafter::{LogIndex, NodeConfig, NodeId};
use rafter_app::group::RaftGroup;
use rafter_runtime::{DurableRaftNode, RaftRuntimeError};
use rafter_service::{InMemoryRaftDriver, WriteBatchEntry, WriteError, WriteFate};
use rafter_storage::{
    InMemoryRaftHardStateStore, RaftHardState, RaftHardStateStore, RaftHardStateStoreWriteError,
    RaftLogSegment,
};

use super::support::{block_on, KvStateMachine};

const LEADERSHIP_INDEX: LogIndex = LogIndex(1);

#[derive(Default)]
struct FailCommitPublication(InMemoryRaftHardStateStore);

impl RaftHardStateStore for FailCommitPublication {
    fn write_hard_state(
        &mut self,
        state: RaftHardState,
    ) -> Result<(), RaftHardStateStoreWriteError> {
        if state.commit_index > LEADERSHIP_INDEX {
            return Err(RaftHardStateStoreWriteError::Io {
                operation: "publish commit metadata",
                path: "test-hard-state".into(),
                source: io::Error::other("injected commit publication failure").into(),
            });
        }
        self.0.write_hard_state(state)
    }

    fn current(&self) -> RaftHardState {
        self.0.current()
    }
}

type FailingDriver = InMemoryRaftDriver<(), KvStateMachine, DurableRaftNode<FailCommitPublication>>;

fn singleton_config() -> NodeConfig {
    NodeConfig::new(NodeId(1), Vec::new(), 3).expect("valid singleton config")
}

fn driver() -> FailingDriver {
    let runtime = DurableRaftNode::new(singleton_config(), FailCommitPublication::default())
        .expect("fresh runtime opens");
    let group = RaftGroup::new((), NodeId(1), runtime, KvStateMachine::default());
    FailingDriver::new_elected(NodeId(1), [group]).expect("the election no-op commits")
}

fn assert_unresolved(error: &WriteError) {
    let WriteError::Storage { cause, .. } = error else {
        panic!("expected a storage error, got {error:?}");
    };
    assert!(matches!(
        cause.downcast_ref::<RaftRuntimeError>(),
        Some(RaftRuntimeError::HardStateWrite(_))
    ));
    assert_eq!(error.fate(), WriteFate::Unresolved);
    assert!(error.fate().may_commit());
}

fn assert_recovers(driver: &FailingDriver, expected: &[(&str, &str)]) {
    let group = driver
        .release_groups()
        .expect("the driver releases its groups")
        .remove(&NodeId(1))
        .expect("the original group is present");
    let parts = group.into_parts();
    assert!(parts.state_machine.values.is_empty());

    let storage = parts.runtime.into_storage();
    assert_eq!(
        storage.hard_state_store.current().commit_index,
        LEADERSHIP_INDEX
    );
    let writes = u64::try_from(expected.len()).expect("test write count fits a log index");
    let last_write = LogIndex(LEADERSHIP_INDEX.0 + writes);
    assert_eq!(storage.log_segment.next_index(), last_write.next());

    let (runtime, replay) = DurableRaftNode::recover_with_storage_and_snapshot_store(
        singleton_config(),
        storage.hard_state_store.0,
        storage.log_segment,
        storage.snapshot_store,
    )
    .expect("the retained stores reopen")
    .into_parts();
    assert!(
        replay.is_empty(),
        "no application write was committed before restart"
    );

    // The new term's no-op commits the retained suffix.
    let group = RaftGroup::new((), NodeId(1), runtime, parts.state_machine);
    let recovered =
        InMemoryRaftDriver::new_elected(NodeId(1), [group]).expect("the recovered node elects");
    let group = recovered
        .release_groups()
        .expect("the recovered driver releases its groups")
        .remove(&NodeId(1))
        .expect("the recovered group is present");
    assert_eq!(group.runtime().commit_index(), last_write.next());
    let application = group.state_machine();
    assert_eq!(application.applied_index, last_write);
    assert_eq!(application.values.len(), expected.len());
    for (key, value) in expected {
        assert_eq!(
            application.values.get(*key).map(String::as_str),
            Some(*value)
        );
    }
}

#[test]
fn single_write_with_failed_commit_publication_can_commit_after_recovery() {
    let driver = driver();
    let error = block_on(
        driver
            .handle()
            .write(("alpha".to_owned(), "one".to_owned())),
    )
    .expect_err("commit publication fails after the command is appended");
    assert_unresolved(&error);

    assert_recovers(&driver, &[("alpha", "one")]);
}

#[test]
fn batch_with_failed_commit_publication_can_commit_after_recovery() {
    let driver = driver();
    let expected = [("alpha", "one"), ("beta", "two")];
    let outcomes = block_on(
        driver.write_batch(
            (),
            expected
                .iter()
                .map(|(key, value)| WriteBatchEntry::new(((*key).to_owned(), (*value).to_owned())))
                .collect(),
        ),
    );
    assert_eq!(outcomes.len(), expected.len());
    for outcome in outcomes {
        let error = outcome.expect_err("commit publication fails after the batch is appended");
        assert_unresolved(&error);
    }

    assert_recovers(&driver, &expected);
}
