//! Applying runtime batches that cross a snapshot install.

use rafter::{InstallSnapshot, LogEntry};
use rafter_runtime::DurableRaftNode;
use rafter_storage::{
    InMemoryRaftHardStateStore, InMemoryRaftLogSegment, InMemoryRaftSnapshotStore,
};

use super::*;

type Runtime =
    DurableRaftNode<InMemoryRaftHardStateStore, InMemoryRaftLogSegment, InMemoryRaftSnapshotStore>;

fn runtime_batch(prefix: Vec<LogEntry>, snapshot: &RaftSnapshot) -> (Runtime, Vec<RaftOutput>) {
    let config = NodeConfig::new(NodeId(2), vec![NodeId(1)], 8).expect("valid follower config");
    let mut runtime = Runtime::with_storage_and_snapshot_store(
        config,
        InMemoryRaftHardStateStore::new(),
        InMemoryRaftLogSegment::new(),
        InMemoryRaftSnapshotStore::new(),
    )
    .expect("follower runtime opens");
    let append =
        |previous: LogIndex, previous_term, committed, entries: Vec<LogEntry>| RaftInput::Message {
            from: NodeId(1),
            message: Message::AppendEntries(AppendEntries {
                sequence: previous.next().0,
                term: Term(2),
                leader_id: NodeId(1),
                prev_log_index: previous,
                prev_log_term: previous_term,
                entries: entries.into(),
                leader_commit: committed,
            }),
        };
    let boundary = snapshot.metadata.last_included_index;
    let outputs = runtime
        .step_batch(vec![
            append(LogIndex::ZERO, Term(0), LogIndex(boundary.0 - 1), prefix),
            RaftInput::Message {
                from: NodeId(1),
                message: Message::InstallSnapshot(InstallSnapshot {
                    term: Term(2),
                    leader_id: NodeId(1),
                    metadata: snapshot.metadata.clone(),
                    application_payload: b"snapshot".to_vec(),
                }),
            },
            append(
                boundary,
                Term(2),
                boundary.next(),
                vec![LogEntry::application(Term(2), b"suffix".to_vec())],
            ),
        ])
        .expect("the runtime persists both appends and the snapshot");
    assert_eq!(runtime.snapshot_index(), boundary);
    assert_eq!(runtime.commit_index(), boundary.next());
    (runtime, outputs)
}

#[test]
fn runtime_batch_applies_entries_on_both_sides_of_a_snapshot_in_order() {
    let snapshot = test_snapshot(2);
    let (runtime, outputs) = runtime_batch(
        vec![LogEntry::application(Term(2), b"first".to_vec())],
        &snapshot,
    );
    let mut group = RaftGroup::new(7, NodeId(2), runtime, RecordingStateMachine::default());
    let report = group
        .apply_raft_outputs(outputs)
        .expect("a valid batch applies across the new snapshot boundary");
    assert_eq!(
        group.state_machine().operations,
        vec![
            RecordedOperation::ApplyBatch(vec![LogIndex(1)]),
            RecordedOperation::InstallSnapshot(LogIndex(2)),
            RecordedOperation::ApplyBatch(vec![LogIndex(3)]),
        ]
    );
    assert_eq!(group.state_machine().applied_index, LogIndex(3));
    assert_eq!(group.fatal_state(), &GroupFatalState::Healthy);
    assert!(matches!(
        report.applied.as_slice(),
        [first, suffix]
            if first.index == LogIndex(1) && first.result == b"first"
                && suffix.index == LogIndex(3) && suffix.result == b"suffix"
    ));
    assert_eq!(
        report.snapshot_events,
        vec![
            SnapshotEvent::StageChunk {
                group_id: 7,
                chunk: staged_snapshot_chunk(&snapshot),
            },
            SnapshotEvent::Apply {
                group_id: 7,
                snapshot,
            },
        ]
    );
    let replies = report
        .peer_messages
        .iter()
        .map(|envelope| &envelope.message)
        .collect::<Vec<_>>();
    assert!(matches!(
        replies.as_slice(),
        [Message::AppendEntriesResponse(first), Message::InstallSnapshotResponse(installed), Message::AppendEntriesResponse(suffix)]
            if first.success && first.match_index == LogIndex(1)
                && installed.success && installed.last_included_index == LogIndex(2)
                && suffix.success && suffix.match_index == LogIndex(3)
    ));
}

#[test]
fn previous_snapshot_boundary_distinguishes_a_noop_from_an_unrestored_prefix() {
    let snapshot = test_snapshot(3);
    let (runtime, outputs) = runtime_batch(
        vec![
            LogEntry::noop(Term(2)),
            LogEntry::application(Term(2), b"first".to_vec()),
        ],
        &snapshot,
    );
    let mut group = RaftGroup::new(7, NodeId(2), runtime, RecordingStateMachine::default());
    assert!(matches!(
        group.apply_raft_outputs(outputs.clone()),
        Err(GroupError::SnapshotRestoreRequired {
            app_applied_index: LogIndex::ZERO,
            snapshot_index: LogIndex(3),
            entry_index: LogIndex(2),
        })
    ));
    assert!(group.state_machine().operations.is_empty());
    assert_eq!(group.fatal_state(), &GroupFatalState::Healthy);

    group
        .apply_raft_batch_outputs(outputs, LogIndex::ZERO)
        .expect("the batch started with no snapshot, so the no-op gap is safe");
    assert_eq!(
        group.state_machine().operations,
        vec![
            RecordedOperation::ApplyBatch(vec![LogIndex(2)]),
            RecordedOperation::InstallSnapshot(LogIndex(3)),
            RecordedOperation::ApplyBatch(vec![LogIndex(4)]),
        ]
    );
    assert_eq!(group.fatal_state(), &GroupFatalState::Healthy);
}
