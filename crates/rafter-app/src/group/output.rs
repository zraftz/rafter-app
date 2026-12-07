//! Runtime output translation into one step report.
//!
//! Every output a runtime step released becomes exactly one reported fact or
//! one deliberate silence, ordered so that a step failing partway still owes
//! its membership delta rather than losing it. Nothing here delivers or
//! retries: routing the collected messages and chunks is the caller's work.

use super::apply::ApplySnapshotFloor;
use super::{
    ApplyEntry, Debug, GrantedReadIndex, GroupResult, GroupStepReport, LeadershipTransferEvent,
    LocalProposalId, LogIndex, Message, NodeId, PeerEnvelope, PersistedRaftRuntime, ProposalEvent,
    RaftGroup, RaftOutput, RaftSnapshot, ReadId, ReplicatedStateMachine, SnapshotEvent,
    StepReportOptions, StepReportResult, Term,
};

impl<G, A, R> RaftGroup<G, A, R>
where
    G: Clone + Ord + Debug + Send + Sync + 'static,
    A: ReplicatedStateMachine,
    A::CommandResult: Clone,
    R: PersistedRaftRuntime,
{
    /// Applies the outputs one runtime step released.
    ///
    /// Separate from [`RaftGroup::apply_raft_outputs`] only in that it carries
    /// whether the step that produced these outputs was a membership *request*,
    /// which is the one thing an unaddressed `RejectProposal` needs to be
    /// readable.
    pub(super) fn apply_stepped_outputs(
        &mut self,
        outputs: Vec<RaftOutput>,
        membership_request: bool,
        options: StepReportOptions,
    ) -> StepReportResult<G, A, R> {
        self.apply_outputs(outputs, membership_request, options, None)
    }

    /// Queues configuration history before applying any fallible outputs.
    /// Membership changes and completed proposal events must survive a failed
    /// report.
    pub(super) fn apply_outputs(
        &mut self,
        outputs: Vec<RaftOutput>,
        membership_request: bool,
        options: StepReportOptions,
        previous_snapshot_index: Option<LogIndex>,
    ) -> StepReportResult<G, A, R> {
        let mut report = GroupStepReport::new(self.group_id.clone());
        report.proposal_events = self.drain_proposal_events();
        self.queue_committed_configurations(&outputs);
        let applied = self.apply_ordered_outputs(
            outputs,
            membership_request,
            previous_snapshot_index,
            &mut report,
        );
        if let Err(error) = applied {
            self.deferred_proposal_events.0 = report.proposal_events;
            return Err(error);
        }
        self.record_membership_changes(&mut report);
        if options.include_metrics {
            report.metrics = Some(self.metrics());
        }
        Ok(report)
    }

    fn apply_ordered_outputs(
        &mut self,
        outputs: Vec<RaftOutput>,
        membership_request: bool,
        previous_snapshot_index: Option<LogIndex>,
        report: &mut GroupStepReport<G, A::CommandResult>,
    ) -> GroupResult<A, R, ()> {
        let mut apply_entries = Vec::new();
        for output in outputs {
            self.record_raft_output(
                output,
                membership_request,
                previous_snapshot_index,
                &mut apply_entries,
                report,
            )?;
        }

        let snapshot_floor = ApplySnapshotFloor::Required(self.raft.snapshot_index());
        self.apply_entries(apply_entries, snapshot_floor, report)?;
        self.complete_ready_reads(report)
    }

    pub(super) fn snapshot_floor_before_install(
        &self,
        entry_index: LogIndex,
        incoming: LogIndex,
        previous_snapshot_index: Option<LogIndex>,
    ) -> ApplySnapshotFloor {
        let installed = self.raft.snapshot_index();
        if incoming != installed || entry_index >= installed {
            return ApplySnapshotFloor::Required(installed);
        }
        match previous_snapshot_index {
            Some(previous) => ApplySnapshotFloor::Required(previous.min(installed)),
            None => ApplySnapshotFloor::BeforeInstall(installed),
        }
    }

    /// Records a quorum-confirmed read index and resolves its application floor.
    ///
    /// The floor is derived once, here, rather than on every later step for
    /// every pending read: that keeps the read table's per-step cost unchanged,
    /// and it makes the floor a fixed property of the barrier, so a caller
    /// polling toward [`crate::read::ReadEvent::FreshnessUnavailable`] sees a
    /// stable target that a later commit or compaction cannot move. It is
    /// computed before the pending entry is borrowed mutably.
    fn record_granted_read_index(&mut self, read_id: ReadId, read_index: LogIndex) {
        let application_floor = self.raft.committed_application_index_through(read_index);
        if let Some(pending) = self.pending_reads.get_mut(&read_id) {
            pending.granted = Some(GrantedReadIndex {
                read_index,
                application_floor,
            });
        }
    }

    #[allow(
        clippy::match_same_arms,
        reason = "an unaddressed rejection and an already-queued configuration are \
                  different facts that happen to need nothing here; merging them \
                  would hide which output each comment is about"
    )]
    pub(super) fn record_raft_output(
        &mut self,
        output: RaftOutput,
        membership_request: bool,
        previous_snapshot_index: Option<LogIndex>,
        apply_entries: &mut Vec<ApplyEntry<A::Command>>,
        report: &mut GroupStepReport<G, A::CommandResult>,
    ) -> GroupResult<A, R, ()> {
        match output {
            RaftOutput::Send { to, message } => {
                self.record_peer_message(to, message, report);
            }
            RaftOutput::LocalProposalAppended {
                proposal_id,
                index,
                term,
            } => self.record_appended_proposal(proposal_id, index, term, report),
            RaftOutput::LocalProposalDropped {
                proposal_id,
                index,
                term,
                reason,
            } => {
                self.record_unknown_proposal_outcome(proposal_id, index, term, reason, report);
            }
            RaftOutput::RejectProposal {
                proposal_id: Some(proposal_id),
                reason,
            } => {
                if self.pending_proposals.remove(&proposal_id).is_some() {
                    report.proposal_events.push(ProposalEvent::Rejected {
                        local_proposal_id: proposal_id,
                        reason,
                        leader_hint: self.raft.leader_hint(),
                    });
                }
            }
            RaftOutput::RejectProposal {
                proposal_id: None,
                reason,
            } if membership_request => {
                self.record_membership_rejection(reason, report);
            }
            RaftOutput::RejectProposal {
                proposal_id: None, ..
            } => {}
            RaftOutput::LeadershipTransferRejected { target, reason } => {
                report
                    .leadership_transfer_events
                    .push(LeadershipTransferEvent::Rejected {
                        target,
                        reason,
                        leader_hint: self.raft.leader_hint(),
                    });
            }
            RaftOutput::Apply {
                index,
                term,
                payload,
                local_proposal_id,
            } => {
                apply_entries.push(self.decode_apply_output(
                    index,
                    term,
                    &payload,
                    local_proposal_id,
                )?);
            }
            RaftOutput::ReadIndexGranted {
                read_id,
                read_index,
            } => self.record_granted_read_index(read_id, read_index),
            RaftOutput::ReadIndexRejected { read_id, reason } => {
                self.record_rejected_read(read_id, reason, report);
            }
            RaftOutput::ReadIndexCanceled { read_id, reason } => {
                self.record_canceled_read(read_id, reason, report);
            }
            RaftOutput::ApplySnapshot { snapshot } => {
                self.record_snapshot_output(
                    snapshot,
                    previous_snapshot_index,
                    apply_entries,
                    report,
                )?;
            }
            RaftOutput::StageSnapshotChunk { chunk } => {
                report.snapshot_events.push(SnapshotEvent::StageChunk {
                    group_id: self.group_id.clone(),
                    chunk,
                });
            }
            RaftOutput::SendSnapshotChunk { to, chunk } => {
                report.snapshot_events.push(SnapshotEvent::SendChunk {
                    group_id: self.group_id.clone(),
                    to,
                    chunk,
                });
            }
            // Already queued, by the infallible pre-pass `apply_outputs` runs
            // over the whole vector before this loop starts. Queueing it here
            // instead made the fact conditional on every earlier output having
            // been handled successfully, which an undecodable `Apply` at a lower
            // index is exactly what prevents. See `apply_outputs`.
            RaftOutput::ConfigurationCommitted { .. } => {}
        }
        Ok(())
    }

    fn record_snapshot_output(
        &mut self,
        snapshot: RaftSnapshot,
        previous_snapshot_index: Option<LogIndex>,
        apply_entries: &mut Vec<ApplyEntry<A::Command>>,
        report: &mut GroupStepReport<G, A::CommandResult>,
    ) -> GroupResult<A, R, ()> {
        self.validate_snapshot_output(&snapshot)?;
        let snapshot_floor = apply_entries.last().map_or(
            ApplySnapshotFloor::Required(self.raft.snapshot_index()),
            |entry| {
                self.snapshot_floor_before_install(
                    entry.index,
                    snapshot.metadata.last_included_index,
                    previous_snapshot_index,
                )
            },
        );
        self.apply_entries(std::mem::take(apply_entries), snapshot_floor, report)?;
        self.apply_snapshot_output(snapshot, report)
    }

    /// Records a local append, but only for a proposal this group is tracking.
    ///
    /// The runtime reports every tracked append it made, and a group adopted
    /// over a live runtime can be handed one for a proposal an earlier
    /// incarnation submitted. Reporting that would resolve a waiter this group
    /// never created.
    fn record_appended_proposal(
        &self,
        proposal_id: LocalProposalId,
        index: LogIndex,
        term: Term,
        report: &mut GroupStepReport<G, A::CommandResult>,
    ) {
        if self.pending_proposals.contains_key(&proposal_id) {
            report.proposal_events.push(ProposalEvent::Appended {
                local_proposal_id: proposal_id,
                index,
                term,
            });
        }
    }

    pub(super) fn record_peer_message(
        &self,
        to: NodeId,
        message: Message,
        report: &mut GroupStepReport<G, A::CommandResult>,
    ) {
        report.peer_messages.push(PeerEnvelope {
            group_id: self.group_id.clone(),
            from: self.node_id,
            to,
            message,
        });
    }
}
