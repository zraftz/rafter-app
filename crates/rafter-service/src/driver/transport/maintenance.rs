//! Admission and tracked operations while a transport driver drains.

use std::fmt::Debug;

use rafter_app::state_machine::ReplicatedStateMachine;
use rafter_runtime_api::PersistedRaftRuntime;

use crate::{maintenance::update_admission, DrainError, DrainStatus};

use super::state::TransportDriverState;

impl<G, A, R, T, V> TransportDriverState<G, A, R, T, V>
where
    G: Clone + Ord + Debug + Send + Sync + 'static,
    A: ReplicatedStateMachine,
    A::CommandResult: Clone,
    R: PersistedRaftRuntime,
{
    pub(super) fn maintenance(
        &mut self,
        group_id: &G,
        change: Option<bool>,
    ) -> Result<DrainStatus, DrainError> {
        update_admission(
            &self.group_id,
            group_id,
            self.shutting_down,
            &mut self.draining,
            change,
        )?;
        // The group can still hold a proposal after its client abandons the
        // outcome. Count that work too, even though the waiter already ended.
        let (group_reads, group_writes) = self.group.as_ref().map_or((0, 0), |group| {
            let metrics = group.metrics();
            (metrics.reserved_reads, metrics.pending_proposals)
        });
        let reads = self
            .read_waiters
            .values()
            .filter(|waiter| waiter.outcome.is_none())
            .count();
        let writes = self
            .write_waiters
            .values()
            .filter(|waiter| waiter.outcome.is_none())
            .count();
        Ok(DrainStatus::new(
            self.draining,
            reads.max(group_reads),
            writes.max(group_writes),
        ))
    }
}
