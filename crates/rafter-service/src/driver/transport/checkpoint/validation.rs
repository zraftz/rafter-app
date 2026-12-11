//! What makes one record readable.
//!
//! Every clause holds by construction for a record a driver wrote, so each
//! failure means the durable state was damaged, truncated, or belongs to another
//! replica — and each one lowers a retirement record in the dangerous direction
//! if it is absorbed instead of refused. Nothing here reads driver state.

#![allow(
    clippy::wildcard_imports,
    reason = "the driver is one state machine deliberately split across focused files, each opening the shared driver namespace"
)]

use super::*;

impl<G> PeerControlPlaneCheckpoint<G> {
    /// Validates the record before it can influence the retirement floor.
    ///
    /// Check the group first, then the contradiction marker, then retirement.
    /// A marker requires a current observation and cannot predate it: the
    /// observation freezes when the driver records the contradiction.
    ///
    /// The high-water mark and current observation must appear together. A mark
    /// without an observation would treat every covered identity as retired.
    /// An observation without a mark could bring retired identities back.
    /// The mark must also cover every live replica in the observation.
    pub(super) fn validate(&self, group: &G) -> Result<(), ControlPlaneCheckpointError>
    where
        G: Ord,
    {
        if &self.group != group {
            return Err(ControlPlaneCheckpointError::ForeignGroup);
        }
        if let Some(contradicted_at) = self.contradicted_at {
            let Some(current) = self.current_committed.as_ref() else {
                return Err(ControlPlaneCheckpointError::ContradictionWithoutCurrentState);
            };
            if contradicted_at < current.through {
                return Err(
                    ControlPlaneCheckpointError::ContradictionBeneathCurrentState {
                        contradicted_at,
                        through: current.through,
                    },
                );
            }
        }
        self.validate_retirement_state()
    }

    fn validate_retirement_state(&self) -> Result<(), ControlPlaneCheckpointError> {
        // An observation raises the mark and assigns current state together.
        let (current, mark) = match (&self.current_committed, self.committed_id_high_water) {
            (Some(current), Some(mark)) => (current, mark),
            (None, None) => return Ok(()),
            (None, Some(_)) => {
                return Err(ControlPlaneCheckpointError::RetirementWithoutCurrentState);
            }
            (Some(_), None) => {
                return Err(ControlPlaneCheckpointError::CurrentStateWithoutRetirement);
            }
        };

        for &node_id in &current.membership {
            if node_id > mark {
                return Err(ControlPlaneCheckpointError::LiveMemberAboveMark { node_id, mark });
            }
        }
        Ok(())
    }
}
