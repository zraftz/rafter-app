//! Client admission control during planned maintenance.

use std::{error::Error, fmt};

/// Current client admission and outstanding operation counts.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub struct DrainStatus {
    /// Whether new client reads and writes are refused for maintenance.
    pub draining: bool,
    /// Number of reads currently tracked by the driver or group.
    pub pending_reads: usize,
    /// Number of writes currently tracked by the driver or group.
    pub pending_writes: usize,
}

impl DrainStatus {
    /// Reports the admission state and counts observed together by a driver.
    #[must_use]
    pub const fn new(draining: bool, pending_reads: usize, pending_writes: usize) -> Self {
        Self {
            draining,
            pending_reads,
            pending_writes,
        }
    }

    /// Whether admission is closed and all tracked client work has settled.
    ///
    /// This reports local client work. An unresolved write may still commit,
    /// and the supervisor must establish quorum and leadership separately.
    #[must_use]
    pub const fn is_drained(self) -> bool {
        self.draining && self.pending_reads == 0 && self.pending_writes == 0
    }
}

/// Why a managed driver could not inspect or change client admission.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum DrainError {
    /// This driver does not own the requested group.
    WrongGroup,
    /// Shutdown is terminal for this driver.
    ShuttingDown,
    /// This command sender does not implement maintenance admission control.
    Unsupported,
}

impl fmt::Display for DrainError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::WrongGroup => "drain targets a group this driver does not own",
            Self::ShuttingDown => "the driver has shut down",
            Self::Unsupported => "the driver does not support client admission drain",
        })
    }
}

impl Error for DrainError {}

pub(crate) fn update_admission<G: Eq>(
    expected: &G,
    requested: &G,
    shutting_down: bool,
    draining: &mut bool,
    change: Option<bool>,
) -> Result<(), DrainError> {
    if requested != expected {
        return Err(DrainError::WrongGroup);
    }
    if shutting_down {
        return Err(DrainError::ShuttingDown);
    }
    if let Some(change) = change {
        *draining = change;
    }
    Ok(())
}
