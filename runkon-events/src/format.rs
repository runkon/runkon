//! A format: a pair of an [`EventWriter`] and an [`EventReader`].

use crate::error::EventError;
use crate::model::StampedEvent;

/// The most bytes one event takes as written, its line ending included.
pub const EVENT_MAX_BYTES: usize = 4096;

/// Writes events in one format.
pub trait EventWriter {
    /// Writes `event`, whole, or not at all.
    fn write(&self, event: &StampedEvent) -> Result<(), EventError>;
}

/// Reads events in one format.
pub trait EventReader {
    /// The events in `bytes`, in order. An unfinished last event is left for the next call:
    /// `consumed` says how far it read.
    fn read(&self, bytes: &[u8]) -> ReadEvents;
}

/// What one [`EventReader::read`] found.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReadEvents {
    /// The events read, in order.
    pub events: Vec<StampedEvent>,
    /// The events left out, in order, each with the reason.
    pub rejected: Vec<RejectedEvent>,
    /// How many bytes of the input were read. The next call starts there.
    pub consumed: usize,
}

/// An event a reader left out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RejectedEvent {
    /// Where the event starts in the bytes given to [`EventReader::read`].
    pub at_byte: usize,
    /// Why it was left out.
    pub reason: RejectReason,
}

/// Why a reader left an event out.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RejectReason {
    /// It isn't an event of the format.
    Malformed {
        /// What is wrong with it.
        detail: String,
    },
    /// It is over [`EVENT_MAX_BYTES`].
    TooLarge {
        /// Its size, or as much of it as the reader has seen.
        bytes: usize,
    },
}
