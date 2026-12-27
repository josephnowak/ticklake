//! Typed errors. Callers branch on the variant, never on the message.

use std::fmt;

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[non_exhaustive]
pub enum Error {
    /// The request violates the contract: a bad key, range, setting or argument.
    InvalidRequest(String),
    /// The object does not exist.
    NotFound(String),
    /// The name is taken.
    AlreadyExists(String),
    /// A conditional write lost. After a retried request this can hide the caller's own earlier
    /// write (it applied and its response was lost), so protocols read the object back.
    PreconditionFailed(String),
    /// The object store could not complete a request.
    Storage(String),
    /// A mutation failed in a way that does not say whether it applied.
    UnknownOutcome(String),
    /// The store accepted a write that its condition should have refused: concurrent commits would
    /// be lost silently, so nothing is written to such a store.
    ConditionalWritesUnsupported(String),
    /// Every attempt of a commit lost, or failed.
    CommitConflict(String),
    /// What a change was planned on is no longer there: plan it again.
    Outdated(String),
    /// A command or a write carries an older term than one already seen.
    StaleTerm(String),
    /// Nobody answers, or not yet: try again.
    Unavailable(String),
    /// This process was replaced by another one, and may write nothing more.
    Fenced(String),
    /// Another producer writes this key.
    Claimed(String),
    /// The cluster does not let this name do it.
    Forbidden(String),
    /// The key lies in an interval of another node: reload the map and send again.
    Moved { key: String, epoch: u64, owner: String },
}

impl Error {
    pub fn invalid(message: impl Into<String>) -> Self {
        Self::InvalidRequest(message.into())
    }

    /// The stable name of the variant: on the wire and in conformance scenarios.
    pub fn name(&self) -> &'static str {
        match self {
            Self::InvalidRequest(_) => "InvalidRequest",
            Self::NotFound(_) => "NotFound",
            Self::AlreadyExists(_) => "AlreadyExists",
            Self::PreconditionFailed(_) => "PreconditionFailed",
            Self::Storage(_) => "StorageError",
            Self::UnknownOutcome(_) => "UnknownOutcome",
            Self::ConditionalWritesUnsupported(_) => "ConditionalWritesUnsupported",
            Self::CommitConflict(_) => "CommitConflict",
            Self::Outdated(_) => "Outdated",
            Self::StaleTerm(_) => "StaleTerm",
            Self::Unavailable(_) => "Unavailable",
            Self::Fenced(_) => "Fenced",
            Self::Claimed(_) => "Claimed",
            Self::Forbidden(_) => "Forbidden",
            Self::Moved { .. } => "Moved",
        }
    }

    /// Whether the store failed, rather than answered: trying again may help.
    pub fn is_storage(&self) -> bool {
        matches!(self, Self::Storage(_) | Self::UnknownOutcome(_) | Self::ConditionalWritesUnsupported(_))
    }

    /// Whether a conditional write that returned this may have applied, so that only the stored
    /// object can tell.
    pub fn is_ambiguous_write(&self) -> bool {
        matches!(self, Self::PreconditionFailed(_) | Self::UnknownOutcome(_))
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Moved { key, epoch, owner } => {
                write!(f, "Moved: key {key} belongs to {owner} in map epoch {epoch}")
            }
            Self::InvalidRequest(m)
            | Self::NotFound(m)
            | Self::AlreadyExists(m)
            | Self::PreconditionFailed(m)
            | Self::Storage(m)
            | Self::UnknownOutcome(m)
            | Self::ConditionalWritesUnsupported(m)
            | Self::CommitConflict(m)
            | Self::Outdated(m)
            | Self::StaleTerm(m)
            | Self::Unavailable(m)
            | Self::Fenced(m)
            | Self::Claimed(m)
            | Self::Forbidden(m) => write!(f, "{}: {m}", self.name()),
        }
    }
}

impl std::error::Error for Error {}
