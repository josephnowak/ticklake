use iceberg::{Error as Theirs, ErrorKind};
use ticklake_core::Error;

/// An error of `iceberg-rust` as one of ours. An error that our storage raised inside it comes back
/// as it was, so callers still tell a conflict from a failure.
pub fn ours(error: Theirs) -> Error {
    let mut source = std::error::Error::source(&error);
    while let Some(inner) = source {
        if let Some(own) = inner.downcast_ref::<Error>() {
            return own.clone();
        }
        source = inner.source();
    }
    let message = error.to_string();
    match error.kind() {
        ErrorKind::NamespaceAlreadyExists | ErrorKind::TableAlreadyExists => Error::AlreadyExists(message),
        ErrorKind::NamespaceNotFound | ErrorKind::TableNotFound => Error::NotFound(message),
        ErrorKind::CatalogCommitConflicts => Error::PreconditionFailed(message),
        ErrorKind::DataInvalid | ErrorKind::FeatureUnsupported | ErrorKind::PreconditionFailed => {
            Error::InvalidRequest(message)
        }
        _ => Error::Storage(message),
    }
}

pub(crate) fn theirs(error: Error) -> Theirs {
    let kind = match &error {
        Error::InvalidRequest(_) => ErrorKind::DataInvalid,
        Error::PreconditionFailed(_) | Error::CommitConflict(_) => ErrorKind::CatalogCommitConflicts,
        _ => ErrorKind::Unexpected,
    };
    // Its transactions load the table again and retry on this.
    let retryable = kind == ErrorKind::CatalogCommitConflicts;
    Theirs::new(kind, error.to_string()).with_retryable(retryable).with_source(error)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn our_errors_survive_the_way_through() {
        for error in [Error::NotFound("a".into()), Error::UnknownOutcome("b".into()), Error::invalid("c")] {
            assert_eq!(ours(theirs(error.clone())), error);
            let wrapped = Theirs::new(ErrorKind::Unexpected, "outer").with_source(theirs(error.clone()));
            assert_eq!(ours(wrapped), error);
        }
        assert!(theirs(Error::PreconditionFailed("v2".into())).retryable());
    }
}
