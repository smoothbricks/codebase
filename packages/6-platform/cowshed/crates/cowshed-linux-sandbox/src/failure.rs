//! What a launch could not do: the operation, what it was done to, and the kernel's reason.

use std::fmt;
use std::io;

/// One structured launcher system-call failure.
#[derive(Debug)]
pub struct Failure {
    operation: &'static str,
    subject: String,
    cause: io::Error,
}

impl Failure {
    /// Construct a failure carrying the failed operation, subject, and underlying I/O cause.
    pub fn new(operation: &'static str, subject: impl fmt::Display, cause: io::Error) -> Self {
        Self {
            operation,
            subject: subject.to_string(),
            cause,
        }
    }

    /// The failure of the system call that just returned an error to this thread.
    pub fn last(operation: &'static str, subject: impl fmt::Display) -> Self {
        Self::new(operation, subject, io::Error::last_os_error())
    }
}

impl fmt::Display for Failure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "cannot {} {}: {}",
            self.operation, self.subject, self.cause
        )
    }
}

impl std::error::Error for Failure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.cause)
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;

    use super::*;

    #[test]
    fn failure_formats_operation_subject_and_preserves_source() {
        let failure = Failure::new(
            "open",
            "/etc/hosts",
            io::Error::new(io::ErrorKind::PermissionDenied, "permission denied"),
        );
        let text = failure.to_string();
        assert!(text.contains("cannot open /etc/hosts:"), "{text}");
        assert!(failure.source().is_some());
    }
}
