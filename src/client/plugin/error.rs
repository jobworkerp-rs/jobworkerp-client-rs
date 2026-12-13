use crate::error::ClientError;
use std::collections::HashMap;
use thiserror::Error;

/// `google.rpc.ErrorInfo.domain` of the errors `PluginService` attaches a reason to.
pub const PLUGIN_INSTALL_ERROR_DOMAIN: &str = "jobworkerp.plugin_install";

/// What uses a runner that an uninstall without `force` refused to remove.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct PluginUsage {
    /// Up to the first 20 worker names
    pub workers: Vec<String>,
    /// Up to the first 20 function set names
    pub function_sets: Vec<String>,
    pub worker_count: Option<u64>,
    pub function_set_count: Option<u64>,
}

/// Reason of a `PluginService` error (`google.rpc.ErrorInfo.reason`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum PluginInstallErrorReason {
    InvalidHeader,
    SizeMismatch,
    Sha256Mismatch,
    NotV2Plugin,
    ArchMismatch,
    UnexpectedMessage,
    Disabled,
    Scalable,
    RunnerNameTaken,
    RunnerNameChanged,
    AmbiguousRunner,
    InUse(PluginUsage),
    LoadFailed,
    NoSpace,
    TooLarge,
    ReceiveStalled,
    PluginNotFound,
    /// A reason added by a newer server
    Unknown(String),
}

#[derive(Debug, Error)]
#[non_exhaustive]
pub enum PluginServiceError {
    #[error("{reason} ({code:?}): {message}")]
    Rejected {
        code: tonic::Code,
        reason: PluginInstallErrorReason,
        message: String,
    },
    #[error("PluginService is not available (jobworkerp 0.27.0 or later is required): {0}")]
    Unsupported(String),
    #[error("cannot read the plugin file: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid input: {0}")]
    InvalidInput(String),
    #[error("{error}")]
    Client {
        code: tonic::Code,
        #[source]
        error: ClientError,
    },
}

impl PluginUsage {
    // Best effort: an unreadable entry must not hide the error it describes.
    fn from_metadata(metadata: &HashMap<String, String>) -> Self {
        let names = |key: &str| {
            metadata
                .get(key)
                .and_then(|v| serde_json::from_str::<Vec<String>>(v).ok())
                .unwrap_or_default()
        };
        let count = |key: &str| metadata.get(key).and_then(|v| v.parse::<u64>().ok());
        Self {
            workers: names("workers"),
            function_sets: names("function_sets"),
            worker_count: count("worker_count"),
            function_set_count: count("function_set_count"),
        }
    }
}

impl PluginInstallErrorReason {
    fn from_error_info(reason: &str, metadata: &HashMap<String, String>) -> Self {
        match reason {
            "INVALID_HEADER" => Self::InvalidHeader,
            "SIZE_MISMATCH" => Self::SizeMismatch,
            "SHA256_MISMATCH" => Self::Sha256Mismatch,
            "NOT_V2_PLUGIN" => Self::NotV2Plugin,
            "ARCH_MISMATCH" => Self::ArchMismatch,
            "UNEXPECTED_MESSAGE" => Self::UnexpectedMessage,
            "DISABLED" => Self::Disabled,
            "SCALABLE" => Self::Scalable,
            "RUNNER_NAME_TAKEN" => Self::RunnerNameTaken,
            "RUNNER_NAME_CHANGED" => Self::RunnerNameChanged,
            "AMBIGUOUS_RUNNER" => Self::AmbiguousRunner,
            "IN_USE" => Self::InUse(PluginUsage::from_metadata(metadata)),
            "LOAD_FAILED" => Self::LoadFailed,
            "NO_SPACE" => Self::NoSpace,
            "TOO_LARGE" => Self::TooLarge,
            "RECEIVE_STALLED" => Self::ReceiveStalled,
            "PLUGIN_NOT_FOUND" => Self::PluginNotFound,
            other => Self::Unknown(other.to_string()),
        }
    }

    /// The reason as the server spells it.
    #[must_use]
    pub fn as_str(&self) -> &str {
        match self {
            Self::InvalidHeader => "INVALID_HEADER",
            Self::SizeMismatch => "SIZE_MISMATCH",
            Self::Sha256Mismatch => "SHA256_MISMATCH",
            Self::NotV2Plugin => "NOT_V2_PLUGIN",
            Self::ArchMismatch => "ARCH_MISMATCH",
            Self::UnexpectedMessage => "UNEXPECTED_MESSAGE",
            Self::Disabled => "DISABLED",
            Self::Scalable => "SCALABLE",
            Self::RunnerNameTaken => "RUNNER_NAME_TAKEN",
            Self::RunnerNameChanged => "RUNNER_NAME_CHANGED",
            Self::AmbiguousRunner => "AMBIGUOUS_RUNNER",
            Self::InUse(_) => "IN_USE",
            Self::LoadFailed => "LOAD_FAILED",
            Self::NoSpace => "NO_SPACE",
            Self::TooLarge => "TOO_LARGE",
            Self::ReceiveStalled => "RECEIVE_STALLED",
            Self::PluginNotFound => "PLUGIN_NOT_FOUND",
            Self::Unknown(reason) => reason,
        }
    }
}

impl std::fmt::Display for PluginInstallErrorReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl PluginServiceError {
    #[must_use]
    pub fn from_status(status: tonic::Status) -> Self {
        use tonic_types::StatusExt;

        let code = status.code();
        if let Some(info) = status
            .get_details_error_info()
            .filter(|info| info.domain == PLUGIN_INSTALL_ERROR_DOMAIN)
        {
            return Self::Rejected {
                code,
                reason: PluginInstallErrorReason::from_error_info(&info.reason, &info.metadata),
                message: status.message().to_string(),
            };
        }
        if code == tonic::Code::Unimplemented {
            return Self::Unsupported(status.message().to_string());
        }
        Self::Client {
            code,
            error: ClientError::from_tonic_status(status),
        }
    }

    /// gRPC status code, when the error came from the server.
    #[must_use]
    pub const fn code(&self) -> Option<tonic::Code> {
        match self {
            Self::Rejected { code, .. } | Self::Client { code, .. } => Some(*code),
            Self::Unsupported(_) => Some(tonic::Code::Unimplemented),
            Self::Io(_) | Self::InvalidInput(_) => None,
        }
    }

    /// Whether the server may still have carried out the call, as it was cut
    /// off without an answer (expired, cancelled or disconnected). The server
    /// finishes an install it has received even after the client is gone, so
    /// this is not a failure: check the installed list, or resend.
    #[must_use]
    pub const fn outcome_may_have_completed(&self) -> bool {
        matches!(
            self,
            Self::Client {
                code: tonic::Code::DeadlineExceeded
                    | tonic::Code::Cancelled
                    | tonic::Code::Unavailable
                    | tonic::Code::Unknown,
                ..
            }
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tonic_types::{ErrorDetails, StatusExt};

    fn status_with_reason(
        code: tonic::Code,
        reason: &str,
        domain: &str,
        metadata: HashMap<String, String>,
    ) -> tonic::Status {
        tonic::Status::with_error_details(
            code,
            "server message",
            ErrorDetails::with_error_info(reason, domain, metadata),
        )
    }

    fn rejected(code: tonic::Code, reason: &str) -> PluginServiceError {
        PluginServiceError::from_status(status_with_reason(
            code,
            reason,
            PLUGIN_INSTALL_ERROR_DOMAIN,
            HashMap::new(),
        ))
    }

    #[test]
    fn every_documented_reason_maps_to_its_variant() {
        use PluginInstallErrorReason as R;
        use tonic::Code as C;
        let cases = [
            (C::InvalidArgument, "INVALID_HEADER", R::InvalidHeader),
            (C::InvalidArgument, "SIZE_MISMATCH", R::SizeMismatch),
            (C::InvalidArgument, "SHA256_MISMATCH", R::Sha256Mismatch),
            (C::InvalidArgument, "NOT_V2_PLUGIN", R::NotV2Plugin),
            (C::InvalidArgument, "ARCH_MISMATCH", R::ArchMismatch),
            (
                C::InvalidArgument,
                "UNEXPECTED_MESSAGE",
                R::UnexpectedMessage,
            ),
            (C::FailedPrecondition, "DISABLED", R::Disabled),
            (C::FailedPrecondition, "SCALABLE", R::Scalable),
            (
                C::FailedPrecondition,
                "RUNNER_NAME_TAKEN",
                R::RunnerNameTaken,
            ),
            (
                C::FailedPrecondition,
                "RUNNER_NAME_CHANGED",
                R::RunnerNameChanged,
            ),
            (
                C::FailedPrecondition,
                "AMBIGUOUS_RUNNER",
                R::AmbiguousRunner,
            ),
            (
                C::FailedPrecondition,
                "IN_USE",
                R::InUse(PluginUsage::default()),
            ),
            (C::FailedPrecondition, "LOAD_FAILED", R::LoadFailed),
            (C::ResourceExhausted, "NO_SPACE", R::NoSpace),
            (C::ResourceExhausted, "TOO_LARGE", R::TooLarge),
            (C::DeadlineExceeded, "RECEIVE_STALLED", R::ReceiveStalled),
            (C::NotFound, "PLUGIN_NOT_FOUND", R::PluginNotFound),
        ];
        for (code, wire, expected) in cases {
            match rejected(code, wire) {
                PluginServiceError::Rejected {
                    code: got_code,
                    reason,
                    message,
                } => {
                    assert_eq!(got_code, code, "{wire}");
                    assert_eq!(reason, expected, "{wire}");
                    assert_eq!(reason.to_string(), wire);
                    assert_eq!(message, "server message");
                }
                other => panic!("{wire}: unexpected {other:?}"),
            }
        }
    }

    #[test]
    fn in_use_reads_names_and_counts_from_metadata() {
        let metadata = HashMap::from([
            ("workers".to_string(), r#"["w1","w2"]"#.to_string()),
            ("function_sets".to_string(), r#"["fs1"]"#.to_string()),
            ("worker_count".to_string(), "25".to_string()),
            ("function_set_count".to_string(), "1".to_string()),
        ]);
        let err = PluginServiceError::from_status(status_with_reason(
            tonic::Code::FailedPrecondition,
            "IN_USE",
            PLUGIN_INSTALL_ERROR_DOMAIN,
            metadata,
        ));
        let PluginServiceError::Rejected {
            reason: PluginInstallErrorReason::InUse(usage),
            ..
        } = err
        else {
            panic!("unexpected {err:?}");
        };
        assert_eq!(
            usage,
            PluginUsage {
                workers: vec!["w1".to_string(), "w2".to_string()],
                function_sets: vec!["fs1".to_string()],
                worker_count: Some(25),
                function_set_count: Some(1),
            }
        );
    }

    #[test]
    fn in_use_tolerates_missing_and_malformed_metadata() {
        let metadata = HashMap::from([
            ("workers".to_string(), "not json".to_string()),
            ("worker_count".to_string(), "many".to_string()),
            ("function_set_count".to_string(), "3".to_string()),
        ]);
        let err = PluginServiceError::from_status(status_with_reason(
            tonic::Code::FailedPrecondition,
            "IN_USE",
            PLUGIN_INSTALL_ERROR_DOMAIN,
            metadata,
        ));
        let PluginServiceError::Rejected {
            reason: PluginInstallErrorReason::InUse(usage),
            ..
        } = err
        else {
            panic!("unexpected {err:?}");
        };
        assert_eq!(
            usage,
            PluginUsage {
                workers: vec![],
                function_sets: vec![],
                worker_count: None,
                function_set_count: Some(3),
            }
        );
    }

    #[test]
    fn unknown_reason_is_kept_verbatim() {
        let err = rejected(tonic::Code::FailedPrecondition, "SOMETHING_NEW");
        let PluginServiceError::Rejected { reason, .. } = err else {
            panic!("unexpected {err:?}");
        };
        assert_eq!(
            reason,
            PluginInstallErrorReason::Unknown("SOMETHING_NEW".to_string())
        );
        assert_eq!(reason.to_string(), "SOMETHING_NEW");
    }

    #[test]
    fn other_domain_falls_back_to_client_error() {
        let err = PluginServiceError::from_status(status_with_reason(
            tonic::Code::FailedPrecondition,
            "DISABLED",
            "example.other",
            HashMap::new(),
        ));
        assert!(
            matches!(
                err,
                PluginServiceError::Client {
                    code: tonic::Code::FailedPrecondition,
                    error: ClientError::RuntimeError(_),
                }
            ),
            "unexpected {err:?}"
        );
    }

    #[test]
    fn status_without_error_info_falls_back_to_client_error() {
        let err = PluginServiceError::from_status(tonic::Status::unauthenticated("no token"));
        assert_eq!(err.code(), Some(tonic::Code::Unauthenticated));
        assert!(matches!(err, PluginServiceError::Client { .. }));
        assert!(err.to_string().contains("no token"));
    }

    #[test]
    fn unimplemented_means_an_older_server() {
        let err = PluginServiceError::from_status(tonic::Status::unimplemented("unknown service"));
        assert!(matches!(err, PluginServiceError::Unsupported(_)));
        assert_eq!(err.code(), Some(tonic::Code::Unimplemented));
    }

    #[test]
    fn local_errors_have_no_status_code() {
        assert_eq!(
            PluginServiceError::InvalidInput("empty".to_string()).code(),
            None
        );
        assert_eq!(
            PluginServiceError::Io(std::io::Error::other("boom")).code(),
            None
        );
    }

    #[test]
    fn a_call_cut_off_without_an_answer_may_have_completed() {
        let expired = PluginServiceError::from_status(tonic::Status::deadline_exceeded("late"));
        let cancelled = PluginServiceError::from_status(tonic::Status::cancelled("gone"));
        let disconnected = PluginServiceError::from_status(tonic::Status::unavailable("reset"));
        let broken = PluginServiceError::from_status(tonic::Status::unknown("h2 error"));
        assert!(disconnected.outcome_may_have_completed());
        assert!(broken.outcome_may_have_completed());
        assert!(
            !PluginServiceError::from_status(tonic::Status::internal("db"))
                .outcome_may_have_completed()
        );
        let stalled = rejected(tonic::Code::DeadlineExceeded, "RECEIVE_STALLED");
        let refused = rejected(tonic::Code::FailedPrecondition, "LOAD_FAILED");
        assert!(expired.outcome_may_have_completed());
        assert!(cancelled.outcome_may_have_completed());
        assert!(!stalled.outcome_may_have_completed());
        assert!(!refused.outcome_may_have_completed());
        assert!(!PluginServiceError::InvalidInput("x".to_string()).outcome_may_have_completed());
    }
}
