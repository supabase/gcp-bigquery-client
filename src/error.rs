//! List of the BigQuery errors supported by this crate.

use reqwest::StatusCode;
use std::{collections::HashMap, fmt};
use tokio::sync::AcquireError;
use tonic::{metadata::errors::InvalidMetadataValue, Status};

/// Typed failures retain the original sources for programmatic inspection.
/// Use the top-level display for logs. Underlying causes can contain credentials,
/// request URLs, SQL or values rejected by BigQuery.
#[allow(clippy::upper_case_acronyms)]
#[derive(thiserror::Error)]
pub enum BQError {
    #[error("Invalid service account key ({:?})", .0.kind())]
    InvalidServiceAccountKey(#[from] std::io::Error),

    #[error("Invalid service account authenticator")]
    InvalidServiceAccountAuthenticator(std::io::Error),

    #[error("Invalid installed flow authenticator")]
    InvalidInstalledFlowAuthenticator(std::io::Error),

    #[error("Invalid installed application default credentials authenticator")]
    InvalidApplicationDefaultCredentialsAuthenticator(std::io::Error),

    #[error("Invalid authorized user authenticator")]
    InvalidAuthorizedUserAuthenticator(std::io::Error),

    #[error("OAuth authentication failed")]
    AuthError(#[from] yup_oauth2::error::AuthError),

    #[error("OAuth authentication failed")]
    YupAuthError(#[from] yup_oauth2::Error),

    #[error("No OAuth access token returned")]
    NoToken,

    #[error("BigQuery HTTP request failed")]
    RequestError(#[from] reqwest::Error),

    /// The server did not return a complete BigQuery error envelope.
    /// A gateway's HTTP status alone cannot establish that a resource is absent.
    #[error("Incomplete BigQuery HTTP error {}", .status.as_u16())]
    InvalidResponse { status: StatusCode },

    #[error("BigQuery HTTP error {}", error.error.code)]
    ResponseError { error: ResponseError },

    #[error("No data available. The result set is positioned before the first or after the last row. Try to call the method next on your result set.")]
    NoDataAvailable,

    #[error("Invalid column index (col_index: {col_index})")]
    InvalidColumnIndex { col_index: usize },

    #[error("Invalid column name")]
    InvalidColumnName { col_name: String },

    #[error("Invalid column type (col_index: {col_index})")]
    InvalidColumnType {
        col_index: usize,
        col_type: String,
        type_requested: String,
    },

    #[error("JSON serialization failed at line {}, column {}", .0.line(), .0.column())]
    SerializationError(#[from] serde_json::Error),

    #[error("BigQuery gRPC transport failed")]
    TonicTransportError(#[from] tonic::transport::Error),

    #[error("Invalid BigQuery gRPC metadata")]
    TonicInvalidMetadataValueError(#[from] InvalidMetadataValue),

    #[error("BigQuery gRPC error ({:?})", .0.code())]
    TonicStatusError(#[from] Status),

    #[error("Failed to acquire semaphore permit")]
    SemaphorePermitError(#[from] AcquireError),

    #[error("Failed to join tokio task")]
    TokioTaskError(#[from] tokio::task::JoinError),

    #[error("Connection pool error")]
    ConnectionPoolError(String),
}

impl fmt::Debug for BQError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

#[derive(Debug, Deserialize)]
pub struct ResponseError {
    pub error: NestedResponseError,
}

#[derive(Deserialize)]
pub struct NestedResponseError {
    pub code: i64,
    pub errors: Vec<HashMap<String, String>>,
    pub message: String,
    #[serde(default)]
    pub status: String,
}

impl fmt::Debug for NestedResponseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NestedResponseError")
            .field("code", &self.code)
            .field("error_count", &self.errors.len())
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::BQError;

    #[test]
    fn diagnostic_formatting_omits_untrusted_values() {
        for error in [
            BQError::from(tonic::Status::invalid_argument("private")),
            BQError::ConnectionPoolError("private".into()),
            BQError::InvalidServiceAccountKey(std::io::Error::other("private")),
            BQError::from(serde_json::from_str::<bool>(r#""private""#).unwrap_err()),
        ] {
            assert!(!format!("{error} {error:?}").contains("private"));
        }
    }
}
