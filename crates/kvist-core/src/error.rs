use serde::{Deserialize, Serialize};
use thiserror::Error;

pub type Result<T> = std::result::Result<T, KvistError>;

/// Why SQL failed, in the parts that PostgreSQL sends.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PgError {
    /// The SQLSTATE. `None` if the error is not from the database.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
}

impl std::fmt::Display for PgError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)?;
        if let Some(detail) = &self.detail {
            write!(f, " ({detail})")?;
        }
        if let Some(hint) = &self.hint {
            write!(f, " — hint: {hint}")?;
        }
        Ok(())
    }
}

impl From<String> for PgError {
    fn from(message: String) -> Self {
        Self {
            message,
            ..Self::default()
        }
    }
}

impl From<PgError> for String {
    fn from(e: PgError) -> Self {
        e.to_string()
    }
}

#[derive(Debug, Error)]
pub enum KvistError {
    #[error("invalid input: {0}")]
    InvalidInput(String),

    #[error("not found: {0}")]
    NotFound(String),

    #[error("already exists: {0}")]
    AlreadyExists(String),

    #[error("conflict: {0}")]
    Conflict(String),

    #[error("storage error: {0}")]
    Storage(String),

    #[error("postgres runtime error: {0}")]
    Runtime(String),

    #[error("postgres query error: {0}")]
    Postgres(String),

    /// SQL that someone asked to run, and that the database refused.
    #[error("postgres query error: {0}")]
    Sql(Box<PgError>),

    /// SQL that only turned out to be a write when it ran.
    #[error("postgres query error: {0}")]
    ReadOnly(Box<PgError>),

    #[error("proxy error: {0}")]
    Proxy(String),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
}
