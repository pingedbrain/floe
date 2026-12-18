use arrow_schema::ArrowError;

/// Data errors: the object itself is bad. Retrying will not help.
#[derive(Debug, thiserror::Error)]
pub enum CoreError {
    #[error("gzip: {0}")]
    Gzip(std::io::Error),
    #[error("json: {0}")]
    Json(#[from] serde_json::Error),
    #[error("missing key Records")]
    MissingRecords,
    #[error("invalid record: {0}")]
    InvalidRecord(String),
    #[error("arrow: {0}")]
    Arrow(#[from] ArrowError),
}
