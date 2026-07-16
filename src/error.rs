use std::fmt::{Display, Formatter};

#[derive(Debug)]
pub enum DbError {
    Io(std::io::Error),
    CorruptedWal(&'static str),
    InvalidCompressionType,
}

impl Display for DbError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            DbError::Io(e) => write!(f, "io error: {e}"),
            DbError::CorruptedWal(msg) => write!(f, "corrupted wal: {msg}"),
            DbError::InvalidCompressionType => write!(f, "invalid compression type"),
        }
    }
}

impl std::error::Error for DbError {}

impl From<std::io::Error> for DbError {
    fn from(value: std::io::Error) -> Self {
        DbError::Io(value)
    }
}