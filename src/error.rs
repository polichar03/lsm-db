use std::fmt::{Display, Formatter};

#[derive(Debug)]
pub enum DbError {
    InvalidState(&'static str),
}

impl Display for DbError{
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            DbError::InvalidState(msg) => write!(f, "DbError: {}", msg),
        }
    }
}

impl std::error::Error for DbError {}