//! Write-ahead log management.
//!
//! This module provides the abstractions for the log file including:
//! - Appending log records and flushing them to disk
//! - Iterating over the log records in reverse order

pub mod iterator;
pub mod lsn;
pub mod manager;

#[doc(inline)]
pub use self::lsn::Lsn;
