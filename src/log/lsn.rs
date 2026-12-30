use std::fmt;

/// A log sequence number: identifies a record in the log.
///
/// The [`LogManager`](crate::log::manager::LogManager) numbers records from 1
/// in the order they are appended. LSNs are only kept in memory; they are not
/// stored in the log file.
///
/// # Examples
///
/// ```
/// # use rimple::log::Lsn;
/// let lsn = Lsn::new(7);
/// assert_eq!(lsn.get(), 7);
/// assert!(lsn < Lsn::new(8));
/// assert_eq!(lsn.to_string(), "7");
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Lsn(u64);

impl Lsn {
    /// Creates a log sequence number.
    #[must_use]
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Returns the number.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }

    /// Returns the LSN that follows this one.
    pub(crate) const fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

impl fmt::Display for Lsn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}
