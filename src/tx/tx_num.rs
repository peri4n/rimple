use std::fmt;

/// Identifies a transaction.
///
/// Transactions are numbered from 1 in the order they start. Log records
/// store the number as an unsigned 4-byte integer.
///
/// # Examples
///
/// ```
/// # use rimple::tx::TxNum;
/// let tx_num = TxNum::new(3);
/// assert_eq!(tx_num.get(), 3);
/// assert_eq!(tx_num.to_string(), "3");
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TxNum(u32);

impl TxNum {
    /// Creates a transaction number.
    #[must_use]
    pub const fn new(value: u32) -> Self {
        Self(value)
    }

    /// Returns the number.
    #[must_use]
    pub const fn get(self) -> u32 {
        self.0
    }
}

impl fmt::Display for TxNum {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}
