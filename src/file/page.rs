use anyhow::Error;

/// A page represents a fixed-size page of bytes that can be read from or written to disk.
///
/// Pages provide methods to store and retrieve various data types in a binary format
/// suitable for persistence. All multi-byte values use big-endian byte ordering.
///
/// # Data Format
///
/// - **Integers**: Stored as 32-bit big-endian values
/// - **`usize` values**: Stored as unsigned 32-bit big-endian values, restricted
///   to `0..=u32::MAX`.
///   Positions and lengths within the page ([`get_offset`](Page::get_offset))
///   are additionally restricted to the page size
/// - **Byte arrays**: Stored with a 4-byte big-endian length prefix followed by the data
/// - **Strings**: Stored as byte arrays with UTF-8 encoding
///
/// Values have no type tags or alignment. They are written at the given offset,
/// and the caller must remember where each value is and what type it has.
///
/// ## Integer (`i32`)
///
/// Four bytes, most significant byte first (big-endian).
///
/// `set_i32(offset, 0x0102_0304)`:
///
/// ```text
///        offset
///        │
///        ▼
/// ┌─────┬──────┬──────┬──────┬──────┬─────┐
/// │ ... │ 0x01 │ 0x02 │ 0x03 │ 0x04 │ ... │
/// └─────┴──────┴──────┴──────┴──────┴─────┘
///        ╰── 4 bytes, big-endian ──╯
/// ```
///
/// A negative number is stored in two's complement, e.g. `-2` → `FF FF FF FE`.
///
/// ## Byte array (`&[u8]`)
///
/// A 4-byte big-endian `i32` length prefix `n`, followed by the `n` data bytes.
/// The whole value takes `4 + n` bytes.
///
/// `set_bytes(offset, &[0xDE, 0xAD, 0xBE])`:
///
/// ```text
///        offset                      offset + 4
///        │                           │
///        ▼                           ▼
/// ┌─────┬──────┬──────┬──────┬──────┬──────┬──────┬──────┬─────┐
/// │ ... │ 0x00 │ 0x00 │ 0x00 │ 0x03 │ 0xDE │ 0xAD │ 0xBE │ ... │
/// └─────┴──────┴──────┴──────┴──────┴──────┴──────┴──────┴─────┘
///        ╰───── length n = 3 ──────╯ ╰── n data bytes ──╯
/// ```
///
/// An empty slice is stored as just the length prefix `00 00 00 00`.
///
/// ## String (`&str`)
///
/// Stored exactly like a byte array, using the string's UTF-8 bytes. The
/// length prefix counts **bytes**, not characters.
///
/// `set_string(offset, "hé")` (`é` is two bytes in UTF-8, `0xC3 0xA9`):
///
/// ```text
///        offset                      offset + 4
///        │                           │
///        ▼                           ▼
/// ┌─────┬──────┬──────┬──────┬──────┬──────┬──────┬──────┬─────┐
/// │ ... │ 0x00 │ 0x00 │ 0x00 │ 0x03 │ 0x68 │ 0xC3 │ 0xA9 │ ... │
/// └─────┴──────┴──────┴──────┴──────┴──────┴──────┴──────┴─────┘
///        ╰───── length n = 3 ──────╯ ╰─'h'╯ ╰─── 'é' ───╯
/// ```
///
/// ## Example: several values in one page
///
/// ```text
/// set_i32(0, 7); set_string(4, "ab"); set_i32(10, -1);
///
///  0             4             8       10            14
///  │             │             │       │             │
///  ▼             ▼             ▼       ▼             ▼
/// ┌─────────────┬─────────────┬───────┬─────────────┬─────┐
/// │ 00 00 00 07 │ 00 00 00 02 │ 61 62 │ FF FF FF FF │ ... │
/// └─────────────┴─────────────┴───────┴─────────────┴─────┘
///  ╰── int 7 ──╯ ╰─── string "ab" ───╯ ╰─ int -1 ──╯
/// ```
///
/// # TODO
/// - Add support for other primitive types (e.g. i64, f32, f64, dates, etc.)
/// - Add support for null-terminated strings
///
/// # Examples
///
/// ```
/// # use rimple::file::Page;
/// let mut page = Page::with_size(1024);
/// page.set_string(0, "hello").unwrap();
/// assert_eq!(page.get_string(0).unwrap(), "hello");
/// ```
/// The largest value [`Page::set_usize`] can store: it is stored as a `u32`.
const MAX_STORED_USIZE: usize = u32::MAX as usize;

/// Size in bytes of a 4-byte field: `i32` and `usize` values, positions and
/// the length prefix of byte arrays and strings.
pub(crate) const FIELD_SIZE: usize = std::mem::size_of::<u32>();

#[derive(Debug)]
pub struct Page {
    content: Vec<u8>,
}

/// Errors that can occur during page operations.
#[derive(thiserror::Error, Debug)]
pub enum PageError {
    /// Attempted to access data outside the bounds of the page.
    #[error("Attempted to access data outside the bounds of the page")]
    OutOfBounds,

    /// Data format is invalid for the requested operation.
    #[error("Data format is invalid for the requested operation")]
    InvalidData,

    /// Requested data size exceeds available page size.
    #[error("Requested data size exceeds available page size")]
    SizeExceeded {
        /// The requested size that caused the error.
        requested: usize,
        /// The available size in the page.
        available: usize,
    },

    /// The value is too large to be stored.
    #[error("Value {value} is too large to be stored (maximum {max})")]
    ValueTooLarge {
        /// The value that was rejected.
        value: usize,
        /// The largest value that can be stored.
        max: usize,
    },
}

impl Page {
    /// Creates a new page with the provided byte content.
    ///
    /// # Arguments
    ///
    /// * `bytes` - The byte content to initialize the page with
    ///
    /// # Examples
    ///
    /// ```
    /// # use rimple::file::Page;
    /// let page = Page::with_bytes(&vec![1, 2, 3, 4]);
    /// assert_eq!(page.len(), 4);
    /// ```
    pub fn with_bytes(bytes: &[u8]) -> Self {
        Self {
            content: bytes.to_vec(),
        }
    }

    /// Creates a new page with the specified size, initialized with zeros.
    ///
    /// # Arguments
    ///
    /// * `size` - The size of the page in bytes
    ///
    /// # Examples
    ///
    /// ```
    /// # use rimple::file::Page;
    /// let page = Page::with_size(1024);
    /// assert_eq!(page.len(), 1024);
    /// ```
    pub fn with_size(size: usize) -> Self {
        Self {
            content: vec![0; size],
        }
    }

    /// Reads a 32-bit signed integer from the page at the specified offset.
    ///
    /// The integer is stored in big-endian format.
    ///
    /// # Arguments
    ///
    /// * `offset` - The byte offset within the page to read from
    ///
    /// # Returns
    ///
    /// Returns the integer value on success.
    ///
    /// # Errors
    ///
    /// * `PageError::OutOfBounds` - If the offset + 4 bytes exceeds the page size
    ///
    /// # Examples
    ///
    /// ```
    /// # use rimple::file::Page;
    /// let page = Page::with_bytes(&vec![0x00, 0x00, 0x00, 0x7F]);
    /// assert_eq!(page.get_i32(0).unwrap(), 127);
    /// ```
    pub fn get_i32(&self, offset: usize) -> anyhow::Result<i32> {
        Ok(i32::from_be_bytes(self.read_4(offset)?))
    }

    /// Writes a 32-bit signed integer to the page at the specified offset.
    ///
    /// The integer is stored in big-endian format.
    ///
    /// # Arguments
    ///
    /// * `offset` - The byte offset within the page to write to
    /// * `value` - The integer value to write
    ///
    /// # Errors
    ///
    /// * `PageError::OutOfBounds` - If the offset + 4 bytes exceeds the page size
    ///
    /// # Examples
    ///
    /// ```
    /// # use rimple::file::Page;
    /// let mut page = Page::with_size(8);
    /// page.set_i32(0, 42).unwrap();
    /// assert_eq!(page.get_i32(0).unwrap(), 42);
    /// ```
    pub fn set_i32(&mut self, offset: usize, value: i32) -> anyhow::Result<()> {
        self.write_4(offset, value.to_be_bytes())
    }

    /// Reads a 32-bit unsigned integer from the page at the specified offset.
    ///
    /// The integer is stored in big-endian format.
    ///
    /// # Arguments
    ///
    /// * `offset` - The byte offset within the page to read from
    ///
    /// # Returns
    ///
    /// Returns the integer value on success.
    ///
    /// # Errors
    ///
    /// * `PageError::OutOfBounds` - If the offset + 4 bytes exceeds the page size
    ///
    /// # Examples
    ///
    /// ```
    /// # use rimple::file::Page;
    /// let page = Page::with_bytes(&[0xFF, 0xFF, 0xFF, 0xFF]);
    /// assert_eq!(page.get_u32(0).unwrap(), u32::MAX);
    /// ```
    pub fn get_u32(&self, offset: usize) -> anyhow::Result<u32> {
        Ok(u32::from_be_bytes(self.read_4(offset)?))
    }

    /// Writes a 32-bit unsigned integer to the page at the specified offset.
    ///
    /// The integer is stored in big-endian format. Values up to `i32::MAX`
    /// have the same bytes as the same value written with
    /// [`set_i32`](Self::set_i32), so always read a field with the type it was
    /// written with.
    ///
    /// # Arguments
    ///
    /// * `offset` - The byte offset within the page to write to
    /// * `value` - The integer value to write
    ///
    /// # Errors
    ///
    /// * `PageError::OutOfBounds` - If the offset + 4 bytes exceeds the page size
    ///
    /// # Examples
    ///
    /// ```
    /// # use rimple::file::Page;
    /// let mut page = Page::with_size(4);
    /// page.set_u32(0, u32::MAX).unwrap();
    /// assert_eq!(page.content(), &[0xFF, 0xFF, 0xFF, 0xFF]);
    /// ```
    pub fn set_u32(&mut self, offset: usize, value: u32) -> anyhow::Result<()> {
        self.write_4(offset, value.to_be_bytes())
    }

    /// Reads a `usize` from the page at the specified offset.
    ///
    /// The value is stored as an unsigned 32-bit integer: 4 bytes, big-endian.
    /// Only values in `0..=u32::MAX` can be stored that way.
    ///
    /// # Arguments
    ///
    /// * `offset` - The byte offset within the page to read from
    ///
    /// # Returns
    ///
    /// Returns the value on success.
    ///
    /// # Errors
    ///
    /// * `PageError::OutOfBounds` - If the offset + 4 bytes exceeds the page size
    /// * `PageError::InvalidData` - If the stored value does not fit into a
    ///   `usize` on this platform (only possible where `usize` is narrower
    ///   than 32 bits)
    ///
    /// # Examples
    ///
    /// ```
    /// # use rimple::file::Page;
    /// let page = Page::with_bytes(&[0x00, 0x00, 0x01, 0x00]);
    /// assert_eq!(page.get_usize(0).unwrap(), 256);
    /// ```
    pub fn get_usize(&self, offset: usize) -> anyhow::Result<usize> {
        let value = self.get_u32(offset)?;
        usize::try_from(value).map_err(|_| Error::new(PageError::InvalidData))
    }

    /// Writes a `usize` to the page at the specified offset.
    ///
    /// The value is stored as an unsigned 32-bit integer: 4 bytes, big-endian.
    /// Only values in `0..=u32::MAX` can be stored that way. Values up to
    /// `i32::MAX` have the same bytes as the same value written with
    /// [`set_i32`](Self::set_i32); larger values read as negative through
    /// [`get_i32`](Self::get_i32), so always read a field with the type it was
    /// written with.
    ///
    /// # Arguments
    ///
    /// * `offset` - The byte offset within the page to write to
    /// * `value` - The value to write
    ///
    /// # Errors
    ///
    /// * `PageError::ValueTooLarge` - If `value` is larger than `u32::MAX`
    /// * `PageError::OutOfBounds` - If the offset + 4 bytes exceeds the page size
    ///
    /// # Examples
    ///
    /// ```
    /// # use rimple::file::Page;
    /// let mut page = Page::with_size(8);
    /// page.set_usize(0, 256).unwrap();
    /// assert_eq!(page.get_usize(0).unwrap(), 256);
    /// ```
    pub fn set_usize(&mut self, offset: usize, value: usize) -> anyhow::Result<()> {
        let stored = u32::try_from(value).map_err(|_| PageError::ValueTooLarge {
            value,
            max: MAX_STORED_USIZE,
        })?;
        self.set_u32(offset, stored)
    }

    /// Reads a position or length within this page.
    ///
    /// Stored like [`get_usize`](Self::get_usize), but the value must also be
    /// at most the page size: a position or length inside a page can never be
    /// larger than the page itself.
    ///
    /// # Arguments
    ///
    /// * `offset` - The byte offset within the page to read from
    ///
    /// # Returns
    ///
    /// Returns the position or length on success.
    ///
    /// # Errors
    ///
    /// * `PageError::OutOfBounds` - If the offset + 4 bytes exceeds the page size
    /// * `PageError::InvalidData` - If the stored value is larger than the page
    ///
    /// # Examples
    ///
    /// ```
    /// # use rimple::file::Page;
    /// let page = Page::with_bytes(&[0x00, 0x00, 0x00, 0x08, 0, 0, 0, 0]);
    /// assert_eq!(page.get_offset(0).unwrap(), 8);
    /// ```
    pub fn get_offset(&self, offset: usize) -> anyhow::Result<usize> {
        let value = self.get_usize(offset)?;
        if value > self.len() {
            return Err(Error::new(PageError::InvalidData));
        }
        Ok(value)
    }

    /// Writes a position or length within this page.
    ///
    /// Stored like [`set_usize`](Self::set_usize), but the value must also be
    /// at most the page size.
    ///
    /// # Arguments
    ///
    /// * `offset` - The byte offset within the page to write to
    /// * `value` - The position or length to write
    ///
    /// # Errors
    ///
    /// * `PageError::ValueTooLarge` - If `value` is larger than the page, or
    ///   larger than `u32::MAX`
    /// * `PageError::OutOfBounds` - If the offset + 4 bytes exceeds the page size
    ///
    /// # Examples
    ///
    /// ```
    /// # use rimple::file::Page;
    /// let mut page = Page::with_size(8);
    /// page.set_offset(0, 8).unwrap();
    /// assert!(page.set_offset(0, 9).is_err());
    /// ```
    pub fn set_offset(&mut self, offset: usize, value: usize) -> anyhow::Result<()> {
        if value > self.len() {
            return Err(Error::new(PageError::ValueTooLarge {
                value,
                max: self.len(),
            }));
        }
        self.set_usize(offset, value)
    }

    /// Reads a byte slice from the page at the specified offset.
    ///
    /// The byte data is stored with a 4-byte length prefix (big-endian) followed by the actual bytes.
    ///
    /// # Arguments
    ///
    /// * `offset` - The byte offset within the page to read from
    ///
    /// # Returns
    ///
    /// Returns a reference to the byte slice on success.
    ///
    /// # Errors
    ///
    /// * `PageError::OutOfBounds` - If the offset exceeds the page bounds
    /// * `PageError::InvalidData` - If the length prefix is negative or the total data exceeds page bounds
    ///
    /// # Examples
    ///
    /// ```
    /// # use rimple::file::Page;
    /// let mut page = Page::with_size(16);
    /// page.set_bytes(0, b"hello").unwrap();
    /// assert_eq!(page.get_bytes(0).unwrap(), b"hello");
    /// ```
    pub fn get_bytes(&self, offset: usize) -> anyhow::Result<&[u8]> {
        self.assert_offset_within_bounds(offset, FIELD_SIZE)?;

        let length = self.get_offset(offset)?;

        if offset + FIELD_SIZE + length > self.content.len() {
            return Err(Error::new(PageError::InvalidData));
        }
        let start = offset + FIELD_SIZE;
        let end = start + length;
        Ok(&self.content[start..end])
    }

    /// Writes a byte slice to the page at the specified offset.
    ///
    /// The data is stored with a 4-byte length prefix (big-endian) followed by the actual bytes.
    ///
    /// # Arguments
    ///
    /// * `offset` - The byte offset within the page to write to
    /// * `bytes` - The byte slice to write
    ///
    /// # Errors
    ///
    /// * `PageError::OutOfBounds` - If the offset exceeds the page bounds
    /// * `PageError::SizeExceeded` - If the total data (length prefix + bytes) exceeds available space
    ///
    /// # Examples
    ///
    /// ```
    /// # use rimple::file::Page;
    /// let mut page = Page::with_size(16);
    /// page.set_bytes(0, b"hello").unwrap();
    /// assert_eq!(page.get_bytes(0).unwrap(), b"hello");
    /// ```
    pub fn set_bytes(&mut self, offset: usize, bytes: &[u8]) -> anyhow::Result<()> {
        self.assert_offset_within_bounds(offset, FIELD_SIZE)?;

        let length = bytes.len();

        if offset + FIELD_SIZE + length > self.content.len() {
            return Err(Error::new(PageError::SizeExceeded {
                requested: offset + FIELD_SIZE + length,
                available: self.content.len(),
            }));
        }
        self.set_offset(offset, length)?;
        self.content[offset + FIELD_SIZE..offset + FIELD_SIZE + length].copy_from_slice(bytes);
        Ok(())
    }

    /// Reads a UTF-8 string from the page at the specified offset.
    ///
    /// The string data is stored with a 4-byte length prefix (big-endian) followed by UTF-8 bytes.
    ///
    /// # Arguments
    ///
    /// * `offset` - The byte offset within the page to read from
    ///
    /// # Returns
    ///
    /// Returns the decoded string on success.
    ///
    /// # Errors
    ///
    /// * `PageError::OutOfBounds` - If the offset exceeds the page bounds
    /// * `PageError::InvalidData` - If the length prefix is invalid or bytes are not valid UTF-8
    ///
    /// # Examples
    ///
    /// ```
    /// # use rimple::file::Page;
    /// let mut page = Page::with_size(16);
    /// page.set_string(0, "hello").unwrap();
    /// assert_eq!(page.get_string(0).unwrap(), "hello");
    /// ```
    pub fn get_string(&self, offset: usize) -> anyhow::Result<String> {
        self.get_bytes(offset).and_then(|bytes| {
            std::str::from_utf8(bytes)
                .map(|s| s.to_string())
                .map_err(|_| Error::new(PageError::InvalidData))
        })
    }

    /// Writes a UTF-8 string to the page at the specified offset.
    ///
    /// The string is stored with a 4-byte length prefix (big-endian) followed by UTF-8 bytes.
    ///
    /// # Arguments
    ///
    /// * `offset` - The byte offset within the page to write to
    /// * `s` - The string to write
    ///
    /// # Errors
    ///
    /// * `PageError::OutOfBounds` - If the offset exceeds the page bounds
    /// * `PageError::SizeExceeded` - If the total data (length prefix + UTF-8 bytes) exceeds available space
    ///
    /// # Examples
    ///
    /// ```
    /// # use rimple::file::Page;
    /// let mut page = Page::with_size(16);
    /// page.set_string(0, "hello").unwrap();
    /// assert_eq!(page.get_string(0).unwrap(), "hello");
    /// ```
    pub fn set_string(&mut self, offset: usize, s: &str) -> anyhow::Result<()> {
        self.set_bytes(offset, s.as_bytes())
    }

    /// Returns an immutable reference to the page's byte content.
    ///
    /// # Examples
    ///
    /// ```
    /// # use rimple::file::Page;
    /// let page = Page::with_bytes(&vec![1, 2, 3, 4]);
    /// assert_eq!(page.content(), &[1, 2, 3, 4]);
    /// ```
    pub fn content(&self) -> &[u8] {
        &self.content
    }

    /// Returns a mutable reference to the page's byte content.
    ///
    /// # Examples
    ///
    /// ```
    /// # use rimple::file::Page;
    /// let mut page = Page::with_size(4);
    /// page.content_mut().copy_from_slice(&[1, 2, 3, 4]);
    /// assert_eq!(page.content(), &[1, 2, 3, 4]);
    /// ```
    pub fn content_mut(&mut self) -> &mut [u8] {
        &mut self.content
    }

    /// Returns the size of the page in bytes.
    ///
    /// # Examples
    ///
    /// ```
    /// # use rimple::file::Page;
    /// let page = Page::with_size(1024);
    /// assert_eq!(page.len(), 1024);
    /// ```
    pub fn len(&self) -> usize {
        self.content.len()
    }

    /// Reads the raw 4 bytes at the specified offset.
    ///
    /// All 4-byte values (`i32`, `usize`, offsets) are read through this, so
    /// the bounds check lives in one place.
    fn read_4(&self, offset: usize) -> anyhow::Result<[u8; FIELD_SIZE]> {
        self.assert_offset_within_bounds(offset, FIELD_SIZE)?;
        let mut bytes = [0; FIELD_SIZE];
        bytes.copy_from_slice(&self.content[offset..offset + FIELD_SIZE]);
        Ok(bytes)
    }

    /// Writes raw 4 bytes at the specified offset.
    ///
    /// All 4-byte values (`i32`, `usize`, offsets) are written through this,
    /// so the bounds check lives in one place.
    fn write_4(&mut self, offset: usize, bytes: [u8; FIELD_SIZE]) -> anyhow::Result<()> {
        self.assert_offset_within_bounds(offset, FIELD_SIZE)?;
        self.content[offset..offset + FIELD_SIZE].copy_from_slice(&bytes);
        Ok(())
    }

    /// Checks if the specified offset and size are within the page bounds.
    ///
    /// # Arguments
    ///
    /// * `offset` - The starting offset to check
    /// * `size` - The size of data to check
    ///
    /// # Returns
    ///
    /// Returns `Ok(())` if the range is valid, otherwise `PageError::OutOfBounds`.
    fn assert_offset_within_bounds(&self, offset: usize, size: usize) -> anyhow::Result<()> {
        if offset
            .checked_add(size)
            .is_none_or(|end| end > self.content.len())
        {
            Err(Error::new(PageError::OutOfBounds))
        } else {
            Ok(())
        }
    }

    /// Calculates the maximum storage space required for a string.
    ///
    /// This includes the 4-byte length prefix plus the string's byte length.
    ///
    /// # Arguments
    ///
    /// * `s` - The string to calculate space for
    ///
    /// # Returns
    ///
    /// The total bytes required to store the string with its length prefix.
    pub(crate) fn max_length(s: &str) -> usize {
        FIELD_SIZE + s.len()
    }
}
