//! The records that transactions write to the log.

use std::sync::Arc;

use anyhow::{anyhow, bail};

use crate::{
    buffer::manager::BufferManager,
    file::{Page, PageId, page::FIELD_SIZE},
    log::{Lsn, manager::LogManager},
    tx::TxNum,
};

/// A record in the write-ahead log.
///
/// Transactions write a record when they start, commit or roll back, and
/// before they change a page. Recovery reads the records back, newest first,
/// and undoes the changes of transactions that did not finish.
///
/// # Layout
///
/// A record starts with its op code, followed by the fields of its type:
///
/// ```text
///             ┌───┐
/// Checkpoint  │ 0 │
///             └───┘
///             ┌───┬────────┐
/// Start       │ 1 │ tx_num │
/// Commit      │ 2 │ tx_num │
/// Rollback    │ 3 │ tx_num │
///             └───┴────────┘
///             ┌───┬────────┬──────┬──────────┬────────┬───────────────────┐
/// SetI32      │ 4 │ tx_num │ file │ block_no │ offset │ old_value: i32    │
/// SetString   │ 5 │ tx_num │ file │ block_no │ offset │ old_value: string │
///             └───┴────────┴──────┴──────────┴────────┴───────────────────┘
/// ```
///
/// `file` and a string `old_value` are stored as a 4-byte length followed by
/// the UTF-8 bytes. All other fields are 4-byte big-endian integers;
/// `tx_num`, `block_no` and `offset` are unsigned.
///
/// Older checkpoint records also contain a `tx_num`. Decoding ignores it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LogRecord {
    /// All earlier transactions have finished, so recovery can stop here.
    Checkpoint,

    /// The transaction started.
    Start { tx_num: TxNum },

    /// The transaction committed.
    Commit { tx_num: TxNum },

    /// The transaction rolled back.
    Rollback { tx_num: TxNum },

    /// The transaction is about to change the `i32` at `offset` in the page,
    /// which currently holds `old_value`.
    SetI32 {
        tx_num: TxNum,
        page_id: PageId,
        offset: usize,
        old_value: i32,
    },

    /// The transaction is about to change the string at `offset` in the page,
    /// which currently holds `old_value`.
    SetString {
        tx_num: TxNum,
        page_id: PageId,
        offset: usize,
        old_value: String,
    },
}

/// The op codes that identify the record types on disk.
mod op {
    pub const CHECKPOINT: i32 = 0;
    pub const START: i32 = 1;
    pub const COMMIT: i32 = 2;
    pub const ROLLBACK: i32 = 3;
    pub const SET_I32: i32 = 4;
    pub const SET_STRING: i32 = 5;
}

impl LogRecord {
    /// Decodes a record from the bytes stored in the log.
    ///
    /// # Arguments
    ///
    /// * `bytes` - A record as returned by
    ///   [`LogManager::records`](crate::log::manager::LogManager::records)
    ///
    /// # Errors
    ///
    /// Returns an error if the op code is unknown, the bytes end before the
    /// last field, or a string is not valid UTF-8.
    pub fn decode(bytes: &[u8]) -> anyhow::Result<Self> {
        let mut reader = Reader::new(bytes);
        let record = match reader.i32()? {
            op::CHECKPOINT => Self::Checkpoint,
            op::START => Self::Start {
                tx_num: reader.tx_num()?,
            },
            op::COMMIT => Self::Commit {
                tx_num: reader.tx_num()?,
            },
            op::ROLLBACK => Self::Rollback {
                tx_num: reader.tx_num()?,
            },
            op::SET_I32 => {
                let tx_num = reader.tx_num()?;
                let page_id = reader.page_id()?;
                let offset = reader.usize()?;
                let old_value = reader.i32()?;
                Self::SetI32 {
                    tx_num,
                    page_id,
                    offset,
                    old_value,
                }
            }
            op::SET_STRING => {
                let tx_num = reader.tx_num()?;
                let page_id = reader.page_id()?;
                let offset = reader.usize()?;
                let old_value = reader.string()?;
                Self::SetString {
                    tx_num,
                    page_id,
                    offset,
                    old_value,
                }
            }
            code => bail!("Unknown log record type: {code}"),
        };
        Ok(record)
    }

    /// Encodes the record in the layout described on [`LogRecord`].
    ///
    /// # Errors
    ///
    /// Returns an error if the page's path is not valid UTF-8, or if the block
    /// number or the offset is larger than `u32::MAX`.
    pub fn encode(&self) -> anyhow::Result<Vec<u8>> {
        use Field::{I32, Str, U32, Usize};

        match self {
            Self::Checkpoint => encode_fields(&[I32(op::CHECKPOINT)]),
            Self::Start { tx_num } => encode_fields(&[I32(op::START), U32(tx_num.get())]),
            Self::Commit { tx_num } => encode_fields(&[I32(op::COMMIT), U32(tx_num.get())]),
            Self::Rollback { tx_num } => encode_fields(&[I32(op::ROLLBACK), U32(tx_num.get())]),
            Self::SetI32 {
                tx_num,
                page_id,
                offset,
                old_value,
            } => encode_fields(&[
                I32(op::SET_I32),
                U32(tx_num.get()),
                Str(file_name(page_id)?),
                Usize(block_no(page_id)?),
                Usize(*offset),
                I32(*old_value),
            ]),
            Self::SetString {
                tx_num,
                page_id,
                offset,
                old_value,
            } => encode_fields(&[
                I32(op::SET_STRING),
                U32(tx_num.get()),
                Str(file_name(page_id)?),
                Usize(block_no(page_id)?),
                Usize(*offset),
                Str(old_value),
            ]),
        }
    }

    /// Appends the record to the log.
    ///
    /// # Returns
    ///
    /// Returns the LSN of the record.
    ///
    /// # Errors
    ///
    /// Returns an error if the record cannot be encoded or appended.
    pub(crate) fn write_to_log(&self, log_manager: &LogManager) -> anyhow::Result<Lsn> {
        log_manager.append(&self.encode()?)
    }

    /// Undoes the change the record describes by writing the old value back
    /// to the page. Records that describe no change are ignored.
    ///
    /// # Errors
    ///
    /// Returns an error if the page cannot be pinned or the old value cannot
    /// be written.
    pub(crate) fn undo(&self, buffer_manager: &Arc<BufferManager>) -> anyhow::Result<()> {
        match self {
            Self::SetI32 {
                tx_num,
                page_id,
                offset,
                old_value,
            } => {
                let pinned = buffer_manager.pin(page_id)?;
                let mut buffer = pinned.lock()?;
                buffer.contents_mut().set_i32(*offset, *old_value)?;
                buffer.set_modified(*tx_num, None);
            }
            Self::SetString {
                tx_num,
                page_id,
                offset,
                old_value,
            } => {
                let pinned = buffer_manager.pin(page_id)?;
                let mut buffer = pinned.lock()?;
                buffer.contents_mut().set_string(*offset, old_value)?;
                buffer.set_modified(*tx_num, None);
            }
            Self::Checkpoint | Self::Start { .. } | Self::Commit { .. } | Self::Rollback { .. } => {
            }
        }
        Ok(())
    }
}

/// A field of an encoded record.
enum Field<'a> {
    I32(i32),
    U32(u32),
    Usize(usize),
    Str(&'a str),
}

impl Field<'_> {
    fn size(&self) -> usize {
        match self {
            Self::I32(_) | Self::U32(_) | Self::Usize(_) => FIELD_SIZE,
            Self::Str(value) => Page::max_length(value),
        }
    }
}

/// Encodes the fields one after another.
fn encode_fields(fields: &[Field<'_>]) -> anyhow::Result<Vec<u8>> {
    let mut page = Page::with_size(fields.iter().map(Field::size).sum());
    let mut pos = 0;
    for field in fields {
        match field {
            Field::I32(value) => page.set_i32(pos, *value)?,
            Field::U32(value) => page.set_u32(pos, *value)?,
            Field::Usize(value) => page.set_usize(pos, *value)?,
            Field::Str(value) => page.set_string(pos, value)?,
        }
        pos += field.size();
    }
    Ok(page.content().to_vec())
}

fn file_name(page_id: &PageId) -> anyhow::Result<&str> {
    page_id
        .path()
        .to_str()
        .ok_or_else(|| anyhow!("Path {} is not valid UTF-8", page_id.path().display()))
}

fn block_no(page_id: &PageId) -> anyhow::Result<usize> {
    Ok(usize::try_from(page_id.block_no())?)
}

/// Reads the fields of an encoded record one after another.
struct Reader {
    page: Page,
    pos: usize,
}

impl Reader {
    fn new(bytes: &[u8]) -> Self {
        Self {
            page: Page::with_bytes(bytes),
            pos: 0,
        }
    }

    fn i32(&mut self) -> anyhow::Result<i32> {
        let value = self.page.get_i32(self.pos)?;
        self.pos += FIELD_SIZE;
        Ok(value)
    }

    fn tx_num(&mut self) -> anyhow::Result<TxNum> {
        let value = self.page.get_u32(self.pos)?;
        self.pos += FIELD_SIZE;
        Ok(TxNum::new(value))
    }

    fn usize(&mut self) -> anyhow::Result<usize> {
        let value = self.page.get_usize(self.pos)?;
        self.pos += FIELD_SIZE;
        Ok(value)
    }

    fn string(&mut self) -> anyhow::Result<String> {
        let value = self.page.get_string(self.pos)?;
        self.pos += Page::max_length(&value);
        Ok(value)
    }

    fn page_id(&mut self) -> anyhow::Result<PageId> {
        let file = self.string()?;
        let block_no = self.usize()?;
        Ok(PageId::new(file.into(), block_no as u64))
    }
}
