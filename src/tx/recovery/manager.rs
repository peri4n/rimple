use anyhow::anyhow;
use std::sync::Arc;

use crate::{
    buffer::{buffer::Buffer, manager::BufferManager},
    log::{Lsn, manager::LogManager},
    tx::{TxNum, recovery::logrecord::LogRecord},
};

pub struct RecoveryManager {
    log_manager: Arc<LogManager>,
    buffer_manager: Arc<BufferManager>,
    tx_num: TxNum,
}

impl RecoveryManager {
    pub fn new(
        tx_num: TxNum,
        log_manager: Arc<LogManager>,
        buffer_manager: Arc<BufferManager>,
    ) -> Self {
        LogRecord::Start { tx_num }
            .write_to_log(&log_manager)
            .unwrap();
        RecoveryManager {
            log_manager,
            buffer_manager,
            tx_num,
        }
    }

    pub fn commit(&mut self) -> anyhow::Result<()> {
        self.buffer_manager.flush_all(self.tx_num)?;
        let lsn = LogRecord::Commit {
            tx_num: self.tx_num,
        }
        .write_to_log(&self.log_manager)?;
        self.log_manager.flush(lsn)
    }

    pub fn rollback(&mut self) -> anyhow::Result<()> {
        self.do_rollback()?;
        self.buffer_manager.flush_all(self.tx_num)?;
        let lsn = LogRecord::Rollback {
            tx_num: self.tx_num,
        }
        .write_to_log(&self.log_manager)?;
        self.log_manager.flush(lsn)
    }

    pub fn recover(&mut self) -> anyhow::Result<()> {
        self.do_recover()?;
        self.buffer_manager.flush_all(self.tx_num)?;
        let lsn = LogRecord::Checkpoint
            .write_to_log(&self.log_manager)
            .unwrap();
        self.log_manager.flush(lsn)
    }

    pub fn set_int(
        &self,
        buffer: &mut Buffer,
        offset: usize,
        _new_value: i32,
    ) -> anyhow::Result<Lsn> {
        let old_value = buffer.contents().get_i32(offset)?;
        let page_id = buffer
            .page_id()
            .ok_or_else(|| anyhow!("Buffer is not assigned to a page"))?
            .clone();
        LogRecord::SetI32 {
            tx_num: self.tx_num,
            page_id,
            offset,
            old_value,
        }
        .write_to_log(&self.log_manager)
    }

    pub fn set_string(
        &self,
        buffer: &mut Buffer,
        offset: usize,
        _new_value: &str,
    ) -> anyhow::Result<Lsn> {
        let old_value = buffer.contents().get_string(offset)?;
        let page_id = buffer
            .page_id()
            .ok_or_else(|| anyhow!("Buffer is not assigned to a page"))?
            .clone();
        LogRecord::SetString {
            tx_num: self.tx_num,
            page_id,
            offset,
            old_value,
        }
        .write_to_log(&self.log_manager)
    }

    fn do_rollback(&mut self) -> anyhow::Result<()> {
        for entry in self.log_manager.records()? {
            let record = LogRecord::decode(&entry)?;
            if matches!(record, LogRecord::Start { .. }) {
                return Ok(());
            }

            record.undo(&self.buffer_manager)?;
        }
        Ok(())
    }

    fn do_recover(&mut self) -> anyhow::Result<()> {
        let mut finished_txs = vec![];
        for entry in self.log_manager.records().unwrap() {
            let record = LogRecord::decode(&entry).unwrap();
            match &record {
                LogRecord::Checkpoint => return Ok(()),
                LogRecord::Commit { tx_num } | LogRecord::Rollback { tx_num } => {
                    finished_txs.push(*tx_num);
                }
                LogRecord::Start { tx_num }
                | LogRecord::SetI32 { tx_num, .. }
                | LogRecord::SetString { tx_num, .. } => {
                    if !finished_txs.contains(tx_num) {
                        record.undo(&self.buffer_manager)?;
                    }
                }
            }
        }
        Ok(())
    }
}
