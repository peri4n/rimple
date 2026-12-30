use log::info;

use crate::{buffer::manager::BufferManager, file::FileManager, log::manager::LogManager};
use std::{
    path::Path,
    sync::{Arc, Mutex},
};

pub struct SimpleDB {
    file_manager: Arc<FileManager>,
    log_manager: Arc<Mutex<LogManager>>,
    buffer_manager: Arc<Mutex<BufferManager>>,
}

impl SimpleDB {
    pub const LOG_FILE: &'static str = "simpledb.log";

    pub fn new(dirname: impl AsRef<Path>, page_size: usize) -> anyhow::Result<Self> {
        info!(
            "Start to initialize the database in folder {} with page size {}",
            dirname.as_ref().display(),
            page_size
        );
        let file_manager = Arc::new(FileManager::new(&dirname, page_size)?);
        let log_manager = Arc::new(Mutex::new(LogManager::new(
            file_manager.clone(),
            dirname.as_ref().join(Self::LOG_FILE),
        )?));

        let buffer_manager = Arc::new(Mutex::new(BufferManager::new(
            file_manager.clone(),
            log_manager.clone(),
            8, // default number of buffers
        )));

        info!("Database initialization done");
        Ok(SimpleDB {
            file_manager,
            log_manager,
            buffer_manager,
        })
    }

    #[must_use]
    pub fn file_manager(&self) -> &FileManager {
        &self.file_manager
    }

    #[must_use]
    pub fn log_manager(&self) -> &Mutex<LogManager> {
        &self.log_manager
    }
}
