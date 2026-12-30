use std::{
    collections::HashMap,
    fs::{File, OpenOptions},
    io,
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use log::{debug, trace};

use crate::file::{Page, PageId};

/// Manages file I/O operations with caching and page-based access.
///
/// The `FileManager` provides high-level operations for reading and writing
/// pages to disk files, with automatic file caching and durable writes.
///
/// # Features
///
/// - **Page-based access**: All I/O operations work with fixed-size pages
/// - **File caching**: Open files are cached to avoid repeated filesystem calls  
/// - **Durable writes**: Every write is followed by [`File::sync_data`], so a
///   page is on disk when [`write`](Self::write) returns
/// - **Thread safety**: Uses positional I/O (`pread`/`pwrite`), so threads can
///   read and write different pages of the same file at the same time
/// - **Automatic cleanup**: Removes temporary files on initialization
pub struct FileManager {
    page_size: usize,
    open_files: Mutex<HashMap<PathBuf, Arc<File>>>,
}

impl FileManager {
    /// Name prefix of temporary files, which are removed on initialization.
    pub const TEMP_FILE_PREFIX: &'static str = "temp";

    /// Creates a new file manager for the specified directory and page size.
    ///
    /// The directory is created if it does not exist. Temporary files left
    /// over from a previous run are removed: these are the files directly in
    /// the directory whose name starts with [`TEMP_FILE_PREFIX`](Self::TEMP_FILE_PREFIX).
    ///
    /// # Arguments
    ///
    /// * `path` - The directory path where files will be managed
    /// * `page_size` - The fixed size of each page in bytes, between 1 and
    ///   `u32::MAX`. Positions and lengths within a page are stored as 4-byte
    ///   integers (see [`Page::get_offset`]), so a larger page could not be
    ///   addressed.
    ///
    /// # Returns
    ///
    /// Returns a new `FileManager` instance on success.
    ///
    /// # Errors
    ///
    /// Returns an error of kind `InvalidInput` if `page_size` is 0 or larger
    /// than `u32::MAX`. Returns an I/O error if the directory cannot be created
    /// or accessed, or if a temporary file cannot be removed.
    pub fn new(path: impl AsRef<Path>, page_size: usize) -> io::Result<Self> {
        if page_size == 0 || u32::try_from(page_size).is_err() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "Page size must be between 1 and {}, got {page_size}",
                    u32::MAX
                ),
            ));
        }

        debug!("Start to initialize file manager");
        let path_buf = path.as_ref().to_path_buf();
        let is_new = !path_buf.exists();

        if is_new {
            std::fs::create_dir_all(path)?;
        }

        trace!(
            "Cleaning up temporary files in directory: {}",
            path_buf.display()
        );
        for entry in path_buf.read_dir()?.flatten() {
            let is_temp_file = entry
                .file_name()
                .to_string_lossy()
                .starts_with(Self::TEMP_FILE_PREFIX)
                && entry.file_type()?.is_file();
            if is_temp_file {
                trace!("Removing temporary file: {}", entry.path().display());
                std::fs::remove_file(entry.path())?;
            }
        }

        debug!("File manager initialization done");
        Ok(Self {
            page_size,
            open_files: Mutex::new(HashMap::new()),
        })
    }

    /// Gets a file handle, using the cache or opening a new file if needed.
    ///
    /// # Arguments
    ///
    /// * `file_path` - Path to the file to open
    ///
    /// # Returns
    ///
    /// Returns a shared handle to the cached file on success. All handles for
    /// a path refer to the same open file, so callers must use positional I/O
    /// (`read_exact_at`/`write_all_at`) and never rely on the file position.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the file cannot be opened or the cache lock fails.
    pub(crate) fn get_file(&self, file_path: &Path) -> anyhow::Result<Arc<File>> {
        debug!("Fetching file {}", file_path.display());
        let mut open_files = self
            .open_files
            .lock()
            .map_err(|error| anyhow::anyhow!("Failed to acquire file cache lock: {error}"))?;

        if let Some(file) = open_files.get(file_path) {
            trace!("File was already in cache {}", file_path.display());
            return Ok(Arc::clone(file));
        }

        trace!(
            "File not found in cache. Creating new: {}",
            file_path.display()
        );
        let file = Arc::new(
            OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(file_path)?,
        );

        open_files.insert(file_path.to_path_buf(), Arc::clone(&file));
        Ok(file)
    }

    /// Reads a page from the specified page.
    ///
    /// # Arguments
    ///
    /// * `page_id` - The identifier of the page to read
    /// * `page` - The page buffer to read into (must be pre-allocated to page size)
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the file cannot be accessed or read.
    pub fn read(&self, page_id: &PageId, page: &mut Page) -> anyhow::Result<()> {
        let file = self.get_file(page_id.path())?;
        file.read_exact_at(page.content_mut(), self.offset_of(page_id))?;
        Ok(())
    }

    /// Writes a page to the specified page.
    ///
    /// The page is on disk when this returns: the write is followed by
    /// [`File::sync_data`], which on macOS uses `F_FULLFSYNC` to flush the
    /// drive's cache as well.
    ///
    /// # Arguments
    ///
    /// * `page_id` - The identifier of the page to write
    /// * `page` - The page data to write
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the file cannot be accessed, written or synced
    /// to disk.
    pub fn write(&self, page_id: &PageId, page: &Page) -> anyhow::Result<()> {
        let file = self.get_file(page_id.path())?;
        file.write_all_at(page.content(), self.offset_of(page_id))?;
        file.sync_data()?;
        Ok(())
    }

    /// Appends a new empty page to the specified file.
    ///
    /// # Arguments
    ///
    /// * `path` - The file to append to
    ///
    /// # Returns
    ///
    /// Returns the `PageId` of the newly created page.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the file cannot be accessed or extended.
    pub fn append_page(&self, path: &Path) -> anyhow::Result<PageId> {
        self.append_page_with(path, &Page::with_size(self.page_size))
    }

    /// Appends a new page with the given contents to the specified file.
    ///
    /// The page is written with a single write, so the new block never
    /// exists on disk with other contents than `page`. Use this instead of
    /// [`append_page`](Self::append_page) followed by [`write`](Self::write)
    /// when an all-zero page is not a valid state for the file's format.
    ///
    /// # Arguments
    ///
    /// * `path` - The file to append to
    /// * `page` - The contents of the new page (must be exactly the page size)
    ///
    /// # Returns
    ///
    /// Returns the `PageId` of the newly created page.
    ///
    /// # Errors
    ///
    /// Returns an error if `page` does not have the configured page size, or
    /// an I/O error if the file cannot be accessed or extended.
    pub fn append_page_with(&self, path: &Path, page: &Page) -> anyhow::Result<PageId> {
        if page.len() != self.page_size {
            anyhow::bail!(
                "Page has {} bytes, but the page size is {}",
                page.len(),
                self.page_size
            );
        }
        let new_page_id = PageId::new(path.to_path_buf(), self.size(path)?);
        self.write(&new_page_id, page)?;

        Ok(new_page_id)
    }

    /// Returns the byte offset of the specified page within its file.
    fn offset_of(&self, page_id: &PageId) -> u64 {
        page_id.block_no() * self.page_size as u64
    }

    /// Returns the configured page size.
    pub fn page_size(&self) -> usize {
        self.page_size
    }

    /// Returns the number of pages in the specified file.
    ///
    /// # Arguments
    ///
    /// * `path` - The file to measure
    ///
    /// # Returns
    ///
    /// The number of pages. A file that does not exist yet is created and has
    /// 0 pages.
    ///
    /// # Errors
    ///
    /// Returns an I/O error if the file cannot be opened or created, if its
    /// metadata cannot be read, or if the file cache lock fails.
    pub fn size(&self, path: &Path) -> anyhow::Result<u64> {
        self.get_file(path).and_then(|f| {
            f.metadata()
                .map_err(|error| anyhow::anyhow!("Failed to get meta data of file: {error}"))
                .map(|m| m.len() / self.page_size as u64)
        })
    }
}
