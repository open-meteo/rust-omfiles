//! Reader backend implementation based on memory-mapped files.

#[cfg(unix)]
use memmap2::Advice;
use memmap2::{Mmap, MmapMut, MmapOptions};
use std::fs::File;

use crate::{
    errors::OmFilesError,
    traits::{MetadataBytes, OmFileReaderBackend, OmFileReaderBackendAsync},
    utils::byte_range::checked_byte_range,
};

/// File access mode
pub enum FileAccessMode {
    ReadOnly,
    ReadWrite,
}

/// Represents a memory-mapped file and implements the [`OmFileReaderBackend`](`OmFileReaderBackend`) trait.
///
/// The memory-mapped file can be mapped with read-only and read-write modes, but you should normally
/// only use the read-only mode!
pub struct MmapFile {
    data: MmapType,
    file: File,
}

/// Specifies how the memory-mapped file should be accessed and whether it is mutable
enum MmapType {
    ReadOnly(Mmap),
    ReadWrite(MmapMut),
}

impl MmapType {
    fn bytes(&self) -> &[u8] {
        match self {
            Self::ReadOnly(map) => map,
            Self::ReadWrite(map) => map,
        }
    }
}

impl MmapFile {
    /// Mmap the entire filehandle
    pub fn new(file: File, mode: FileAccessMode) -> Result<Self, std::io::Error> {
        let data = match mode {
            FileAccessMode::ReadOnly => {
                MmapType::ReadOnly(unsafe { MmapOptions::new().map(&file)? })
            }
            FileAccessMode::ReadWrite => {
                MmapType::ReadWrite(unsafe { MmapOptions::new().map_mut(&file)? })
            }
        };
        Ok(MmapFile { data, file })
    }

    pub(crate) fn was_deleted(&self) -> bool {
        match self.file.metadata() {
            #[cfg(unix)]
            Ok(metadata) => {
                use std::os::unix::fs::MetadataExt;
                metadata.nlink() == 0
            }
            #[cfg(not(unix))]
            Ok(_) => false,
            Err(error) => error.kind() == std::io::ErrorKind::NotFound,
        }
    }
}

impl AsRef<[u8]> for MmapFile {
    fn as_ref(&self) -> &[u8] {
        self.data.bytes()
    }
}

impl OmFileReaderBackend for MmapFile {
    fn get_metadata(&self, _: u64, _: u64) -> Result<MetadataBytes<Self>, OmFilesError> {
        Ok(MetadataBytes::Shared(Self::as_ref))
    }

    type Bytes<'a> = &'a [u8];

    fn count(&self) -> usize {
        self.data.bytes().len()
    }

    fn prefetch_data(&self, offset: usize, count: usize) {
        if count == 0 || count > self.count().saturating_sub(offset) {
            return;
        }
        // memmap2 aligns the requested range to the platform's page size.
        #[cfg(unix)]
        let _ = match &self.data {
            MmapType::ReadOnly(map) => map.advise_range(Advice::WillNeed, offset, count),
            MmapType::ReadWrite(map) => map.advise_range(Advice::WillNeed, offset, count),
        };
    }

    fn get_bytes(&self, offset: u64, count: u64) -> Result<Self::Bytes<'_>, OmFilesError> {
        let bytes = self.data.bytes();
        let range = checked_byte_range(offset, count, bytes.len())?;
        Ok(&bytes[range])
    }
}

impl OmFileReaderBackendAsync for MmapFile {
    async fn get_metadata_async(
        &self,
        offset: u64,
        count: u64,
    ) -> Result<MetadataBytes<Self>, OmFilesError> {
        self.get_metadata(offset, count)
    }

    type Bytes = Vec<u8>;

    fn count_async(&self) -> usize {
        self.data.bytes().len()
    }

    async fn get_bytes_async(&self, offset: u64, count: u64) -> Result<Vec<u8>, OmFilesError> {
        Ok(self.get_bytes(offset, count)?.to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefetch_accepts_partial_pages_and_ignores_invalid_ranges() {
        let map =
            MmapFile::new(File::open("Cargo.toml").unwrap(), FileAccessMode::ReadOnly).unwrap();
        map.prefetch_data(map.count() - 1, 1);
        map.prefetch_data(map.count(), 0);
        map.prefetch_data(usize::MAX, 1);
        map.prefetch_data(1, usize::MAX);
    }

    #[cfg(unix)]
    #[test]
    fn mapping_survives_unlink() -> std::io::Result<()> {
        use std::io::Write;
        let mut file = tempfile::NamedTempFile::new()?;
        file.write_all(b"OM")?;
        let map = MmapFile::new(file.reopen()?, FileAccessMode::ReadOnly)?;
        assert!(!map.was_deleted());
        file.close()?;
        assert!(map.was_deleted());
        assert_eq!(map.data.bytes(), b"OM");
        Ok(())
    }
}
