//! Sync reader related structs for OmFiles.

use crate::OmOffsetSize;
use crate::backends::mmapfile::{FileAccessMode, MmapFile};
use crate::errors::OmFilesError;
use crate::traits::{
    OmArrayVariableImpl, OmFileArrayDataType, OmFileReadableImpl, OmFileReaderBackend,
    OmFileVariable, OmFileVariableImpl, OmScalarVariableImpl,
};
use crate::utils::reader_utils::{ScratchCache, checked_read_span, root_location};
use crate::variable::Variable;
use ndarray::ArrayD;
use num_traits::Zero;
use om_file_format_core::{
    array::{IoLimits, ReadPlan},
    format::{LEGACY_HEADER_SIZE, TRAILER_SIZE, VariableView},
};
use std::fs::File;
use std::ops::Range;
use std::sync::Arc;

/// Represents any variable in an OmFile.
///
/// Allows traversing the file hierarchy and can be downcast to a scalar or array variable.
/// Therefore, the traits [`OmArrayVariable`](crate::traits::OmArrayVariable), [`OmScalarVariable`](crate::traits::OmScalarVariable), and [`OmFileVariable`]
/// need to be implemented and in scope.
pub struct OmFileReader<Backend> {
    variable: Variable<Backend>,
}

impl<Backend> OmFileReader<Backend> {
    /// Borrow the backend used to open this reader.
    pub fn backend(&self) -> &Backend {
        &self.variable.backend
    }

    /// Consume the reader and recover its shared backend handle.
    pub fn into_backend(self) -> Arc<Backend> {
        self.variable.backend
    }
}

impl<Backend> OmFileVariableImpl for OmFileReader<Backend> {
    type Backend = Backend;

    fn variable(&self) -> &Variable<Backend> {
        &self.variable
    }
}

impl<Backend: OmFileReaderBackend> OmFileReadableImpl<Backend> for OmFileReader<Backend> {}

impl<Backend: OmFileReaderBackend> OmFileReader<Backend> {
    /// Open the V3 root or the header variable of a V1 or V2 file.
    pub fn new(backend: Arc<Backend>) -> Result<Self, OmFilesError> {
        let offset = backend
            .count()
            .checked_sub(TRAILER_SIZE)
            .ok_or(OmFilesError::FileTooSmall)? as u64;
        let root = {
            let bytes = backend.get_bytes(offset, TRAILER_SIZE as u64)?;
            root_location(&bytes, offset)?
        };
        Self::from_location(backend, root)
    }

    pub(crate) fn from_location(
        backend: Arc<Backend>,
        root: Option<OmOffsetSize>,
    ) -> Result<Self, OmFilesError> {
        let legacy = root.is_none();
        let location = root.unwrap_or_else(|| OmOffsetSize::new(0, LEGACY_HEADER_SIZE as u64));
        let bytes = backend.get_metadata(location.offset, location.size)?;
        let variable = Variable::new(backend, bytes, location, legacy)?;
        Ok(Self { variable })
    }

    pub fn expect_scalar<'a>(&'a self) -> Result<OmFileScalar<'a, Backend>, OmFilesError> {
        if !self.data_type().is_scalar() {
            return Err(OmFilesError::InvalidDataType);
        }
        Ok(OmFileScalar::new(&self.variable))
    }

    pub fn expect_array<'a>(&'a self) -> Result<OmFileArray<'a, Backend>, OmFilesError> {
        let limits = IoLimits::default();
        self.expect_array_with_io_sizes(limits.max, limits.merge)
    }

    /// Set the request size and merge budgets in bytes for this array.
    /// A single chunk and its index entries can exceed these budgets.
    pub fn expect_array_with_io_sizes<'a>(
        &'a self,
        io_size_max: u64,
        io_size_merge: u64,
    ) -> Result<OmFileArray<'a, Backend>, OmFilesError> {
        if !self.data_type().is_array() {
            return Err(OmFilesError::InvalidDataType);
        }
        Ok(OmFileArray {
            variable: &self.variable,
            view: self.variable.view()?,
            scratch: ScratchCache::default(),
            limits: IoLimits {
                max: io_size_max,
                merge: io_size_merge,
            },
        })
    }
}

/// Represents a scalar variable in an OmFile.
pub struct OmFileScalar<'a, Backend> {
    variable: &'a Variable<Backend>,
}

impl<'a, Backend> OmFileScalar<'a, Backend> {
    pub(crate) fn new(variable: &'a Variable<Backend>) -> Self {
        OmFileScalar { variable }
    }
}

impl<'a, Backend> OmFileVariableImpl for OmFileScalar<'a, Backend> {
    type Backend = Backend;

    fn variable(&self) -> &Variable<Backend> {
        self.variable
    }
}

impl<'a, Backend> OmScalarVariableImpl for OmFileScalar<'a, Backend> {}

impl<'a, Backend: OmFileReaderBackend> OmFileReadableImpl<Backend> for OmFileScalar<'a, Backend> {}

/// Represents an array variable in an OmFile.
pub struct OmFileArray<'a, Backend> {
    /// The variable containing metadata and access methods
    variable: &'a Variable<Backend>,
    view: VariableView<'a>,

    limits: IoLimits,
    scratch: ScratchCache,
}

impl<'a, Backend> OmFileVariableImpl for OmFileArray<'a, Backend> {
    type Backend = Backend;

    fn variable(&self) -> &Variable<Backend> {
        self.variable
    }
}

impl<'a, Backend: OmFileReaderBackend> OmFileReadableImpl<Backend> for OmFileArray<'a, Backend> {}

impl<'a, Backend> OmArrayVariableImpl for OmFileArray<'a, Backend> {
    fn view(&self) -> &VariableView<'_> {
        &self.view
    }

    fn limits(&self) -> IoLimits {
        self.limits
    }
}

impl<'a, Backend: OmFileReaderBackend> OmFileArray<'a, Backend> {
    /// Read the selection into a contiguous destination at the given offsets.
    /// The cube dimensions include padding. A later error can leave earlier
    /// chunks in the output.
    pub fn read_into<T: OmFileArrayDataType>(
        &self,
        into: &mut ArrayD<T>,
        dim_read: &[Range<u64>],
        into_cube_offset: &[u64],
        into_cube_dimension: &[u64],
    ) -> Result<(), OmFilesError> {
        let plan =
            self.prepare_read_parameters::<T>(dim_read, into_cube_offset, into_cube_dimension)?;
        self.execute(&plan, into)
    }

    fn execute<T: OmFileArrayDataType>(
        &self,
        plan: &ReadPlan,
        into: &mut ArrayD<T>,
    ) -> Result<(), OmFilesError> {
        let output = into
            .as_slice_mut()
            .ok_or(OmFilesError::ArrayNotContiguous)?;
        plan.check_output(output)?;
        if plan.is_empty() {
            return Ok(());
        }
        let mut scratch = self.scratch.take(plan)?;
        for index in plan.index_reads() {
            let range = index.bytes();
            let len = range.end - range.start;
            let data = self.variable.backend.get_bytes(range.start, len)?;
            for batch in index.batches(checked_read_span(&data, range.start, len)?)? {
                let batch = batch?;
                let range = batch.bytes();
                let len = range.end - range.start;
                let bytes = self.variable.backend.get_bytes(range.start, len)?;
                batch.decode(
                    checked_read_span(&bytes, range.start, len)?,
                    output,
                    &mut scratch,
                )?;
            }
        }
        self.scratch.put(scratch);
        Ok(())
    }

    /// Read one half-open range per dimension into a new row-major array.
    pub fn read<T: OmFileArrayDataType + Clone + Zero>(
        &self,
        dim_read: &[Range<u64>],
    ) -> Result<ArrayD<T>, OmFilesError> {
        let plan = self.contiguous_plan::<T>(dim_read)?;
        let mut out = crate::utils::reader_utils::allocate_array(&plan)?;
        self.execute(&plan, &mut out)?;
        Ok(out)
    }
}

impl OmFileReader<MmapFile> {
    /// Convenience initializer to create an `OmFileReader` from a file path.
    pub fn from_file(file: &str) -> Result<Self, OmFilesError> {
        let file_handle = File::open(file).map_err(|e| OmFilesError::CannotOpenFile {
            filename: file.to_string(),
            errno: e.raw_os_error().unwrap_or(0),
            error: e.to_string(),
        })?;
        Self::from_file_handle(file_handle)
    }

    /// Convenience initializer to create an `OmFileReader` from an existing `FileHandle`.
    pub fn from_file_handle(file_handle: File) -> Result<Self, OmFilesError> {
        let mmap = MmapFile::new(file_handle, FileAccessMode::ReadOnly)
            .map_err(|e| OmFilesError::GenericError(format!("Failed to memory map file: {}", e)))?;
        Self::new(Arc::new(mmap))
    }

    /// On Unix, returns true once the last hard link to the mapped file is removed.
    /// On other platforms, deletion is detected only if querying the open file
    /// returns a not-found error.
    pub fn was_deleted(&self) -> bool {
        self.variable.backend.was_deleted()
    }
}
