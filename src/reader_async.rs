//! Async reader related structs for OmFiles.

use crate::OmOffsetSize;
use crate::errors::OmFilesError;
use crate::reader::OmFileScalar;
use crate::traits::{
    OmArrayVariableImpl, OmFileArrayDataType, OmFileAsyncReadableImpl, OmFileReaderBackendAsync,
    OmFileVariable, OmFileVariableImpl,
};
use crate::utils::byte_range::checked_byte_range;
use crate::utils::reader_utils::{ScratchCache, checked_read_span, root_location};
use crate::variable::Variable;
use async_lock::Semaphore;
use futures_util::{StreamExt, stream::FuturesOrdered};
use ndarray::ArrayD;
use num_traits::Zero;
use om_file_format_core::{
    array::{IoLimits, ReadPlan},
    format::{LEGACY_HEADER_SIZE, TRAILER_SIZE, VariableView},
};
use std::num::NonZeroUsize;
use std::ops::Range;
use std::sync::Arc;

/// Represents any variable in an OmFile and allows access to it via an async backend.
pub struct OmFileReaderAsync<Backend> {
    variable: Variable<Backend>,
}

impl<Backend> OmFileReaderAsync<Backend> {
    /// Borrow the backend used to open this reader.
    pub fn backend(&self) -> &Backend {
        &self.variable.backend
    }

    /// Consume the reader and recover its shared backend handle.
    pub fn into_backend(self) -> Arc<Backend> {
        self.variable.backend
    }
}

impl<Backend: OmFileReaderBackendAsync> OmFileVariableImpl for OmFileReaderAsync<Backend> {
    type Backend = Backend;

    fn variable(&self) -> &Variable<Backend> {
        &self.variable
    }
}

impl<Backend: OmFileReaderBackendAsync> OmFileAsyncReadableImpl<Backend>
    for OmFileReaderAsync<Backend>
{
}

impl<Backend: OmFileReaderBackendAsync> OmFileReaderAsync<Backend> {
    /// Open the V3 root or the header variable of a V1 or V2 file.
    pub async fn new(backend: Arc<Backend>) -> Result<Self, OmFilesError> {
        let offset = backend
            .count_async()
            .checked_sub(TRAILER_SIZE)
            .ok_or(OmFilesError::FileTooSmall)? as u64;
        let root = {
            let bytes = backend.get_bytes_async(offset, TRAILER_SIZE as u64).await?;
            root_location(&bytes, offset)?
        };
        Self::from_location(backend, root).await
    }

    pub(crate) async fn from_location(
        backend: Arc<Backend>,
        root: Option<OmOffsetSize>,
    ) -> Result<Self, OmFilesError> {
        let legacy = root.is_none();
        let location = root.unwrap_or_else(|| OmOffsetSize::new(0, LEGACY_HEADER_SIZE as u64));
        let bytes = backend
            .get_metadata_async(location.offset, location.size)
            .await?;
        let variable = Variable::new(backend, bytes, location, legacy)?;
        Ok(Self { variable })
    }

    pub fn expect_scalar<'a>(&'a self) -> Result<OmFileScalar<'a, Backend>, OmFilesError> {
        if !self.data_type().is_scalar() {
            return Err(OmFilesError::InvalidDataType);
        }
        Ok(OmFileScalar::new(&self.variable))
    }

    pub fn expect_array<'a>(&'a self) -> Result<OmFileAsyncArray<'a, Backend>, OmFilesError> {
        let limits = IoLimits::default();
        self.expect_array_with_io_sizes(limits.max, limits.merge)
    }

    /// Set the request size and merge budgets in bytes for this array.
    /// A single chunk and its index entries can exceed these budgets.
    pub fn expect_array_with_io_sizes<'a>(
        &'a self,
        io_size_max: u64,
        io_size_merge: u64,
    ) -> Result<OmFileAsyncArray<'a, Backend>, OmFilesError> {
        if !self.data_type().is_array() {
            return Err(OmFilesError::InvalidDataType);
        }
        Ok(OmFileAsyncArray {
            variable: &self.variable,
            view: self.variable.view()?,
            semaphore: Semaphore::new(16),
            max_concurrency: 16,
            scratch: ScratchCache::default(),
            limits: IoLimits {
                max: io_size_max,
                merge: io_size_merge,
            },
        })
    }
}

/// Represents an array variable in an OmFile and allows access to it via an async backend.
pub struct OmFileAsyncArray<'a, Backend> {
    /// Container for variable metadata and raw data
    variable: &'a Variable<Backend>,
    view: VariableView<'a>,
    /// Maximum number of concurrent data fetching operations
    semaphore: Semaphore,
    max_concurrency: usize,

    limits: IoLimits,
    scratch: ScratchCache,
}

impl<'a, Backend: OmFileReaderBackendAsync> OmFileVariableImpl for OmFileAsyncArray<'a, Backend> {
    type Backend = Backend;

    fn variable(&self) -> &Variable<Backend> {
        self.variable
    }
}

impl<'a, Backend: OmFileReaderBackendAsync> OmFileAsyncReadableImpl<Backend>
    for OmFileAsyncArray<'a, Backend>
{
}

impl<'a, Backend: OmFileReaderBackendAsync> OmArrayVariableImpl for OmFileAsyncArray<'a, Backend> {
    fn view(&self) -> &VariableView<'_> {
        &self.view
    }

    fn limits(&self) -> IoLimits {
        self.limits
    }
}

impl<'a, Backend: OmFileReaderBackendAsync> OmFileAsyncArray<'a, Backend> {
    /// Sets the maximum number of concurrent fetch operations.
    /// # Parameters
    /// - `max_concurrency`: The maximum number of concurrent operations (must be > 0)
    pub fn set_max_concurrency(&mut self, max_concurrency: NonZeroUsize) {
        self.semaphore = Semaphore::new(max_concurrency.get());
        self.max_concurrency = max_concurrency.get();
    }

    /// Read one half-open range per dimension into a new row-major array.
    /// The array handle supplies the I/O limits and concurrency setting.
    pub async fn read<T: OmFileArrayDataType + Clone + Zero>(
        &self,
        dim_read: &[Range<u64>],
    ) -> Result<ArrayD<T>, OmFilesError> {
        let plan = self.contiguous_plan::<T>(dim_read)?;
        let mut out = crate::utils::reader_utils::allocate_array(&plan)?;
        self.execute(&plan, &mut out).await?;
        Ok(out)
    }

    /// Read the selection into a contiguous destination at the given offsets.
    /// The cube dimensions describe the entire destination, including padding.
    /// Requests can run concurrently. Decoding follows file order, so a later
    /// error can leave earlier chunks in the output.
    pub async fn read_into<T: OmFileArrayDataType>(
        &self,
        into: &mut ArrayD<T>,
        dim_read: &[Range<u64>],
        into_cube_offset: &[u64],
        into_cube_dimension: &[u64],
    ) -> Result<(), OmFilesError> {
        let plan =
            self.prepare_read_parameters::<T>(dim_read, into_cube_offset, into_cube_dimension)?;
        self.execute(&plan, into).await
    }

    async fn execute<T: OmFileArrayDataType>(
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
        let shared = self.variable.shared_file();
        for index in plan.index_reads() {
            let range = index.bytes();
            let len = range.end - range.start;
            // The mapping already contains the index and payloads. Fetching
            // them through the async backend would schedule and copy each one.
            if let Some(file) = shared {
                let table = &file[checked_byte_range(range.start, len, file.len())?];
                for batch in index.batches(table)? {
                    let batch = batch?;
                    let range = batch.bytes();
                    let span = checked_byte_range(range.start, range.end - range.start, file.len())
                        .map_err(|e| OmFilesError::TaskError(e.to_string()))?;
                    batch.decode(&file[span], output, &mut scratch)?;
                }
                continue;
            }

            let table = {
                let _permit = self.semaphore.acquire().await;
                self.variable
                    .backend
                    .get_bytes_async(range.start, len)
                    .await?
            };
            let mut batches = index.batches(checked_read_span(&table, range.start, len)?)?;
            // Each operation buffers at most one window of ordered results.
            // The semaphore also bounds fetches across simultaneous reads.
            // Dropping this stream cancels its outstanding backend futures.
            let mut pending = FuturesOrdered::new();
            loop {
                for batch in batches.by_ref().take(self.max_concurrency - pending.len()) {
                    pending.push_back(async move {
                        let batch = batch?;
                        let range = batch.bytes();
                        let _permit = self.semaphore.acquire().await;
                        let bytes = self
                            .variable
                            .backend
                            .get_bytes_async(range.start, range.end - range.start)
                            .await
                            .map_err(|e| OmFilesError::TaskError(e.to_string()))?;
                        Ok::<_, OmFilesError>((batch, bytes))
                    });
                }
                let Some(result) = pending.next().await else {
                    break;
                };
                let (batch, bytes) = result?;
                let range = batch.bytes();
                batch.decode(
                    checked_read_span(&bytes, range.start, range.end - range.start)?,
                    output,
                    &mut scratch,
                )?;
            }
        }

        self.scratch.put(scratch);
        Ok(())
    }
}
