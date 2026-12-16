//! Async reader related structs for OmFiles.

use crate::OmOffsetSize;
use crate::errors::OmFilesError;
use crate::reader::OmFileScalar;
use crate::traits::{
    OmArrayVariableImpl, OmFileArrayDataType, OmFileAsyncReadableImpl, OmFileReaderBackendAsync,
    OmFileVariable, OmFileVariableImpl,
};
use crate::utils::reader_utils::{checked_read_span, legacy_variable, root_location};
use crate::variable::Variable;
use async_lock::Semaphore;
use futures_util::{StreamExt, stream::FuturesOrdered};
use ndarray::ArrayD;
use num_traits::Zero;
use om_file_format_core::{
    array::{IoLimits, ReadPlan, Scratch},
    format::{LEGACY_HEADER_SIZE, TRAILER_SIZE},
};
use std::num::NonZeroUsize;
use std::ops::Range;
use std::sync::Arc;

/// Represents any variable in an OmFile and allows access to it via an async backend.
pub struct OmFileReaderAsync<Backend> {
    /// The backend that provides asynchronous data access
    backend: Arc<Backend>,
    variable: Variable,
}

impl<Backend> OmFileReaderAsync<Backend> {
    /// Borrow the backend used to open this reader.
    pub fn backend(&self) -> &Backend {
        &self.backend
    }

    /// Consume the reader and recover its shared backend handle.
    pub fn into_backend(self) -> Arc<Backend> {
        self.backend
    }
}

impl<Backend: OmFileReaderBackendAsync> OmFileVariableImpl for OmFileReaderAsync<Backend> {
    fn variable(&self) -> &Variable {
        &self.variable
    }
}

impl<Backend: OmFileReaderBackendAsync> OmFileAsyncReadableImpl<Backend>
    for OmFileReaderAsync<Backend>
{
    async fn new_from_offset(
        &self,
        offset_size: OmOffsetSize,
    ) -> Result<OmFileReaderAsync<Backend>, OmFilesError> {
        let variable = create_variable_from_offset(&self.backend, &offset_size).await?;
        Ok(OmFileReaderAsync {
            backend: self.backend.clone(),
            variable,
        })
    }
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
        let variable = match root {
            Some(location) => create_variable_from_offset(&backend, &location).await?,
            None => legacy_variable(
                &backend
                    .get_bytes_async(0, LEGACY_HEADER_SIZE as u64)
                    .await?,
            )?,
        };
        Ok(Self { backend, variable })
    }

    pub fn expect_scalar<'a>(&'a self) -> Result<OmFileScalar<'a, Backend>, OmFilesError> {
        if !self.data_type().is_scalar() {
            return Err(OmFilesError::InvalidDataType);
        }
        Ok(OmFileScalar::new(&self.backend, &self.variable))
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
            backend: &self.backend,
            variable: &self.variable,
            semaphore: Semaphore::new(16),
            max_concurrency: 16,
            limits: IoLimits {
                max: io_size_max,
                merge: io_size_merge,
            },
        })
    }
}

/// Represents an array variable in an OmFile and allows access to it via an async backend.
pub struct OmFileAsyncArray<'a, Backend> {
    /// The backend that provides asynchronous data access
    backend: &'a Arc<Backend>,
    /// Container for variable metadata and raw data
    variable: &'a Variable,
    /// Maximum number of concurrent data fetching operations
    semaphore: Semaphore,
    max_concurrency: usize,

    limits: IoLimits,
}

impl<'a, Backend: OmFileReaderBackendAsync> OmFileVariableImpl for OmFileAsyncArray<'a, Backend> {
    fn variable(&self) -> &Variable {
        self.variable
    }
}

impl<'a, Backend: OmFileReaderBackendAsync> OmFileAsyncReadableImpl<Backend>
    for OmFileAsyncArray<'a, Backend>
{
    async fn new_from_offset(
        &self,
        offset: OmOffsetSize,
    ) -> Result<OmFileReaderAsync<Backend>, OmFilesError> {
        let variable = create_variable_from_offset(self.backend, &offset).await?;
        Ok(OmFileReaderAsync {
            backend: self.backend.clone(),
            variable,
        })
    }
}

impl<'a, Backend: OmFileReaderBackendAsync> OmArrayVariableImpl for OmFileAsyncArray<'a, Backend> {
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
        let mut scratch = Scratch::new(plan.buffer_size())?;
        for index in plan.index_reads() {
            let range = index.bytes();
            let len = range.end - range.start;
            let table = {
                let _permit = self.semaphore.acquire().await;
                self.backend.get_bytes_async(range.start, len).await?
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

        Ok(())
    }
}

/// Fetch one bounded metadata record.
async fn create_variable_from_offset<Backend: OmFileReaderBackendAsync>(
    backend: &Arc<Backend>,
    offset_size: &OmOffsetSize,
) -> Result<Variable, OmFilesError> {
    let var_data = backend
        .get_bytes_async(offset_size.offset, offset_size.size)
        .await?;
    let var_data = checked_read_span(&var_data, offset_size.offset, offset_size.size)?;
    Variable::new(var_data, offset_size.offset)
}
