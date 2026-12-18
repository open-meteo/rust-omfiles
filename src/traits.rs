//! All traits related to the Open-Meteo file format.
use crate::OmDataType;
use crate::errors::OmFilesError;
use crate::reader::OmFileReader;
use crate::reader_async::OmFileReaderAsync;
pub use crate::variable::MetadataBytes;
use crate::variable::{OmOffsetSize, Variable};
use om_file_format_core::array::{Element, IoLimits, ReadPlan};
#[cfg(feature = "metadata-tree")]
use std::collections::HashMap;
use std::future::Future;
use std::ops::{Deref, Range};

pub(crate) mod scalar_sealed {
    pub trait ScalarSealed {}
}

/// Numeric primitive types supported in OM arrays.
///
/// This trait is sealed: external implementations are not supported because the
/// decoder requires an exact primitive representation and valid bit patterns.
pub trait OmFileArrayDataType: Element {
    const DATA_TYPE_ARRAY: OmDataType;
}

/// Types supported as scalars: fixed-width integers, `f32`, `f64`, and `String`.
///
/// This trait is sealed; the crate also implements it for its internal group
/// marker. Downstream crates cannot add implementations.
pub trait OmFileScalarDataType: Default + scalar_sealed::ScalarSealed {
    const DATA_TYPE_SCALAR: OmDataType;

    /// Decode a scalar from bytes without requiring input alignment.
    ///
    /// Numeric implementations read a little-endian prefix and ignore trailing
    /// bytes. Strings use lossy UTF-8 decoding.
    ///
    /// # Panics
    /// Numeric implementations panic if fewer than `size_of::<Self>()` bytes
    /// are supplied. The internal group marker requires an empty slice.
    fn from_raw_bytes(bytes: &[u8]) -> Self;

    /// Invoke a callback with the scalar's encoded bytes.
    ///
    /// Numeric bytes are little-endian and aligned to eight bytes.
    /// Strings expose UTF-8 bytes and groups expose none.
    fn with_raw_bytes<T, F>(&self, f: F) -> T
    where
        F: FnOnce(&[u8]) -> T;
}

/// A trait for writing byte data synchronously to different storage backends.
pub trait OmFileWriterBackend {
    /// Write bytes at the current position to the backend.
    fn write(&mut self, data: &[u8]) -> Result<(), OmFilesError>;

    /// Synchronize the backend's data to disk.
    fn synchronize(&self) -> Result<(), OmFilesError>;
}

/// A trait for reading byte data synchronously from different storage backends.
pub trait OmFileReaderBackend: Send + Sync {
    /// The type of byte container returned by [`get_bytes`](Self::get_bytes).
    ///
    /// For zero-copy backends (like memory-mapped files), this is typically `&[u8]`.
    /// For I/O-based backends, this is typically `Vec<u8>`.
    type Bytes<'a>: Deref<Target = [u8]> + Send + Sync
    where
        Self: 'a;

    /// Returns the total size of the data source in bytes.
    fn count(&self) -> usize;

    /// Prefetch data for future access. E.g. madvice on memory mapped files
    fn prefetch_data(&self, offset: usize, count: usize);

    /// Returns a container of bytes from the backend.
    /// This might be a borrowed slice for zero-copy backends (like mmap)
    /// or an owned `Vec<u8>` for others (like file IO).
    fn get_bytes(&self, offset: u64, count: u64) -> Result<Self::Bytes<'_>, OmFilesError>;

    /// Return storage that a reader can retain for the life of a variable.
    /// Backends with temporary buffers copy by default. Stable or owned
    /// storage can be shared instead.
    fn get_metadata(&self, offset: u64, count: u64) -> Result<MetadataBytes<Self>, OmFilesError> {
        let data = self.get_bytes(offset, count)?;
        let bytes = crate::utils::reader_utils::checked_read_span(&data, offset, count)?;
        let mut owned = Vec::new();
        owned.try_reserve_exact(bytes.len()).map_err(|_| {
            OmFilesError::DecoderError("Unable to allocate variable metadata".into())
        })?;
        owned.extend_from_slice(bytes);
        Ok(MetadataBytes::Response(Box::new(owned)))
    }
}

/// A trait for reading byte data asynchronously from different storage backends.
pub trait OmFileReaderBackendAsync: Send + Sync {
    /// The owned byte container returned by [`get_bytes_async`](Self::get_bytes_async).
    type Bytes: Deref<Target = [u8]> + Send + Sync + 'static;

    /// Length in bytes
    fn count_async(&self) -> usize;

    fn get_bytes_async(
        &self,
        _offset: u64,
        _count: u64,
    ) -> impl Future<Output = Result<Self::Bytes, OmFilesError>> + Send;

    /// Retain the owned response without copying its contents.
    fn get_metadata_async(
        &self,
        offset: u64,
        count: u64,
    ) -> impl Future<Output = Result<MetadataBytes<Self>, OmFilesError>> + Send {
        async move {
            let bytes = self.get_bytes_async(offset, count).await?;
            Ok(MetadataBytes::Response(Box::new(bytes)))
        }
    }
}

pub(crate) trait OmFileVariableImpl {
    type Backend;
    fn variable(&self) -> &Variable<Self::Backend>;
}

/// Represents any variable within an OM file structure.
///
/// OM files contain hierarchical variable structures where each variable
/// can contain metadata, data, and child variables. This trait provides
/// access to common variable properties.
///
/// # Variable Types
///
/// Variables can be:
/// - **Scalar variables**: Single values (integers, floats, strings)
/// - **Array variables**: Multi-dimensional arrays with compression
/// - **Group variables**: Containers holding only children but no data
pub trait OmFileVariable {
    /// Returns the data type of this variable.
    fn data_type(&self) -> OmDataType;
    /// Returns the variable's name, if it has one.
    fn name(&self) -> &str;
    /// Returns the number of direct child variables.
    fn number_of_children(&self) -> u32;
}

// Blanket implementation of OmFileVariable for types implementing OmFileVariableImpl
impl<T: OmFileVariableImpl> OmFileVariable for T {
    fn data_type(&self) -> OmDataType {
        self.variable().data_type
    }

    fn name(&self) -> &str {
        self.variable().name()
    }

    fn number_of_children(&self) -> u32 {
        self.variable().children.len() as u32
    }
}

pub(crate) trait OmScalarVariableImpl: OmFileVariableImpl + OmFileVariable {
    /// Read a scalar value of the specified type
    fn read_scalar<T: OmFileScalarDataType>(&self) -> Option<T> {
        let view = self.variable().view().ok()?;
        if T::DATA_TYPE_SCALAR != OmDataType::from_core(view.data_type()) {
            return None;
        }

        view.scalar().map(T::from_raw_bytes)
    }
}

/// A scalar variable in an OmFile.
pub trait OmScalarVariable {
    /// Read a scalar value of the specified type
    fn read_scalar<T: OmFileScalarDataType>(&self) -> Option<T>;
}

// Blanket implementation of OmScalarVariable
impl<T: OmScalarVariableImpl> OmScalarVariable for T {
    fn read_scalar<U: OmFileScalarDataType>(&self) -> Option<U> {
        OmScalarVariableImpl::read_scalar(self)
    }
}

pub(crate) trait OmArrayVariableImpl: OmFileVariableImpl + Sized {
    fn limits(&self) -> IoLimits;
    fn view(&self) -> &om_file_format_core::format::VariableView<'_>;

    fn array_view<T: OmFileArrayDataType>(
        &self,
    ) -> Result<om_file_format_core::format::VariableView<'_>, OmFilesError> {
        let view = self.view();
        if T::ARRAY_TYPE != view.data_type() {
            return Err(OmFilesError::InvalidDataType);
        }
        Ok(*view)
    }

    fn contiguous_plan<T: OmFileArrayDataType>(
        &self,
        ranges: &[Range<u64>],
    ) -> Result<ReadPlan, OmFilesError> {
        if ranges.is_empty() || ranges.len() != self.get_dimensions().len() {
            return Err(OmFilesError::MismatchingCubeDimensionLength);
        }
        Ok(ReadPlan::contiguous(
            self.array_view::<T>()?,
            ranges,
            self.limits(),
        )?)
    }

    fn prepare_read_parameters<U: OmFileArrayDataType>(
        &self,
        dim_read: &[Range<u64>],
        into_cube_offset: &[u64],
        into_cube_dimension: &[u64],
    ) -> Result<ReadPlan, OmFilesError> {
        let view = self.array_view::<U>()?;
        let rank = dim_read.len();
        if rank != self.get_dimensions().len()
            || rank != into_cube_offset.len()
            || rank != into_cube_dimension.len()
        {
            return Err(OmFilesError::MismatchingCubeDimensionLength);
        }

        Ok(ReadPlan::new(
            view,
            dim_read,
            into_cube_offset,
            into_cube_dimension,
            self.limits(),
        )?)
    }
}

/// An array variable in an OmFile.
pub trait OmArrayVariable {
    /// Returns the compression type of the variable
    fn compression(&self) -> crate::OmCompressionType;
    /// Returns the scale factor of the variable
    fn scale_factor(&self) -> f32;
    /// Returns the add offset of the variable
    fn add_offset(&self) -> f32;
    /// Returns the dimensions of the variable
    fn get_dimensions(&self) -> &[u64];
    /// Returns the chunk dimensions of the variable
    fn get_chunk_dimensions(&self) -> &[u64];
}

// Blanket implementation of OmArrayVariable for types implementing OmArrayVariableImpl
impl<T: OmArrayVariableImpl> OmArrayVariable for T {
    /// Returns the compression type of the variable
    fn compression(&self) -> crate::OmCompressionType {
        crate::OmCompressionType::from_core(self.view().compression())
    }

    /// Returns the scale factor of the variable
    fn scale_factor(&self) -> f32 {
        self.view().scale_factor()
    }

    /// Returns the add offset of the variable
    fn add_offset(&self) -> f32 {
        self.view().add_offset()
    }

    /// Returns the dimensions of the variable
    fn get_dimensions(&self) -> &[u64] {
        self.variable().dimensions()
    }

    /// Returns the chunk dimensions of the variable
    fn get_chunk_dimensions(&self) -> &[u64] {
        self.variable().chunks()
    }
}

pub(crate) trait OmFileReadableImpl<Backend: OmFileReaderBackend>:
    OmFileVariableImpl<Backend = Backend> + OmFileVariable
{
    fn new_from_offset(
        &self,
        offset_size: OmOffsetSize,
    ) -> Result<OmFileReader<Backend>, OmFilesError> {
        OmFileReader::from_location(self.variable().backend.clone(), Some(offset_size))
    }

    fn get_child_by_index(&self, index: u32) -> Option<OmFileReader<Backend>> {
        let offset_size = self.variable().children.get(index as usize)?.clone();
        self.new_from_offset(offset_size).ok()
    }

    fn get_child_by_name(&self, name: &str) -> Option<OmFileReader<Backend>> {
        for i in 0..self.number_of_children() {
            let child = self.get_child_by_index(i);
            if let Some(child) = child
                && child.name() == name
            {
                return Some(child);
            }
        }
        None
    }

    #[cfg(feature = "metadata-tree")]
    fn collect_variable_metadata(
        &self,
        mut current_path: Vec<String>,
        result: &mut HashMap<String, OmOffsetSize>,
    ) {
        let name = self.name();

        // TODO: This requires for paths to be unique
        current_path.push(format!("/{}", name));
        // Create hierarchical key
        let path_str = current_path.join("");
        result.insert(path_str, self.variable().location.clone());

        let num_children = self.number_of_children();
        for i in 0..num_children {
            if let Some(child) = self.get_child_by_index(i) {
                child.collect_variable_metadata(current_path.clone(), result);
            }
        }
    }
}

/// Provides navigation capabilities for hierarchical OM file structures.
///
/// This trait allows traversing the variable tree, accessing child variables,
/// and collecting metadata about the entire structure. It's the main interface
/// for exploring OM file contents.
pub trait OmFileReadable<Backend: OmFileReaderBackend>: OmFileVariable {
    /// Returns a reader for the child variable at the specified index.
    ///
    /// Child indices are zero-based and must be less than [`number_of_children()`](OmFileVariable::number_of_children).
    fn get_child_by_index(&self, index: u32) -> Option<OmFileReader<Backend>>;

    /// Returns a reader for the child variable with the specified name.
    ///
    /// Child names are case-sensitive and must match exactly.
    fn get_child_by_name(&self, name: &str) -> Option<OmFileReader<Backend>>;
}

impl<T, Backend> OmFileReadable<Backend> for T
where
    T: OmFileReadableImpl<Backend>,
    Backend: OmFileReaderBackend,
{
    fn get_child_by_index(&self, index: u32) -> Option<OmFileReader<Backend>> {
        OmFileReadableImpl::get_child_by_index(self, index)
    }

    fn get_child_by_name(&self, name: &str) -> Option<OmFileReader<Backend>> {
        OmFileReadableImpl::get_child_by_name(self, name)
    }
}

#[cfg(feature = "metadata-tree")]
pub trait OmFileVariableMetadataTree<Backend: OmFileReaderBackend> {
    /// Collects metadata for all variables in the hierarchy.
    ///
    /// This method traverses the entire variable tree and returns a mapping
    /// from hierarchical variable paths to their storage locations. The paths
    /// use forward slashes as separators (e.g., "root/group1/variable2").
    ///
    /// # Performance Notes
    ///
    /// This operation requires traversing the entire variable tree, so it's
    /// recommended to ensure variable metadata is cached or stored efficiently
    /// in the backend.
    fn _get_flat_variable_metadata(&self) -> HashMap<String, OmOffsetSize>;

    /// Creates a reader for a variable at a specific storage location.
    ///
    /// This is typically used internally when navigating the variable hierarchy,
    /// but can also be used to directly access variables when their storage
    /// locations are known.
    fn _init_child_from_offset_size(
        &self,
        offset_size: OmOffsetSize,
    ) -> Result<OmFileReader<Backend>, OmFilesError>;
}

#[cfg(feature = "metadata-tree")]
impl<T, Backend> OmFileVariableMetadataTree<Backend> for T
where
    T: OmFileReadableImpl<Backend>,
    Backend: OmFileReaderBackend,
{
    fn _get_flat_variable_metadata(&self) -> HashMap<String, OmOffsetSize> {
        let mut result = HashMap::new();
        self.collect_variable_metadata(Vec::new(), &mut result);
        result
    }

    fn _init_child_from_offset_size(
        &self,
        offset_size: OmOffsetSize,
    ) -> Result<OmFileReader<Backend>, OmFilesError> {
        OmFileReadableImpl::new_from_offset(self, offset_size)
    }
}

pub(crate) trait OmFileAsyncReadableImpl<Backend: OmFileReaderBackendAsync>:
    OmFileVariableImpl<Backend = Backend> + OmFileVariable
{
    async fn new_from_offset(
        &self,
        offset_size: OmOffsetSize,
    ) -> Result<OmFileReaderAsync<Backend>, OmFilesError> {
        OmFileReaderAsync::from_location(self.variable().backend.clone(), Some(offset_size)).await
    }

    async fn get_child_by_index(&self, index: u32) -> Option<OmFileReaderAsync<Backend>> {
        let offset_size = self.variable().children.get(index as usize)?.clone();
        self.new_from_offset(offset_size).await.ok()
    }

    async fn get_child_by_name(&self, name: &str) -> Option<OmFileReaderAsync<Backend>> {
        for i in 0..self.number_of_children() {
            let child = self.get_child_by_index(i).await;
            if let Some(child) = child
                && child.name() == name
            {
                return Some(child);
            }
        }
        None
    }
}

/// Provides navigation capabilities for hierarchical OM file structures in asynchronous contexts.
///
/// This trait allows traversing the variable tree, accessing child variables,
/// and collecting metadata about the entire structure. It's the main interface
/// for exploring OM file contents in asynchronous environments.
pub trait OmFileAsyncReadable<Backend: OmFileReaderBackendAsync>: OmFileVariable {
    /// Returns a reader for the child variable at the specified index.
    ///
    /// Child indices are zero-based and must be less than [`number_of_children()`](OmFileVariable::number_of_children).
    fn get_child_by_index(
        &self,
        index: u32,
    ) -> impl Future<Output = Option<OmFileReaderAsync<Backend>>>;

    /// Returns a reader for the child variable with the specified name.
    ///
    /// Child names are case-sensitive and must match exactly.
    fn get_child_by_name(
        &self,
        name: &str,
    ) -> impl Future<Output = Option<OmFileReaderAsync<Backend>>>;
}

// Blanket implementation for any OmFileReaderBackendAsync
impl<T, Backend> OmFileAsyncReadable<Backend> for T
where
    T: OmFileAsyncReadableImpl<Backend>,
    Backend: OmFileReaderBackendAsync,
{
    async fn get_child_by_index(&self, index: u32) -> Option<OmFileReaderAsync<Backend>> {
        OmFileAsyncReadableImpl::get_child_by_index(self, index).await
    }

    async fn get_child_by_name(&self, name: &str) -> Option<OmFileReaderAsync<Backend>> {
        OmFileAsyncReadableImpl::get_child_by_name(self, name).await
    }
}
