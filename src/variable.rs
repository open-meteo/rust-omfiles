//! A reader retains storage and offsets. Typed views borrow from the reader.
use crate::{
    OmDataType, OmFilesError,
    utils::{
        byte_range::checked_byte_range,
        reader_utils::{ScratchCache, checked_read_span},
    },
};
pub use om_file_format_core::format::FileRange as OmOffsetSize;
use om_file_format_core::{
    OmHeaderType_t,
    format::{self, VariableView},
};
use std::{
    ops::{Deref, Range},
    sync::Arc,
};

/// Storage retained by a variable. Its contents must remain stable for the
/// lifetime of the reader. The reader validates the requested range in both cases.
pub enum MetadataBytes<Backend: ?Sized> {
    /// Borrow the complete file from the reader's backend without issuing I/O.
    Shared(fn(&Backend) -> &[u8]),
    /// A response beginning at the requested offset.
    Response(Box<dyn Deref<Target = [u8]> + Send + Sync>),
}

impl<Backend: ?Sized> MetadataBytes<Backend> {
    fn bytes<'a>(
        &'a self,
        backend: &'a Backend,
        location: &OmOffsetSize,
    ) -> Result<&'a [u8], OmFilesError> {
        let OmOffsetSize { offset, size } = *location;
        match self {
            Self::Shared(file) => {
                let bytes = file(backend);
                Ok(&bytes[checked_byte_range(offset, size, bytes.len())?])
            }
            Self::Response(bytes) => checked_read_span(bytes, offset, size),
        }
    }
}

pub(crate) struct Variable<Backend> {
    pub(crate) backend: Arc<Backend>,
    pub(crate) location: OmOffsetSize,
    record: MetadataBytes<Backend>,
    pub(crate) scratch: ScratchCache,
    name: Range<usize>,
    pub(crate) data_type: OmDataType,
    pub(crate) children: Vec<OmOffsetSize>,
    axes: Vec<u64>,
}

impl<Backend> Variable<Backend> {
    pub(crate) fn new(
        backend: Arc<Backend>,
        record: MetadataBytes<Backend>,
        location: OmOffsetSize,
        legacy: bool,
    ) -> Result<Self, OmFilesError> {
        let data = record.bytes(&backend, &location)?;
        if legacy && format::header_type(data) != OmHeaderType_t::OM_HEADER_LEGACY {
            return Err(OmFilesError::NotAnOmFile);
        }
        let view = VariableView::parse(data)?;
        let name = data
            .subslice_range(view.name())
            .expect("name is part of the validated record");
        let data_type = OmDataType::from_core(view.data_type());
        // Keep indexed lookup constant-time without revalidating all siblings.
        let mut children = Vec::new();
        children
            .try_reserve_exact(view.child_sizes().len())
            .map_err(allocation_error)?;
        children.extend(
            view.child_offsets()
                .iter()
                .zip(view.child_sizes().iter())
                .map(|(offset, size)| OmOffsetSize::new(offset, size)),
        );
        // The public slice API requires native, aligned integers even for unaligned records.
        let mut axes = Vec::new();
        axes.try_reserve_exact(view.dimensions().len() * 2)
            .map_err(allocation_error)?;
        axes.extend(view.dimensions().iter());
        axes.extend(view.chunks().iter());
        Ok(Self {
            backend,
            location,
            record,
            scratch: ScratchCache::default(),
            name: name.into(),
            data_type,
            children,
            axes,
        })
    }

    pub fn shared_file(&self) -> Option<&[u8]> {
        match &self.record {
            MetadataBytes::Shared(file) => Some(file(&self.backend)),
            MetadataBytes::Response(_) => None,
        }
    }

    pub fn name(&self) -> &str {
        self.record
            .bytes(&self.backend, &self.location)
            .ok()
            .and_then(|bytes| bytes.get(self.name.clone()))
            .and_then(|name| str::from_utf8(name).ok())
            .unwrap_or_default()
    }

    pub fn dimensions(&self) -> &[u64] {
        &self.axes[..self.axes.len() / 2]
    }

    pub fn chunks(&self) -> &[u64] {
        &self.axes[self.axes.len() / 2..]
    }

    pub fn view(&self) -> Result<VariableView<'_>, OmFilesError> {
        Ok(VariableView::parse(
            self.record.bytes(&self.backend, &self.location)?,
        )?)
    }
}

fn allocation_error(_: std::collections::TryReserveError) -> OmFilesError {
    OmFilesError::DecoderError("Unable to allocate variable metadata".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn truncated_metadata_is_rejected() {
        for length in 0..8 {
            let data = MetadataBytes::Response(Box::new(vec![0; length]));
            let range = OmOffsetSize::new(0, length as u64);
            assert!(Variable::new(Arc::new(()), data, range, false).is_err());
        }
    }

    #[test]
    fn metadata_is_limited_to_the_requested_range() {
        let location = OmOffsetSize::new(1, 2);
        let backend = [0, 1, 2, 3];
        let file = MetadataBytes::Shared(|file: &[u8; 4]| file);
        let response = MetadataBytes::Response(Box::new(vec![1, 2, 3]));
        for storage in [file, response] {
            assert_eq!(storage.bytes(&backend, &location).unwrap(), &[1, 2]);
            assert!(storage.bytes(&backend, &OmOffsetSize::new(1, 4)).is_err());
            assert!(
                storage
                    .bytes(&backend, &OmOffsetSize::new(u64::MAX, 2))
                    .is_err()
            );
        }
    }
}
