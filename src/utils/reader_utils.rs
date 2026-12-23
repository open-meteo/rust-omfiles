use crate::OmOffsetSize;
use crate::errors::OmFilesError;
use crate::traits::OmFileArrayDataType;
use ndarray::{ArrayD, IxDyn};
use num_traits::Zero;
use om_file_format_core::{
    OmError_t,
    array::{ReadPlan, Scratch},
    format::{LEGACY_HEADER_SIZE, TRAILER_SIZE},
};

/// Keep one initialized buffer per variable across array views. Its chunk dimensions and encoding
/// fix the size across selections. Concurrent reads never lock across I/O.
#[derive(Default)]
pub(crate) struct ScratchCache(std::sync::Mutex<Option<Scratch>>);

impl ScratchCache {
    pub fn take(&self, plan: &ReadPlan) -> Result<Scratch, OmFilesError> {
        let cached = self.0.lock().unwrap().take();
        match cached {
            Some(buffer) => Ok(buffer),
            None => Ok(Scratch::new(plan.buffer_size())?),
        }
    }

    pub fn put(&self, buffer: Scratch) {
        *self.0.lock().unwrap() = Some(buffer);
    }
}

/// Only an unrecognized trailer permits fallback to a legacy header.
/// A short backend response or malformed V3 root is an error.
#[inline]
pub(crate) fn root_location(
    bytes: &[u8],
    offset: u64,
) -> Result<Option<OmOffsetSize>, OmFilesError> {
    let trailer = checked_read_span(bytes, offset, TRAILER_SIZE as u64)?;
    let file_size = offset + trailer.len() as u64; // Checked by checked_read_span.
    match OmOffsetSize::from_trailer(trailer) {
        Ok(root) => Ok(Some(root)),
        Err(OmError_t::ERROR_NOT_AN_OM_FILE) if file_size >= LEGACY_HEADER_SIZE as u64 => Ok(None),
        Err(_) => Err(OmFilesError::FileTooSmall),
    }
}

/// Restrict a backend response to the requested span before decoding.
pub(crate) fn checked_read_span(
    bytes: &[u8],
    offset: u64,
    count: u64,
) -> Result<&[u8], OmFilesError> {
    let invalid = || OmFilesError::InvalidBackendRead {
        offset,
        count,
        size: bytes.len(),
    };
    offset.checked_add(count).ok_or_else(invalid)?;
    let count = usize::try_from(count).map_err(|_| invalid())?;
    bytes.get(..count).ok_or_else(invalid)
}

fn layout_error(message: &str) -> OmFilesError {
    OmFilesError::DecoderError(message.into())
}

pub(crate) fn allocate_array<T: OmFileArrayDataType + Zero>(
    plan: &ReadPlan,
) -> Result<ArrayD<T>, OmFilesError> {
    let mut shape = Vec::new();
    shape
        .try_reserve_exact(plan.output_shape().len())
        .map_err(|_| layout_error("Unable to allocate read shape"))?;
    for dimension in plan.output_shape() {
        shape.push(
            usize::try_from(dimension)
                .map_err(|_| layout_error("Dimension exceeds addressable memory"))?,
        );
    }
    let mut values = Vec::new();
    values
        .try_reserve_exact(plan.output_len())
        .map_err(|_| layout_error("Unable to allocate read output"))?;
    values.resize_with(plan.output_len(), T::zero);
    ArrayD::from_shape_vec(IxDyn(&shape), values)
        .map_err(|_| layout_error("Invalid read output shape"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backend_span_never_exceeds_response_or_request() {
        assert!(checked_read_span(&[1, 2], 0, 3).is_err());
        assert!(checked_read_span(&[1, 2], u64::MAX, 2).is_err());
        assert_eq!(checked_read_span(&[1, 2, 3], 20, 2).unwrap(), &[1, 2]);
        assert_eq!(checked_read_span(&[], 0, 0).unwrap(), &[]);
    }
}
