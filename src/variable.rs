//! Owned metadata for reader handles. No backend borrow survives construction.
use crate::OmFilesError;
pub use om_file_format_core::format::FileRange as OmOffsetSize;
use om_file_format_core::format::{OwnedVariable, VariableView};

#[derive(Debug)]
pub(crate) struct Variable {
    #[cfg(feature = "metadata-tree")]
    pub(crate) location: OmOffsetSize,
    record: OwnedVariable,
    // Dimensions followed by chunk dimensions of the same rank. The wire
    // fields can be unaligned, but callers need aligned u64 slices.
    axes: Vec<u64>,
}

impl Variable {
    #[inline]
    pub(crate) fn new(data: &[u8], _offset: u64) -> Result<Self, OmFilesError> {
        let view = VariableView::parse(data)?;
        let mut axes = Vec::new();
        axes.try_reserve_exact(view.dimensions().len() + view.chunks().len())
            .map_err(allocation_error)?;
        axes.extend(view.dimensions().iter());
        axes.extend(view.chunks().iter());
        Ok(Self {
            #[cfg(feature = "metadata-tree")]
            location: OmOffsetSize::new(_offset, data.len() as u64),
            record: view.try_to_owned().map_err(allocation_error)?,
            axes,
        })
    }

    pub fn dimensions(&self) -> &[u64] {
        &self.axes[..self.axes.len() / 2]
    }

    pub fn chunks(&self) -> &[u64] {
        &self.axes[self.axes.len() / 2..]
    }

    pub fn view(&self) -> VariableView<'_> {
        self.record.view()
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
            assert!(Variable::new(&[0; 8][..length], 0).is_err());
        }
    }
}
