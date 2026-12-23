//! Writer-related structs for OmFile format.

use crate::traits::{OmFileArrayDataType, OmFileScalarDataType, OmFileWriterBackend};
use crate::types::OmNone;
use crate::utils::buffered_writer::OmBufferedWriter;
use crate::{OmCompressionType, OmDataType, OmFilesError, OmOffsetSize};
use ndarray::ArrayViewD;
use om_file_format_core::{
    OmError_t,
    array::{Scratch, WritePlan},
    format::{V3_HEADER, Value, VariableRecord},
};
use std::marker::PhantomData;

fn encoding_error(error: OmError_t) -> OmFilesError {
    OmFilesError::FileWriterError {
        errno: error as i32,
        error: error.to_string(),
    }
}

fn writer_error(message: &str) -> OmFilesError {
    OmFilesError::FileWriterError {
        errno: 0,
        error: message.into(),
    }
}

/// Writer for OmFile format.
pub struct OmFileWriter<Backend: OmFileWriterBackend> {
    buffer: OmBufferedWriter<Backend>,
}

impl<Backend: OmFileWriterBackend> OmFileWriter<Backend> {
    pub fn new(backend: Backend, initial_capacity: u64) -> Self {
        Self::try_new(backend, initial_capacity).expect("Unable to allocate writer buffer")
    }

    pub fn try_new(backend: Backend, initial_capacity: u64) -> Result<Self, OmFilesError> {
        let capacity = usize::try_from(initial_capacity)
            .map_err(|_| writer_error("Writer capacity is not addressable"))?;
        Ok(Self {
            buffer: OmBufferedWriter::try_new(backend, capacity)?,
        })
    }

    fn write_header_if_required(&mut self) -> Result<(), OmFilesError> {
        if self.buffer.total_bytes_written > 0 {
            return Ok(());
        }
        self.buffer.append(&V3_HEADER)
    }

    fn write_record(&mut self, record: VariableRecord<'_>) -> Result<OmOffsetSize, OmFilesError> {
        let size = record.encoded_len().map_err(encoding_error)?;
        self.write_header_if_required()?;
        self.buffer.align_to_8_bytes()?;
        let offset = self.buffer.total_bytes_written as u64;
        self.buffer.reallocate(size)?;
        let written = record
            .encode(self.buffer.buffer_at_write_position())
            .map_err(encoding_error)?;
        self.buffer.try_increment_write_position(written)?;
        Ok(OmOffsetSize::new(offset, written as u64))
    }

    pub fn write_scalar<T: OmFileScalarDataType>(
        &mut self,
        value: T,
        name: &str,
        children: &[OmOffsetSize],
    ) -> Result<OmOffsetSize, OmFilesError> {
        value.with_raw_bytes(|bytes| {
            self.write_record(VariableRecord {
                name: name.as_bytes(),
                children,
                value: Value::Scalar {
                    data_type: T::DATA_TYPE_SCALAR.into(),
                    bytes,
                },
            })
        })
    }

    pub fn write_none(
        &mut self,
        name: &str,
        children: &[OmOffsetSize],
    ) -> Result<OmOffsetSize, OmFilesError> {
        self.write_scalar(OmNone(), name, children)
    }

    pub fn prepare_array<'a, T: OmFileArrayDataType>(
        &'a mut self,
        dimensions: Vec<u64>,
        chunk_dimensions: Vec<u64>,
        compression: OmCompressionType,
        scale_factor: f32,
        add_offset: f32,
    ) -> Result<OmFileWriterArray<'a, T, Backend>, OmFilesError> {
        self.write_header_if_required()?;

        OmFileWriterArray::new(
            dimensions,
            chunk_dimensions,
            compression,
            T::DATA_TYPE_ARRAY,
            scale_factor,
            add_offset,
            &mut self.buffer,
        )
    }

    pub fn write_array(
        &mut self,
        array: OmFileWriterArrayFinalized,
        name: &str,
        children: &[OmOffsetSize],
    ) -> Result<OmOffsetSize, OmFilesError> {
        self.write_record(VariableRecord {
            name: name.as_bytes(),
            children,
            value: array.plan.metadata(array.lut),
        })
    }

    pub fn write_trailer(&mut self, root_variable: OmOffsetSize) -> Result<(), OmFilesError> {
        root_variable.end().map_err(encoding_error)?;
        self.write_header_if_required()?;
        self.buffer.align_to_8_bytes()?;
        self.buffer.append(&root_variable.trailer())?;
        self.buffer.write_to_file()
    }
}

/// The OmFileWriterArray allows streaming large nd-arrays to an OmFile.
///
/// After writing the complete array to the file, you need to call the [`finalize()`](Self::finalize)
/// method to write the lookup table.
/// The [`OmFileWriterArrayFinalized`] then needs to be referenced in the final OmFile
/// as root variable or as child variable of another variable.
pub struct OmFileWriterArray<'a, OmType: OmFileArrayDataType, Backend: OmFileWriterBackend> {
    look_up_table: Vec<u64>,
    plan: WritePlan,
    data_type: PhantomData<OmType>,
    chunk_buffer: Scratch,
    buffer: &'a mut OmBufferedWriter<Backend>,
}

impl<'a, OmType: OmFileArrayDataType, Backend: OmFileWriterBackend>
    OmFileWriterArray<'a, OmType, Backend>
{
    pub fn new(
        dimensions: Vec<u64>,
        chunk_dimensions: Vec<u64>,
        compression: OmCompressionType,
        data_type: OmDataType,
        scale_factor: f32,
        add_offset: f32,
        buffer: &'a mut OmBufferedWriter<Backend>,
    ) -> Result<Self, OmFilesError> {
        if data_type != OmType::DATA_TYPE_ARRAY {
            return Err(OmFilesError::InvalidDataType);
        }
        if dimensions.len() != chunk_dimensions.len() {
            return Err(OmFilesError::MismatchingCubeDimensionLength);
        }
        if dimensions.is_empty() || dimensions.contains(&0) || chunk_dimensions.contains(&0) {
            return Err(OmFilesError::DimensionMustBeLargerThan0);
        }

        let plan = WritePlan::new::<OmType>(
            dimensions,
            chunk_dimensions,
            compression.into(),
            scale_factor,
            add_offset,
        )
        .map_err(encoding_error)?;
        let lut_count =
            usize::try_from(plan.chunk_count() + 1).map_err(|_| writer_error("Too many chunks"))?;
        let mut look_up_table = Vec::new();
        look_up_table
            .try_reserve_exact(lut_count)
            .map_err(|_| writer_error("Unable to allocate LUT"))?;
        look_up_table.push(buffer.total_bytes_written as u64);
        let chunk_buffer = Scratch::new(plan.buffer_size()).map_err(encoding_error)?;
        Ok(Self {
            look_up_table,
            plan,
            data_type: PhantomData,
            chunk_buffer,
            buffer,
        })
    }

    // The initial entry is the start of the payload. Each successful
    // append records exactly one more end offset.
    fn written_chunks(&self) -> u64 {
        (self.look_up_table.len() - 1) as u64
    }

    /// Writes an ndarray to the file.
    pub fn write_data(
        &mut self,
        array: ArrayViewD<OmType>,
        array_offset: Option<&[u64]>,
        array_count: Option<&[u64]>,
    ) -> Result<(), OmFilesError> {
        let mut array_dimensions = Vec::new();
        array_dimensions
            .try_reserve_exact(array.ndim())
            .map_err(|_| writer_error("Unable to allocate array shape"))?;
        array_dimensions.extend(array.shape().iter().map(|&n| n as u64));
        let array = array.as_slice().ok_or(OmFilesError::ArrayNotContiguous)?;
        self.write_data_flat(array, &array_dimensions, array_offset, array_count)
    }

    /// Compresses data and writes it to file.
    fn write_data_flat(
        &mut self,
        array: &[OmType],
        cube: &[u64],
        array_offset: Option<&[u64]>,
        array_count: Option<&[u64]>,
    ) -> Result<(), OmFilesError> {
        let counts = array_count.unwrap_or(cube);
        let rank = self.plan.dimensions().len();
        if cube.len() != rank
            || array_offset.is_some_and(|v| v.len() != rank)
            || counts.len() != rank
        {
            return Err(OmFilesError::MismatchingCubeDimensionLength);
        }
        let batch = self
            .plan
            .batch(self.written_chunks(), array, cube, array_offset, counts)
            .map_err(|error| {
                match error {
                    OmError_t::ERROR_INVALID_DIMENSIONS | OmError_t::ERROR_INVALID_READ_COUNT => {
                        OmFilesError::ChunkHasWrongNumberOfElements
                    }
                    OmError_t::ERROR_INVALID_CUBE_OFFSET => {
                        // Preserve the offending axis in the public error.
                        for (i, &dimension) in cube.iter().enumerate() {
                            let offset = array_offset.map_or(0, |v| v[i]);
                            let count = counts[i];
                            if offset > dimension || count > dimension - offset {
                                return OmFilesError::OffsetAndCountExceedDimension {
                                    offset,
                                    count,
                                    dimension,
                                };
                            }
                        }
                        encoding_error(error)
                    }
                    _ => encoding_error(error),
                }
            })?;
        for local in 0..batch.chunk_count() {
            self.buffer.reallocate(self.plan.compressed_capacity())?;
            let written = batch
                .encode(
                    local,
                    &mut self.chunk_buffer,
                    self.buffer.buffer_at_write_position(),
                )
                .map_err(encoding_error)?;
            self.buffer.try_increment_write_position(written)?;
            self.look_up_table
                .push(self.buffer.total_bytes_written as u64);
        }
        Ok(())
    }

    /// Finalize using the original convenience API. Use `try_finalize` to handle
    /// incomplete arrays, allocation failures and backend errors without panicking.
    pub fn finalize(self) -> OmFileWriterArrayFinalized {
        self.try_finalize().expect("Unable to finalize OM array")
    }

    pub fn try_finalize(self) -> Result<OmFileWriterArrayFinalized, OmFilesError> {
        if self.written_chunks() != self.plan.chunk_count() {
            return Err(writer_error("Cannot finalize an incomplete array"));
        }
        let offset = self.buffer.total_bytes_written as u64;
        let table = self.plan.lut(&self.look_up_table).map_err(encoding_error)?;
        self.buffer.reallocate(table.encoded_len())?;
        let len = table
            .encode(self.buffer.buffer_at_write_position())
            .map_err(encoding_error)?;
        self.buffer.try_increment_write_position(len)?;
        Ok(OmFileWriterArrayFinalized {
            plan: self.plan,
            lut: OmOffsetSize::new(offset, len as u64),
        })
    }
}

/// An array variable that has already been written to the file.
///
/// The [`OmFileWriterArrayFinalized`] struct contains information about the array variable,
/// by which it can later be identified in the file.
pub struct OmFileWriterArrayFinalized {
    plan: WritePlan,
    lut: OmOffsetSize,
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::{
        backends::memory::InMemoryBackend,
        reader::OmFileReader,
        traits::{OmFileReadable, OmFileVariable, OmScalarVariable},
    };

    use super::*;

    #[test]
    fn rejects_invalid_write_shapes_before_touching_chunks() {
        let mut backend = InMemoryBackend::new(Vec::new());
        let mut file = OmFileWriter::try_new(&mut backend, 0).unwrap();
        assert!(
            file.prepare_array::<f32>(
                vec![u64::MAX, 2],
                vec![1, 1],
                OmCompressionType::PforDelta2dInt16,
                1.0,
                0.0
            )
            .is_err()
        );
        let mut array = file
            .prepare_array::<f32>(
                vec![4, 4],
                vec![2, 2],
                OmCompressionType::PforDelta2dInt16,
                1.0,
                0.0,
            )
            .unwrap();
        let data = [1.0f32; 4];
        assert!(
            array
                .write_data_flat(&data, &[2, 2], Some(&[0]), None)
                .is_err()
        );
        assert!(
            array
                .write_data_flat(&data, &[4], None, Some(&[2, 2]))
                .is_err()
        );
        assert!(
            array
                .write_data_flat(&data, &[2, 2], Some(&[u64::MAX, 0]), Some(&[2, 2]))
                .is_err()
        );
        assert!(array.write_data_flat(&[1.0], &[1, 1], None, None).is_err());
        assert_eq!(array.written_chunks(), 0);
        assert!(array.try_finalize().is_err());
    }

    #[test]
    fn completed_array_rejects_further_chunks_and_finalizes_fallibly() {
        let mut backend = InMemoryBackend::new(Vec::new());
        let mut file = OmFileWriter::try_new(&mut backend, 1).unwrap();
        let mut array = file
            .prepare_array::<f32>(
                vec![2, 2],
                vec![2, 2],
                OmCompressionType::PforDelta2dInt16,
                1.0,
                0.0,
            )
            .unwrap();
        assert_eq!(array.chunk_buffer.as_mut_slice().len(), 8);
        let data = [1.0f32, 2.0, 3.0, 4.0];
        array.write_data_flat(&data, &[2, 2], None, None).unwrap();
        assert!(array.write_data_flat(&data, &[2, 2], None, None).is_err());
        let variable = array.try_finalize().unwrap();
        assert!(variable.lut.size > 0);
        let root = file.write_array(variable, "values", &[]).unwrap();
        file.write_trailer(root).unwrap();
    }

    #[test]
    fn scalar_bytes_roundtrip_at_tiny_capacity() {
        let mut backend = InMemoryBackend::new(Vec::new());
        let mut writer = OmFileWriter::new(&mut backend, 1);
        let number = writer.write_scalar(-27i8, "value", &[]).unwrap();
        let text = writer
            .write_scalar("µm / 秒".to_string(), "name", &[number])
            .unwrap();
        writer.write_trailer(text).unwrap();
        let read = OmFileReader::new(Arc::new(backend)).unwrap();
        assert_eq!(read.name(), "name");
        assert_eq!(
            read.expect_scalar()
                .unwrap()
                .read_scalar::<String>()
                .as_deref(),
            Some("µm / 秒")
        );
        let child = read.get_child_by_index(0).unwrap();
        assert_eq!(child.name(), "value");
        assert_eq!(
            child.expect_scalar().unwrap().read_scalar::<i8>(),
            Some(-27)
        );
        assert!(child.expect_scalar().unwrap().read_scalar::<u8>().is_none());
    }

    #[test]
    fn test_none_variable_as_group() -> Result<(), Box<dyn std::error::Error>> {
        let mut in_memory_backend = InMemoryBackend::new(vec![]);
        let mut file_writer = OmFileWriter::new(&mut in_memory_backend, 8);

        // Write a regular variable
        let int_var = file_writer.write_scalar(42i32, "attribute", &[])?;
        // Write a None type to indicate some type of group
        let group_var = file_writer.write_none("group", &[int_var])?;

        file_writer.write_trailer(group_var)?;
        drop(file_writer);

        // Read the file
        let read = OmFileReader::new(Arc::new(in_memory_backend))?;

        // Verify the group variable
        assert_eq!(read.name(), "group");
        assert_eq!(read.data_type(), OmDataType::None);

        // Get the child variable, which is an attribute
        let child = read.get_child_by_index(0).unwrap();
        assert_eq!(child.name(), "attribute");
        assert_eq!(child.data_type(), OmDataType::Int32);
        assert_eq!(child.expect_scalar()?.read_scalar::<i32>().unwrap(), 42);

        Ok(())
    }
}
