use macro_rules_attribute::apply;
use ndarray::{Array2, ArrayD, s};
use omfiles::{
    InMemoryBackend, OmCompressionType, OmDataType, OmFilesError,
    reader::OmFileReader,
    reader_async::OmFileReaderAsync,
    traits::{
        OmArrayVariable, OmFileReadable, OmFileReaderBackend, OmFileReaderBackendAsync,
        OmFileVariable, OmScalarVariable,
    },
    writer::OmFileWriter,
};
use smol_macros::test;
use std::sync::Arc;

#[test]
fn read_into_offset_across_threads() -> Result<(), OmFilesError> {
    let mut backend = InMemoryBackend::new(vec![]);
    let mut writer = OmFileWriter::new(&mut backend, 1024);
    let mut array = writer.prepare_array::<i32>(
        vec![2, 2],
        vec![1, 2],
        OmCompressionType::PforDelta2d,
        1.0,
        0.0,
    )?;
    array.write_data(
        ndarray::array![[1, 2], [3, 4]].view().into_dyn(),
        None,
        None,
    )?;
    let meta = array.finalize();
    let root = writer.write_array(meta, "data", &[])?;
    writer.write_trailer(root)?;
    let reader = OmFileReader::new(Arc::new(backend))?;
    let array = reader.expect_array()?;
    let mut output = ArrayD::<i32>::from_elem(vec![3, 3], -1);
    let ranges = [0..2, 0..2];
    assert!(
        array
            .read_into(&mut output, &ranges, &[1, 1], &[4, 4])
            .is_err()
    );
    std::thread::scope(|scope| {
        scope
            .spawn(|| array.read_into(&mut output, &ranges, &[1, 1], &[3, 3]))
            .join()
            .unwrap()
    })?;
    assert_eq!(
        output.as_slice().unwrap(),
        &[-1, -1, -1, -1, 1, 2, -1, 3, 4]
    );
    Ok(())
}

#[test]
fn test_in_memory_int_compression() -> Result<(), Box<dyn std::error::Error>> {
    let data: Vec<f32> = vec![
        0.0, 5.0, 2.0, 3.0, 2.0, 5.0, 6.0, 2.0, 8.0, 3.0, 10.0, 14.0, 12.0, 15.0, 14.0, 15.0, 66.0,
        17.0, 12.0, 19.0, 20.0, 21.0, 22.0, 23.0, 24.0,
    ];
    let shape: Vec<u64> = vec![1, data.len() as u64];
    let chunks: Vec<u64> = vec![1, 10];
    let data = ArrayD::from_shape_vec(vec_u64_to_vec_usize(&shape), data).unwrap();

    let must_equal = data.clone();
    let mut in_memory_backend = InMemoryBackend::new(vec![]);
    let mut file_writer = OmFileWriter::new(&mut in_memory_backend, 8);

    let mut writer = file_writer
        .prepare_array::<f32>(shape, chunks, OmCompressionType::PforDelta2dInt16, 1.0, 0.0)
        .expect("Could not prepare writer");

    writer.write_data(data.view(), None, None)?;
    let variable_meta = writer.finalize();
    let variable = file_writer.write_array(variable_meta, "data", &[])?;
    file_writer.write_trailer(variable)?;
    drop(file_writer); // drop file_writer to release mutable borrow

    assert_eq!(in_memory_backend.count(), 136);
    let read = OmFileReader::new(Arc::new(in_memory_backend))?;
    let uncompressed = read
        .expect_array()?
        .read::<f32>(&[0u64..1, 0..data.len() as u64])?;

    assert_eq!(&must_equal, &uncompressed);

    Ok(())
}

#[test]
fn test_in_memory_f32_compression() -> Result<(), Box<dyn std::error::Error>> {
    let data: Vec<f32> = vec![
        0.0, 5.0, 2.0, 3.0, 2.0, 5.0, 6.0, 2.0, 8.0, 3.0, 10.0, 14.0, 12.0, 15.0, 14.0, 15.0, 66.0,
        17.0, 12.0, 19.0, 20.0, 21.0, 22.0, 23.0, 24.0,
    ];
    let shape: Vec<u64> = vec![1, data.len() as u64];
    let chunks: Vec<u64> = vec![1, 10];
    let data = ArrayD::from_shape_vec(vec_u64_to_vec_usize(&shape), data).unwrap();

    let must_equal = data.clone();
    let mut in_memory_backend = InMemoryBackend::new(vec![]);
    let mut file_writer = OmFileWriter::new(&mut in_memory_backend, 8);

    let mut writer = file_writer
        .prepare_array::<f32>(shape, chunks, OmCompressionType::FpxXor2d, 1.0, 0.0)
        .expect("Could not prepare writer");

    writer.write_data(data.view(), None, None)?;
    let variable_meta = writer.finalize();
    let variable = file_writer.write_array(variable_meta, "data", &[])?;
    file_writer.write_trailer(variable)?;
    drop(file_writer); // drop file_writer to release mutable borrow

    assert_eq!(in_memory_backend.count(), 160);
    let read = OmFileReader::new(Arc::new(in_memory_backend))?;
    let uncompressed = read
        .expect_array()?
        .read::<f32>(&[0u64..1, 0..data.len() as u64])?;

    assert_eq!(&must_equal, &uncompressed);

    Ok(())
}

#[test]
fn test_write_more_data_than_expected() -> Result<(), Box<dyn std::error::Error>> {
    let mut in_memory_backend = InMemoryBackend::new(vec![]);
    let mut file_writer = OmFileWriter::new(&mut in_memory_backend, 8);
    let mut writer = file_writer.prepare_array::<f32>(
        vec![5, 5],
        vec![2, 2],
        OmCompressionType::PforDelta2dInt16,
        1.0,
        0.0,
    )?;

    // Try to write more data than the dimensions allow
    let too_much_data: Vec<f32> = (0..30).map(|x| x as f32).collect();
    let too_much_data = ArrayD::from_shape_vec(vec![5, 6], too_much_data).unwrap();
    let result = writer.write_data(too_much_data.view(), None, None);
    assert!(result.is_err());
    let err = result.err().unwrap();
    assert_eq!(err, OmFilesError::ChunkHasWrongNumberOfElements);

    Ok(())
}

#[test]
fn test_write_large() -> Result<(), Box<dyn std::error::Error>> {
    let mut backend = InMemoryBackend::new(vec![]);

    // Set up the writer with the specified dimensions and chunk dimensions
    let dims = vec![100, 100, 10];
    let chunk_dimensions = vec![2, 2, 2];
    let compression = OmCompressionType::PforDelta2dInt16;
    let scale_factor = 1.0;
    let add_offset = 0.0;

    let data: Vec<f32> = (0..100000).map(|x| (x % 10000) as f32).collect();
    let data = ArrayD::from_shape_vec(vec_u64_to_vec_usize(&dims), data)?;

    {
        let mut file_writer = OmFileWriter::new(&mut backend, 8);
        let mut writer = file_writer
            .prepare_array::<f32>(
                dims.clone(),
                chunk_dimensions,
                compression,
                scale_factor,
                add_offset,
            )
            .expect("Could not prepare writer");

        writer.write_data(data.view(), None, None)?;

        let variable_meta = writer.finalize();
        let variable = file_writer.write_array(variable_meta, "data", &[])?;
        file_writer.write_trailer(variable)?;
    }

    {
        let read = OmFileReader::new(Arc::new(backend))?;
        let read = read.expect_array()?;

        let a1 = read.read::<f32>(&[50..51, 20..21, 1..2])?;
        assert_eq!(a1.as_slice().unwrap(), &vec![201.0]);

        let a = read.read::<f32>(&[0..100, 0..100, 0..10])?;
        assert_eq!(a.len(), data.len());
        let range = s![0..100, 0..1, 0..1];
        assert_eq!(a.slice(range), data.slice(range));
    }

    Ok(())
}

fn grid() -> ArrayD<f32> {
    ArrayD::from_shape_fn(vec![5, 5], |i| (i[0] * 5 + i[1]) as f32)
}

#[test]
fn test_write_chunks() -> Result<(), Box<dyn std::error::Error>> {
    let mut backend = InMemoryBackend::new(vec![]);

    // Set up the writer with the specified dimensions and chunk dimensions
    let dims = vec![5, 5];
    let chunk_dimensions = vec![2, 2];
    let compression = OmCompressionType::PforDelta2dInt16;
    let scale_factor = 1.0;
    let add_offset = 0.0;

    {
        let mut file_writer = OmFileWriter::new(&mut backend, 8);
        let mut writer = file_writer
            .prepare_array::<f32>(
                dims.clone(),
                chunk_dimensions,
                compression,
                scale_factor,
                add_offset,
            )
            .expect("Could not prepare writer");
        // Write the four full chunks and the five smaller edge chunks in file order.
        let data = grid();
        for row in (0..5).step_by(2) {
            for col in (0..5).step_by(2) {
                let chunk = data.slice(s![row..(row + 2).min(5), col..(col + 2).min(5)]);
                writer.write_data(chunk.to_owned().view().into_dyn(), None, None)?;
            }
        }

        let variable_meta = writer.finalize();
        let variable = file_writer.write_array(variable_meta, "data", &[])?;
        file_writer.write_trailer(variable)?;
    }

    {
        // test reading
        let backend = Arc::new(backend);
        let read = OmFileReader::new(backend.clone())?;
        let read = read.expect_array()?;

        let a = read.read::<f32>(&[0..5, 0..5])?;
        let expected = grid();
        assert_eq!(a, expected);

        let whole = write_grid(&expected)?;
        assert_eq!(
            backend.get_bytes(0, backend.count() as u64)?,
            whole.get_bytes(0, whole.count() as u64)?,
        );
    }

    Ok(())
}

#[test]
fn test_offset_write() -> Result<(), Box<dyn std::error::Error>> {
    let mut backend = InMemoryBackend::new(vec![]);

    // Set up the writer with the specified dimensions and chunk dimensions
    let dims = vec![5, 5];
    let chunk_dimensions = vec![2, 2];
    let compression = OmCompressionType::PforDelta2dInt16;
    let scale_factor = 1.0;
    let add_offset = 0.0;

    let expected = grid();
    let mut data = Array2::from_elem((7, 7), f32::NAN);
    data.slice_mut(s![1..6, 1..6]).assign(&expected);

    {
        let mut file_writer = OmFileWriter::new(&mut backend, 8);
        let mut writer = file_writer
            .prepare_array::<f32>(
                dims.clone(),
                chunk_dimensions,
                compression,
                scale_factor,
                add_offset,
            )
            .expect("Could not prepare writer");

        // Write data with array dimensions [7,7] and reading from [1..6, 1..6]
        let data = data.into_dyn();
        writer.write_data(data.view(), Some(&[1, 1]), Some(&[5, 5]))?;

        let variable_meta = writer.finalize();
        let variable = file_writer.write_array(variable_meta, "data", &[])?;
        file_writer.write_trailer(variable)?;
    }

    {
        let read = OmFileReader::new(Arc::new(backend))?;
        let read = read.expect_array()?;

        // Read the data
        let a = read.read::<f32>(&[0..5, 0..5])?;

        assert_eq!(a, expected);
    }

    Ok(())
}

#[test]
fn test_write_3d() -> Result<(), Box<dyn std::error::Error>> {
    let mut backend = InMemoryBackend::new(vec![]);

    let dims = vec![3, 3, 3];
    let chunk_dimensions = vec![2, 2, 2];
    let compression = OmCompressionType::PforDelta2dInt16;
    let scale_factor = 1.0;
    let add_offset = 0.0;

    let data = ArrayD::from_shape_vec(
        vec_u64_to_vec_usize(&dims),
        vec![
            0.0, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0, 11.0, 12.0, 13.0, 14.0, 15.0,
            16.0, 17.0, 18.0, 19.0, 20.0, 21.0, 22.0, 23.0, 24.0, 25.0, 26.0,
        ],
    )
    .unwrap();

    {
        let mut file_writer = OmFileWriter::new(&mut backend, 8);
        let mut writer = file_writer
            .prepare_array::<f32>(
                dims.clone(),
                chunk_dimensions,
                compression,
                scale_factor,
                add_offset,
            )
            .expect("Could not prepare writer");

        writer.write_data(data.view(), None, None)?;

        let variable_meta = writer.finalize();
        let int32_attribute = file_writer.write_scalar(12323154i32, "int32", &[])?;
        let double_attribute = file_writer.write_scalar(12323154f64, "double", &[])?;
        let variable =
            file_writer.write_array(variable_meta, "data", &[int32_attribute, double_attribute])?;
        file_writer.write_trailer(variable)?;
    }

    {
        let backend = Arc::new(backend);
        let read = OmFileReader::new(backend.clone())?;

        assert_eq!(read.number_of_children(), 2);

        let child = read.get_child_by_index(0).unwrap();
        let child = child.expect_scalar()?;
        assert_eq!(child.read_scalar::<i32>().unwrap(), 12323154i32);
        assert_eq!(child.name(), "int32");

        let child2 = read.get_child_by_name("double").unwrap();
        let child2 = child2.expect_scalar()?;
        assert_eq!(child2.read_scalar::<f64>().unwrap(), 12323154f64);
        assert_eq!(child2.name(), "double");

        assert!(read.get_child_by_index(2).is_none());

        let read = read.expect_array()?;

        let a = read.read::<f32>(&[0..3, 0..3, 0..3])?;
        assert_eq!(a, data);

        // Single index checks
        for x in 0..dims[0] {
            for y in 0..dims[1] {
                for z in 0..dims[2] {
                    let value = read.read::<f32>(&[x..x + 1, y..y + 1, z..z + 1])?;
                    let expected =
                        ArrayD::from_shape_vec(vec![1, 1, 1], vec![(x * 9 + y * 3 + z) as f32])
                            .unwrap();
                    assert_eq!(value, expected);
                }
            }
        }

        let count = backend.count();
        assert_eq!(count, 240);
        let bytes = backend.get_bytes(0, count as u64)?;
        assert_eq!(&bytes[0..3], &[79, 77, 3]);
        assert_eq!(&bytes[3..8], &[0, 3, 34, 140, 2]);
        assert_eq!(&bytes[8..12], &[2, 3, 114, 1]);
        assert_eq!(&bytes[12..16], &[6, 3, 34, 0]);

        assert_eq!(&bytes[16..19], &[8, 194, 2]);
        assert_eq!(&bytes[19..23], &[18, 5, 226, 3]);
        assert_eq!(&bytes[23..26], &[20, 198, 33]);
        assert_eq!(&bytes[26..29], &[24, 194, 2]);
        assert_eq!(&bytes[29..30], &[26]);
        assert_eq!(&bytes[30..35], &[3, 3, 37, 199, 45]);
        assert_eq!(&bytes[35..40], &[0, 0, 0, 0, 0]);
        assert_eq!(
            &bytes[40..57],
            &[5, 4, 5, 0, 0, 0, 0, 0, 82, 9, 188, 0, 105, 110, 116, 51, 50]
        );
        assert_eq!(
            &bytes[65..87],
            &[
                4, 6, 0, 0, 0, 0, 0, 0, 0, 0, 64, 42, 129, 103, 65, 100, 111, 117, 98, 108, 101, 0
            ]
        );
        assert_eq!(
            &bytes[88..212],
            &[
                20, 0, 4, 0, 2, 0, 0, 0, 5, 0, 0, 0, 0, 0, 0, 0, 30, 0, 0, 0, 0, 0, 0, 0, 3, 0, 0,
                0, 0, 0, 0, 0, 0, 0, 128, 63, 0, 0, 0, 0, 17, 0, 0, 0, 0, 0, 0, 0, 22, 0, 0, 0, 0,
                0, 0, 0, 40, 0, 0, 0, 0, 0, 0, 0, 64, 0, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0,
                3, 0, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0,
                0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 100, 97, 116, 97
            ]
        );
        assert_eq!(
            &bytes[216..240],
            &[
                79, 77, 3, 0, 0, 0, 0, 0, 88, 0, 0, 0, 0, 0, 0, 0, 124, 0, 0, 0, 0, 0, 0, 0
            ]
        );
    }

    Ok(())
}

#[test]
fn test_write_v3() -> Result<(), Box<dyn std::error::Error>> {
    let data = grid();
    let backend = Arc::new(write_grid(&data)?);
    let reader = OmFileReader::new(backend.clone())?;
    {
        let read = reader.expect_array()?;
        // Test array properties
        assert_eq!(read.get_dimensions(), &[5, 5]);
        assert_eq!(read.get_chunk_dimensions(), &[2, 2]);
        assert_eq!(read.add_offset(), 0.0);
        assert_eq!(read.scale_factor(), 1.0);
        assert_eq!(read.compression(), OmCompressionType::PforDelta2dInt16);

        // Check every nonempty rectangle, including all chunk boundaries.
        for x in 0..5 {
            for y in 0..5 {
                for end_x in x + 1..=5 {
                    for end_y in y + 1..=5 {
                        let values = read.read::<f32>(&[x..end_x, y..end_y])?;
                        let expected =
                            data.slice(s![x as usize..end_x as usize, y as usize..end_y as usize]);
                        assert_eq!(values, expected.into_dyn());
                    }
                }

                let mut output = ArrayD::from_elem(vec![3, 3], f32::NAN);
                read.read_into(&mut output, &[x..x + 1, y..y + 1], &[1, 1], &[3, 3])?;
                for (index, &value) in output.indexed_iter() {
                    if index == ndarray::IxDyn(&[1, 1]) {
                        assert_eq!(value, (5 * x + y) as f32);
                    } else {
                        assert!(value.is_nan());
                    }
                }
            }
        }

        let count = backend.count();
        let bytes = backend.get_bytes(0, count as u64)?;
        assert_eq!(
            &bytes,
            &[
                79, 77, 3, 0, 4, 130, 0, 2, 3, 34, 0, 4, 194, 2, 10, 4, 178, 0, 12, 4, 242, 0, 14,
                197, 17, 20, 194, 2, 22, 194, 2, 24, 3, 3, 228, 200, 109, 1, 0, 0, 20, 0, 4, 0, 0,
                0, 0, 0, 6, 0, 0, 0, 0, 0, 0, 0, 32, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0,
                0, 0, 128, 63, 0, 0, 0, 0, 5, 0, 0, 0, 0, 0, 0, 0, 5, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0,
                0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 100, 97, 116, 97, 0, 0, 0, 0, 79, 77, 3, 0,
                0, 0, 0, 0, 40, 0, 0, 0, 0, 0, 0, 0, 76, 0, 0, 0, 0, 0, 0, 0
            ]
        );
    }

    Ok(())
}

#[test]
fn test_read_v3_with_zero_io_limits() -> Result<(), Box<dyn std::error::Error>> {
    let data = grid();
    let reader = OmFileReader::new(Arc::new(write_grid(&data)?))?;
    let read = reader.expect_array_with_io_sizes(0, 0)?;
    assert_eq!(read.read::<f32>(&[0..5, 0..5])?, data);
    for x in 0..5 {
        for y in 0..5 {
            let value = read.read::<f32>(&[x..x + 1, y..y + 1])?;
            assert_eq!(*value.first().unwrap(), (x * 5 + y) as f32);
        }
    }
    Ok(())
}

fn write_grid(data: &ArrayD<f32>) -> Result<InMemoryBackend, OmFilesError> {
    let mut backend = InMemoryBackend::new(vec![]);
    let mut file = OmFileWriter::new(&mut backend, 8);
    let mut array = file.prepare_array::<f32>(
        vec![5, 5],
        vec![2, 2],
        OmCompressionType::PforDelta2dInt16,
        1.0,
        0.0,
    )?;
    array.write_data(data.view(), None, None)?;
    let meta = array.finalize();
    let root = file.write_array(meta, "data", &[])?;
    file.write_trailer(root)?;
    drop(file);
    Ok(backend)
}

#[test]
fn metadata_retains_the_original_buffer() -> Result<(), OmFilesError> {
    let backend = Arc::new(write_grid(&grid())?);
    let reader = OmFileReader::new(backend.clone())?;
    assert_eq!(Arc::strong_count(&backend), 2); // Caller and reader.
    let bytes = backend.get_bytes(0, backend.count() as u64)?;
    assert!(bytes.subslice_range(reader.name().as_bytes()).is_some());
    drop(backend);
    assert_eq!(reader.name(), "data");
    assert!(Arc::try_unwrap(reader.into_backend()).is_ok());
    Ok(())
}

#[apply(test!)]
async fn child_retains_its_response_after_parent_is_dropped() -> Result<(), OmFilesError> {
    use omfiles::traits::OmFileAsyncReadable;
    use std::sync::{Mutex, Weak};

    struct Remote {
        file: InMemoryBackend,
        responses: Mutex<Vec<Weak<[u8]>>>,
    }

    impl OmFileReaderBackendAsync for Remote {
        type Bytes = Arc<[u8]>;

        fn count_async(&self) -> usize {
            self.file.count()
        }

        async fn get_bytes_async(
            &self,
            offset: u64,
            count: u64,
        ) -> Result<Self::Bytes, OmFilesError> {
            let bytes: Arc<[u8]> = self.file.get_bytes(offset, count)?.into();
            self.responses.lock().unwrap().push(Arc::downgrade(&bytes));
            Ok(bytes)
        }
    }

    let mut file = InMemoryBackend::new(Vec::new());
    let mut writer = OmFileWriter::new(&mut file, 1024);
    let child = writer.write_scalar(42_i32, "value", &[])?;
    let root = writer.write_none("root", &[child])?;
    writer.write_trailer(root)?;
    let backend = Arc::new(Remote {
        file,
        responses: Mutex::default(),
    });
    let parent = OmFileReaderAsync::new(backend.clone()).await?;
    let child = parent.get_child_by_index(0).await.unwrap();
    drop(parent);
    assert_eq!(child.name(), "value");
    assert_eq!(child.expect_scalar()?.read_scalar::<i32>(), Some(42));

    let responses = backend.responses.lock().unwrap();
    assert_eq!(responses.len(), 3); // Trailer, root, child.
    assert!(responses[0].upgrade().is_none());
    assert!(responses[1].upgrade().is_none());
    let record = responses[2].upgrade().unwrap();
    assert!(record.subslice_range(child.name().as_bytes()).is_some());
    Ok(())
}

#[test]
fn test_nan() -> Result<(), Box<dyn std::error::Error>> {
    let mut backend = InMemoryBackend::new(vec![]);

    let shape: Vec<u64> = vec![5, 5];
    let chunks: Vec<u64> = vec![5, 5];
    let data = ArrayD::from_elem(vec_u64_to_vec_usize(&shape), f32::NAN);

    {
        let mut file_writer = OmFileWriter::new(&mut backend, 8);
        let mut writer = file_writer.prepare_array::<f32>(
            shape,
            chunks,
            OmCompressionType::PforDelta2dInt16,
            1.0,
            0.0,
        )?;

        writer.write_data(data.view(), None, None)?;
        let variable_meta = writer.finalize();
        let variable = file_writer.write_array(variable_meta, "data", &[])?;
        file_writer.write_trailer(variable)?;
    }

    {
        // Read the data back
        let reader = OmFileReader::new(Arc::new(backend))?;
        let reader = reader.expect_array()?;

        // Assert that all values in the specified range are NaN
        let values = reader.read::<f32>(&[1..2, 1..2])?;
        assert!(values.iter().all(|x| x.is_nan()));
    }

    Ok(())
}

// Reuse the checked memory backend for async reads without filesystem I/O.
struct AsyncMemory(Arc<InMemoryBackend>);
impl OmFileReaderBackendAsync for AsyncMemory {
    type Bytes = Box<[u8]>;

    fn count_async(&self) -> usize {
        self.0.count()
    }

    async fn get_bytes_async(&self, offset: u64, count: u64) -> Result<Self::Bytes, OmFilesError> {
        Ok(self.0.get_bytes(offset, count)?.into())
    }
}

#[apply(test!)]
async fn test_opening_legacy_file() -> Result<(), Box<dyn std::error::Error>> {
    let version = 2;
    let compression = OmCompressionType::PforDelta2dInt16;
    let scale_factor = 10.0_f32;
    let dimensions = [6_u64, 8];
    let chunk_dimensions = [2_u64, 4];

    // Legacy metadata lives entirely in the header.
    let mut header = b"OM".to_vec();
    header.extend([version, compression as u8]);
    header.extend(scale_factor.to_le_bytes());
    header.extend(dimensions.into_iter().flat_map(u64::to_le_bytes));
    header.extend(chunk_dimensions.into_iter().flat_map(u64::to_le_bytes));
    let backend = Arc::new(InMemoryBackend::new(header));
    let reader = OmFileReader::new(backend.clone())?;
    assert_eq!(reader.name(), "");
    #[cfg(feature = "metadata-tree")]
    {
        use omfiles::{OmOffsetSize, traits::OmFileVariableMetadataTree};
        let metadata = reader._get_flat_variable_metadata();
        assert_eq!(metadata.get("/"), Some(&OmOffsetSize::new(0, 40)));
    }

    let async_reader = OmFileReaderAsync::new(Arc::new(AsyncMemory(backend))).await?;
    assert_eq!(async_reader.name(), "");
    assert_eq!(async_reader.number_of_children(), 0);

    let array = async_reader.expect_array()?;
    assert_eq!(array.data_type(), OmDataType::FloatArray);
    assert_eq!(array.get_dimensions(), &dimensions);
    assert_eq!(array.get_chunk_dimensions(), &chunk_dimensions);
    assert_eq!(array.compression(), compression);
    assert_eq!(array.add_offset(), 0.0);
    assert_eq!(array.scale_factor(), scale_factor);

    Ok(())
}

fn vec_u64_to_vec_usize(input: &[u64]) -> Vec<usize> {
    input.iter().map(|&x| x as usize).collect()
}

#[test]
fn test_corrupted_dimension_count_is_rejected() -> Result<(), Box<dyn std::error::Error>> {
    let mut backend = InMemoryBackend::new(vec![]);
    let mut file_writer = OmFileWriter::new(&mut backend, 8);

    let data = ArrayD::from_shape_vec(vec![2, 2], vec![0.0f32, 1.0, 2.0, 3.0]).unwrap();
    let mut writer = file_writer.prepare_array::<f32>(
        vec![2, 2],
        vec![1, 1],
        OmCompressionType::PforDelta2dInt16,
        1.0,
        0.0,
    )?;

    writer.write_data(data.view(), None, None)?;
    let variable_meta = writer.finalize();
    let variable = file_writer.write_array(variable_meta, "data", &[])?;
    let var_offset = variable.offset as usize;
    file_writer.write_trailer(variable)?;
    drop(file_writer);

    let corrupted_dimension_count: u64 = 20;
    let corrupted_bytes = corrupted_dimension_count.to_le_bytes();

    let bytes = backend.get_bytes(0, backend.count() as u64)?;
    let mut corrupted = bytes.to_vec();
    for (i, byte) in corrupted_bytes.iter().enumerate() {
        corrupted[var_offset + 24 + i] = *byte;
    }

    let result = OmFileReader::new(Arc::new(InMemoryBackend::new(corrupted)));
    assert!(result.is_err());
    let error = result.as_ref().err().unwrap();
    assert_eq!(
        error.to_string(),
        "Decoder error: Corrupted data with potential out-of-bound read"
    );

    Ok(())
}

#[apply(test!)]
async fn test_supported_numeric_types_roundtrip() -> Result<(), Box<dyn std::error::Error>> {
    macro_rules! roundtrip {
        ($ty:ty, $compression:ident, $scalar_values:expr, $array_values:expr) => {{
            let scalar_values: &[$ty] = &$scalar_values;
            let array_values: Vec<$ty> = $array_values.to_vec();
            let mut backend = InMemoryBackend::new(vec![]);
            let mut writer = OmFileWriter::new(&mut backend, 1024);
            let mut children = Vec::new();
            for &value in scalar_values {
                children.push(writer.write_scalar(value, "scalar", &[])?);
            }
            let values = ArrayD::from_shape_vec(vec![2, 2], array_values.clone())?;
            let mut array = writer.prepare_array::<$ty>(
                vec![2, 2],
                vec![2, 2],
                OmCompressionType::$compression,
                1.0,
                0.0,
            )?;
            array.write_data(values.view(), None, None)?;
            let array = array.finalize();
            let root = writer.write_array(array, "array", &children)?;
            writer.write_trailer(root)?;
            drop(writer);

            let backend = Arc::new(backend);
            let reader = OmFileReader::new(backend.clone())?;
            let async_reader =
                OmFileReaderAsync::new(Arc::new(AsyncMemory(backend.clone()))).await?;
            for (index, &expected) in scalar_values.iter().enumerate() {
                let actual = reader
                    .get_child_by_index(index as u32)
                    .unwrap()
                    .expect_scalar()?
                    .read_scalar::<$ty>()
                    .unwrap();
                assert_eq!(actual.to_le_bytes(), expected.to_le_bytes());
                // No children: the scalar payload follows the eight-byte metadata header.
                let payload = backend.get_bytes(
                    children[index].offset + 8,
                    std::mem::size_of::<$ty>() as u64,
                )?;
                assert_eq!(payload, expected.to_le_bytes());
            }
            let sync_array = reader.expect_array()?.read::<$ty>(&[0..2, 0..2])?;
            let async_array = async_reader
                .expect_array()?
                .read::<$ty>(&[0..2, 0..2])
                .await?;
            for ((actual, async_actual), expected) in
                sync_array.iter().zip(async_array.iter()).zip(array_values)
            {
                assert_eq!(actual.to_le_bytes(), expected.to_le_bytes());
                assert_eq!(async_actual.to_le_bytes(), expected.to_le_bytes());
            }
        }};
    }

    roundtrip!(i8, PforDelta2d, [i8::MIN, 0, i8::MAX], [-2i8, -1, 0, 1]);
    roundtrip!(u8, PforDelta2d, [0, u8::MAX], [0u8, 1, 2, 3]);
    roundtrip!(i16, PforDelta2d, [i16::MIN, 0, i16::MAX], [-2i16, -1, 0, 1]);
    roundtrip!(u16, PforDelta2d, [0, u16::MAX], [0u16, 1, 2, 3]);
    roundtrip!(i32, PforDelta2d, [i32::MIN, 0, i32::MAX], [-2i32, -1, 0, 1]);
    roundtrip!(u32, PforDelta2d, [0, u32::MAX], [0u32, 1, 2, 3]);
    roundtrip!(i64, PforDelta2d, [i64::MIN, 0, i64::MAX], [-2i64, -1, 0, 1]);
    roundtrip!(u64, PforDelta2d, [0, u64::MAX], [0u64, 1, 2, 3]);
    roundtrip!(
        f32,
        FpxXor2d,
        [
            0.0,
            -0.0,
            f32::INFINITY,
            f32::NEG_INFINITY,
            f32::from_bits(0x7fc0_1234)
        ],
        [0.0f32, -0.0, 1.5, -2.5]
    );
    roundtrip!(f32, FpxXor2d, [], [10.0f32, 22.0, 23.0, 24.0]);
    roundtrip!(
        f64,
        FpxXor2d,
        [
            0.0,
            -0.0,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::from_bits(0x7ff8_0000_0000_1234)
        ],
        [0.0f64, -0.0, 1.5, -2.5]
    );
    Ok(())
}

#[apply(test!)]
async fn mapped_async_reads_across_chunk_boundaries() -> Result<(), Box<dyn std::error::Error>> {
    use omfiles::{FileAccessMode, MmapFile};
    use std::io::Write;
    let values = ArrayD::from_shape_vec(vec![4, 4], (0..16).collect::<Vec<i32>>())?;
    let mut backend = InMemoryBackend::new(vec![]);
    let mut writer = OmFileWriter::new(&mut backend, 1024);
    let mut array = writer.prepare_array::<i32>(
        vec![4, 4],
        vec![2, 2],
        OmCompressionType::PforDelta2d,
        1.0,
        0.0,
    )?;
    array.write_data(values.view(), None, None)?;
    let array = array.finalize();
    let root = writer.write_array(array, "array", &[])?;
    writer.write_trailer(root)?;
    drop(writer);
    let mut file = tempfile::tempfile()?;
    file.write_all(backend.get_bytes(0, backend.count() as u64)?)?;
    let map = MmapFile::new(file, FileAccessMode::ReadOnly)?;
    let reader = OmFileReaderAsync::new(Arc::new(map)).await?;
    let array = reader.expect_array_with_io_sizes(1, 0)?;
    assert_eq!(
        array.read::<i32>(&[1..3, 1..3]).await?.as_slice().unwrap(),
        &[5, 6, 9, 10]
    );
    Ok(())
}
