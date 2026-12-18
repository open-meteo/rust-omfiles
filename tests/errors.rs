use ndarray::ArrayD;
use omfiles::reader::OmFileReader;
use omfiles::traits::OmFileWriterBackend;
use omfiles::writer::OmFileWriter;
use omfiles::{InMemoryBackend, OmCompressionType, OmFilesError};
use std::sync::Arc;

#[test]
fn test_mismatching_cube_dimension_length() {
    let mut backend = InMemoryBackend::new(vec![]);
    let mut writer = OmFileWriter::new(&mut backend, 1024);

    let result =
        writer.prepare_array::<i32>(vec![10, 10], vec![5], OmCompressionType::None, 1.0, 0.0);

    assert_eq!(error_string(result), "Mismatching cube dimension length");
}

#[test]
fn test_empty_dimensions_are_rejected() {
    let mut backend = InMemoryBackend::new(vec![]);
    let mut writer = OmFileWriter::new(&mut backend, 1024);

    let result = writer.prepare_array::<i32>(vec![], vec![], OmCompressionType::None, 1.0, 0.0);

    assert_eq!(error_string(result), "Dimension must be larger than 0");
}

#[test]
fn test_zero_chunk_dimension_is_rejected() {
    let mut backend = InMemoryBackend::new(vec![]);
    let mut writer = OmFileWriter::new(&mut backend, 1024);

    let result =
        writer.prepare_array::<i32>(vec![10, 10], vec![5, 0], OmCompressionType::None, 1.0, 0.0);

    assert_eq!(error_string(result), "Dimension must be larger than 0");
}

#[test]
fn test_in_memory_backend_invalid_read() {
    use omfiles::traits::OmFileReaderBackend;

    let backend = InMemoryBackend::new(vec![1, 2, 3, 4]);
    let result = backend.get_bytes(3, 2);

    assert_eq!(
        result,
        Err(OmFilesError::InvalidBackendRead {
            offset: 3,
            count: 2,
            size: 4,
        })
    );
}

#[test]
fn test_chunk_has_wrong_number_of_elements() {
    let mut backend = InMemoryBackend::new(vec![]);
    let mut writer = OmFileWriter::new(&mut backend, 1024);

    let mut array_writer = writer
        .prepare_array::<i32>(
            vec![10, 10],
            vec![5, 5],
            OmCompressionType::PforDelta2d,
            1.0,
            0.0,
        )
        .unwrap();

    let array = ArrayD::from_elem(vec![10, 11], 1);
    let result = array_writer.write_data(array.view(), None, None);

    assert_eq!(error_string(result), "Chunk has wrong number of elements");
}

#[test]
fn test_offset_and_count_exceed_dimension() {
    let mut backend = InMemoryBackend::new(vec![]);
    let mut writer = OmFileWriter::new(&mut backend, 1024);

    let mut array_writer = writer
        .prepare_array::<i32>(
            vec![10, 10],
            vec![5, 5],
            OmCompressionType::PforDelta2d,
            1.0,
            0.0,
        )
        .unwrap();

    let array = ArrayD::from_elem(vec![10, 10], 1);
    let result = array_writer.write_data(array.view(), Some(&[5, 5]), Some(&[6, 6]));

    assert_eq!(
        error_string(result),
        "Offset and count exceed dimension: offset 5, count 6, dimension 10"
    );
}

#[test]
fn test_not_an_om_file() {
    let backend = InMemoryBackend::new(vec![0; 100]);
    let result = OmFileReader::new(Arc::new(backend));

    assert_eq!(error_string(result), "Not an OM file");
}

#[test]
fn test_mismatching_cube_dimension_length_for_read() {
    let mut backend = InMemoryBackend::new(vec![]);
    _ = write_i32_om_file(&mut backend);

    let reader = OmFileReader::new(Arc::new(backend)).unwrap();
    let reader = reader.expect_array().unwrap();
    let result = reader.read::<i32>(std::slice::from_ref(&(0..10)));

    assert_eq!(error_string(result), "Mismatching cube dimension length");
}

#[test]
fn test_mismatching_data_type() {
    let mut backend = InMemoryBackend::new(vec![]);
    _ = write_i32_om_file(&mut backend);

    let reader = OmFileReader::new(Arc::new(backend)).unwrap();
    let reader = reader.expect_array().unwrap();
    let result = reader.read::<f32>(&[0..10, 0..10]);

    assert_eq!(error_string(result), "Invalid data type");
}

#[test]
fn test_opening_not_an_om_file() {
    let open = |data: &[u8]| OmFileReader::new(Arc::new(InMemoryBackend::new(data.to_vec())));
    assert!(matches!(
        open(b"This is not an OM file. "),
        Err(OmFilesError::FileTooSmall)
    ));
    assert!(matches!(open(&[1; 64]), Err(OmFilesError::NotAnOmFile)));
}

fn error_string<T>(result: Result<T, OmFilesError>) -> String {
    match result {
        Ok(_) => panic!("Expected error"),
        Err(e) => e.to_string(),
    }
}

fn write_i32_om_file<Backend: OmFileWriterBackend>(backend: Backend) -> Result<(), OmFilesError> {
    let mut writer = OmFileWriter::new(backend, 1024);
    let mut array_writer = writer
        .prepare_array::<i32>(
            vec![10, 10],
            vec![5, 5],
            OmCompressionType::PforDelta2d,
            1.0,
            0.0,
        )
        .unwrap();

    let array = ArrayD::from_elem(vec![10, 10], 1);
    array_writer.write_data(array.view(), None, None).unwrap();

    let variable_meta = array_writer.finalize();
    let variable = writer.write_array(variable_meta, "data", &[]).unwrap();
    writer.write_trailer(variable).unwrap();
    Ok(())
}

#[macro_rules_attribute::apply(smol_macros::test)]
async fn cancelling_a_read_releases_the_shared_permit() -> Result<(), OmFilesError> {
    use omfiles::reader_async::OmFileReaderAsync;
    use omfiles::traits::{OmFileReaderBackend, OmFileReaderBackendAsync};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Waker};

    struct Backend {
        file: InMemoryBackend,
        stall_after: AtomicUsize,
    }

    impl OmFileReaderBackendAsync for Backend {
        type Bytes = Vec<u8>;

        fn count_async(&self) -> usize {
            self.file.count()
        }

        async fn get_bytes_async(
            &self,
            offset: u64,
            count: u64,
        ) -> Result<Self::Bytes, OmFilesError> {
            if self.stall_after.fetch_sub(1, Ordering::Relaxed) == 0 {
                std::future::pending::<()>().await;
            }
            Ok(self.file.get_bytes(offset, count)?.to_vec())
        }
    }

    let mut file = InMemoryBackend::new(vec![]);
    write_i32_om_file(&mut file)?;
    let backend = Arc::new(Backend {
        file,
        stall_after: AtomicUsize::new(usize::MAX),
    });
    let reader = OmFileReaderAsync::new(backend.clone()).await?;
    let mut array = reader.expect_array()?;
    array.set_max_concurrency(1.try_into().unwrap());
    // Let the index request finish, then suspend the payload request.
    backend.stall_after.store(1, Ordering::Relaxed);
    let mut cx = Context::from_waker(Waker::noop());
    let read = || Box::pin(array.read::<i32>(&[0..10, 0..10]));
    let mut pending = read();
    assert!(pending.as_mut().poll(&mut cx).is_pending());
    drop(pending);
    assert!(matches!(
        read().as_mut().poll(&mut cx),
        std::task::Poll::Ready(Ok(_))
    ));
    Ok(())
}
