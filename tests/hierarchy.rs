use macro_rules_attribute::apply;
use ndarray::{Array2, ArrayD};
use omfiles::{
    FileAccessMode, MmapFile, OmCompressionType, OmDataType, OmFilesError,
    reader::{OmFileReader, OmFileScalar},
    reader_async::OmFileReaderAsync,
    traits::{
        OmArrayVariable, OmFileAsyncReadable, OmFileReadable, OmFileVariable, OmScalarVariable,
    },
    writer::OmFileWriter,
};
use smol_macros::test;
use std::sync::Arc;
use tempfile::NamedTempFile;

fn hierarchical_file() -> Result<NamedTempFile, Box<dyn std::error::Error>> {
    let file = NamedTempFile::new()?;
    let mut file_writer = OmFileWriter::new(file.as_file(), 8);

    let mut write = |rows: usize, cols: usize, start: usize| {
        let data = Array2::from_shape_fn((rows, cols), |(i, j)| (start + i * cols + j) as f32);
        let mut array = file_writer.prepare_array::<f32>(
            vec![rows as u64, cols as u64],
            vec![2, 2],
            OmCompressionType::PforDelta2dInt16,
            1.0,
            0.0,
        )?;
        array.write_data(data.view().into_dyn(), None, None)?;
        Ok::<_, OmFilesError>(array.finalize())
    };
    let subchild_meta = write(4, 500, 30)?;
    let child1_meta = write(2, 2, 10)?;
    let child2_meta = write(2, 2, 20)?;
    let parent_meta = write(3, 3, 0)?;

    let int32_attribute = file_writer.write_scalar(12323154i32, "int32", &[])?;
    let double_attribute = file_writer.write_scalar(12323154f64, "double", &[])?;
    let string_attribute = file_writer.write_scalar("hello".to_string(), "string", &[])?;
    let subchild_var = file_writer.write_array(subchild_meta, "subchild", &[])?;
    let child1_var = file_writer.write_array(child1_meta, "child1", &[subchild_var])?;
    let child2_var = file_writer.write_array(child2_meta, "child2", &[])?;
    let parent_var = file_writer.write_array(
        parent_meta,
        "parent",
        &[
            child1_var,
            child2_var,
            int32_attribute,
            double_attribute,
            string_attribute,
        ],
    )?;

    file_writer.write_trailer(parent_var)?;
    drop(file_writer);
    Ok(file)
}

fn assert_values(data: &ArrayD<f32>, shape: [usize; 2], start: usize) {
    assert_eq!(data.shape(), shape);
    for (index, &value) in data.iter().enumerate() {
        assert_eq!(value, (start + index) as f32, "element {index}");
    }
}

fn assert_attributes(
    int32: OmFileScalar<'_, MmapFile>,
    double: OmFileScalar<'_, MmapFile>,
    string: OmFileScalar<'_, MmapFile>,
) {
    assert_eq!(int32.name(), "int32");
    assert_eq!(int32.read_scalar::<i32>(), Some(12323154));
    assert_eq!(double.name(), "double");
    assert_eq!(double.read_scalar::<f64>(), Some(12323154.0));
    assert_eq!(string.name(), "string");
    assert_eq!(string.read_scalar::<String>().as_deref(), Some("hello"));
}

#[test]
fn test_hierarchical_variables() -> Result<(), Box<dyn std::error::Error>> {
    let file = hierarchical_file()?;

    {
        let reader =
            OmFileReader::from_file(file.path().to_str().ok_or("Non-UTF-8 temporary path")?)?;
        let mapped: &[u8] = reader.backend().as_ref();
        assert!(mapped.subslice_range(reader.name().as_bytes()).is_some());
        let reader = reader.expect_array()?;

        #[cfg(feature = "metadata-tree")]
        {
            use omfiles::OmOffsetSize;
            use omfiles::traits::OmFileVariableMetadataTree;
            use std::collections::HashMap;
            let all_children_meta = reader._get_flat_variable_metadata();
            let expected_metadata = [
                ("/parent/int32", OmOffsetSize::new(3920, 17)),
                ("/parent/double", OmOffsetSize::new(3944, 22)),
                ("/parent/string", OmOffsetSize::new(3968, 27)),
                ("/parent/child1/subchild", OmOffsetSize::new(4000, 80)),
                ("/parent/child1", OmOffsetSize::new(4080, 94)),
                ("/parent/child2", OmOffsetSize::new(4176, 78)),
                ("/parent", OmOffsetSize::new(4256, 158)),
            ]
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect::<HashMap<String, OmOffsetSize>>();
            assert_eq!(all_children_meta, expected_metadata);
        }

        // Check parent data
        // Check number of children at root level
        assert_eq!(reader.number_of_children(), 5);
        let parent = reader.read::<f32>(&[0..3, 0..3])?;
        assert_values(&parent, [3, 3], 0);

        // Check child1 data and its subchild
        let child1 = reader.get_child_by_index(0).unwrap();
        assert_eq!(child1.name(), "child1");
        let child1_data = child1.expect_array()?.read::<f32>(&[0..2, 0..2])?;
        assert_values(&child1_data, [2, 2], 10);

        // Check child1's subchild
        assert_eq!(child1.number_of_children(), 1);
        let subchild = child1.get_child_by_index(0).unwrap();
        assert_eq!(subchild.name(), "subchild");
        let subchild_data = subchild.expect_array()?.read::<f32>(&[0..4, 0..500])?;
        assert_values(&subchild_data, [4, 500], 30);

        // Check child2 data (no children)
        let child2 = reader.get_child_by_index(1).unwrap();
        assert_eq!(child2.name(), "child2");
        assert_eq!(child2.number_of_children(), 0);
        let child2_data = child2.expect_array()?.read::<f32>(&[0..2, 0..2])?;
        assert_values(&child2_data, [2, 2], 20);

        let int32 = reader.get_child_by_index(2).unwrap();
        let double = reader.get_child_by_index(3).unwrap();
        let string = reader.get_child_by_index(4).unwrap();
        assert_attributes(
            int32.expect_scalar()?,
            double.expect_scalar()?,
            string.expect_scalar()?,
        );
    }

    Ok(())
}

#[apply(test!)]
async fn test_read_async() -> Result<(), Box<dyn std::error::Error>> {
    let file = hierarchical_file()?;

    {
        let file_for_reading = file.reopen()?;
        let read_backend = MmapFile::new(file_for_reading, FileAccessMode::ReadOnly)?;
        let backend = Arc::new(read_backend);
        let async_reader = OmFileReaderAsync::new(backend.clone()).await?;
        assert_eq!(Arc::strong_count(&backend), 2);
        assert!(std::ptr::eq(async_reader.backend(), backend.as_ref()));
        assert_eq!(async_reader.name(), "parent");
        let async_reader = async_reader.expect_array()?;
        // valid for all variables!
        assert_eq!(async_reader.data_type(), OmDataType::FloatArray);
        assert_eq!(async_reader.name(), "parent");
        assert_eq!(async_reader.number_of_children(), 5);
        // array variable methods
        assert_eq!(
            async_reader.compression(),
            OmCompressionType::PforDelta2dInt16
        );
        assert_eq!(async_reader.scale_factor(), 1.0);
        assert_eq!(async_reader.add_offset(), 0.0);
        assert_eq!(async_reader.get_dimensions(), &[3, 3]);
        assert_eq!(async_reader.get_chunk_dimensions(), &[2, 2]);

        fn require_send<T: Send>(future: T) -> T {
            future
        }
        let async_data = require_send(async_reader.read::<f32>(&[0..3, 0..3])).await?;
        assert_values(&async_data, [3, 3], 0);

        let partial_async = async_reader.read::<f32>(&[1..2, 0..3]).await?;
        let partial_async = partial_async.as_slice().unwrap();
        assert_eq!(&[3.0, 4.0, 5.0], partial_async);

        // child discovery tests
        let child1 = async_reader.get_child_by_index(0).await.unwrap();
        assert_eq!(child1.name(), "child1");
        let child1_data = child1.expect_array()?.read::<f32>(&[0..2, 0..2]).await?;
        assert_values(&child1_data, [2, 2], 10);

        // Check child1's subchild
        assert_eq!(child1.number_of_children(), 1);
        let subchild = child1.get_child_by_index(0).await.unwrap();
        assert_eq!(subchild.name(), "subchild");
        let subchild_data = subchild
            .expect_array()?
            .read::<f32>(&[0..4, 0..500])
            .await?;
        assert_values(&subchild_data, [4, 500], 30);

        let child2 = async_reader.get_child_by_name("child2").await.unwrap();
        assert_eq!(child2.name(), "child2");
        assert_eq!(child2.number_of_children(), 0);
        let child2_data = child2.expect_array()?.read::<f32>(&[0..2, 0..2]).await?;
        assert_values(&child2_data, [2, 2], 20);

        let int32 = async_reader.get_child_by_index(2).await.unwrap();
        let double = async_reader.get_child_by_index(3).await.unwrap();
        let string = async_reader.get_child_by_index(4).await.unwrap();
        assert_attributes(
            int32.expect_scalar()?,
            double.expect_scalar()?,
            string.expect_scalar()?,
        );

        let no_child = async_reader.get_child_by_name("no_child").await;
        assert!(no_child.is_none());
    }

    Ok(())
}
