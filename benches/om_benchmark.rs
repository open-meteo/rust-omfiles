use criterion::{BatchSize, Criterion, criterion_group, criterion_main};
use futures_lite::future::block_on;
use ndarray::{Array, ArrayD};
use omfiles::{
    FileAccessMode, InMemoryBackend, MmapFile, OmCompressionType, OmFilesError,
    reader::OmFileReader,
    reader_async::OmFileReaderAsync,
    traits::{OmArrayVariable, OmFileReadable, OmFileVariable, OmFileWriterBackend},
    writer::OmFileWriter,
};
use std::{fs::File, ops::Range, sync::Arc};
use tempfile::tempfile;

const SHAPE: [u64; 3] = [64, 120, 253];
const CHUNK_SHAPE: [u64; 3] = [1, 12, SHAPE[2]];
const WRITE_BUFFER_BYTES: u64 = 64 * 1024;
const SCALE_FACTOR: f32 = 10.0;
const ADD_OFFSET: f32 = 0.0;

const TIME_SLICE: Range<u64> = 12..13;
const FRAGMENTED_SHAPE: [u64; 2] = [16, 32];
// Maximum request size and merge threshold, in bytes.
const DEFAULT_IO: (u64, u64) = (64 * 1024, 512);
const FRAGMENTED_IO: (u64, u64) = (1, 0);

fn write(
    backend: impl OmFileWriterBackend,
    data: &ArrayD<f32>,
    compression: OmCompressionType,
) -> Result<(), OmFilesError> {
    let mut file = OmFileWriter::new(backend, WRITE_BUFFER_BYTES);
    let mut array = file.prepare_array::<f32>(
        SHAPE.to_vec(),
        CHUNK_SHAPE.to_vec(),
        compression,
        SCALE_FACTOR,
        ADD_OFFSET,
    )?;
    array.write_data(data.view(), None, None)?;
    let meta = array.finalize();
    let root = file.write_array(meta, "temperature", &[])?;
    file.write_trailer(root)
}

fn input() -> File {
    if let Some(path) = std::env::var_os("OM_FILE") {
        return File::open(path).expect("cannot open OM_FILE");
    }
    let data = Array::from_shape_fn(SHAPE.map(|n| n as usize), |(y, x, t)| {
        let daily = (t as f32 * std::f32::consts::TAU / 24.0).sin();
        15.0 + 6.0 * daily + x as f32 * 0.04 - y as f32 * 0.1
    })
    .into_dyn();
    let file = tempfile().unwrap();
    write(&file, &data, OmCompressionType::PforDelta2dInt16).unwrap();
    file
}

fn centered(midpoint: u64, length: u64) -> Range<u64> {
    let start = midpoint - length / 2;
    start..start + length
}

fn hierarchy(c: &mut Criterion) {
    let file = tempfile().unwrap();
    let mut writer = OmFileWriter::new(&file, WRITE_BUFFER_BYTES);
    let children: Vec<_> = (0..32_i32)
        .map(|i| {
            writer
                .write_scalar(i, &format!("attribute_{i}"), &[])
                .unwrap()
        })
        .collect();
    let root = writer.write_none("root", &children).unwrap();
    writer.write_trailer(root).unwrap();
    drop(writer);
    let reader = OmFileReader::from_file_handle(file).unwrap();
    c.bench_function("metadata/children", |b| {
        b.iter(|| {
            for i in 0..reader.number_of_children() {
                let child = reader.get_child_by_index(i).unwrap();
                std::hint::black_box(child.name());
            }
        })
    });
}

fn benchmark(c: &mut Criterion) {
    let backend = Arc::new(MmapFile::new(input(), FileAccessMode::ReadOnly).unwrap());
    c.bench_function("open/mapped", |b| {
        b.iter(|| OmFileReader::new(backend.clone()).unwrap())
    });
    let reader = OmFileReader::new(backend.clone()).unwrap();
    let async_reader = block_on(OmFileReaderAsync::new(backend)).unwrap();
    let array = reader.expect_array().unwrap();
    c.bench_function("metadata/array", |b| {
        b.iter(|| {
            let array = std::hint::black_box(&array);
            (
                array.name(),
                array.get_dimensions(),
                array.get_chunk_dimensions(),
                array.compression(),
                array.scale_factor(),
                array.add_offset(),
            )
        })
    });
    let dims = array.get_dimensions();
    assert_eq!(dims.len(), 3);
    let [height, width, time] = SHAPE;
    assert!(dims[0] >= height && dims[1] >= width && dims[2] >= time);
    let y = dims[0] / 2;
    let x = dims[1] / 2;
    let rows = centered(y, height);
    let cols = centered(x, width);
    let volume = [rows.clone(), cols.clone(), 0..time];
    let data = array.read::<f32>(&volume).unwrap();

    let [h, w] = FRAGMENTED_SHAPE;
    let fragmented = [centered(y, h), centered(x, w), TIME_SLICE];
    for (name, ranges, (max, merge)) in [
        ("point", [y..y + 1, x..x + 1, TIME_SLICE], DEFAULT_IO),
        ("timeseries", [y..y + 1, x..x + 1, 0..time], DEFAULT_IO),
        ("fragmented", fragmented, FRAGMENTED_IO),
        ("map", [rows, cols, TIME_SLICE], DEFAULT_IO),
        ("volume", volume, DEFAULT_IO),
    ] {
        let sync = reader.expect_array_with_io_sizes(max, merge).unwrap();
        let asynchronous = async_reader.expect_array_with_io_sizes(max, merge).unwrap();
        let shape = ranges.each_ref().map(|r| r.end - r.start);
        let mut output = ArrayD::<f32>::zeros(shape.map(|n| n as usize).to_vec());
        let mut group = c.benchmark_group(format!("read/{name}"));
        group.bench_function("allocate", |b| {
            b.iter(|| sync.read::<f32>(&ranges).unwrap())
        });
        group.bench_function("reuse", |b| {
            b.iter(|| {
                sync.read_into(&mut output, &ranges, &[0; 3], &shape)
                    .unwrap()
            })
        });
        group.bench_function("async", |b| {
            b.iter(|| block_on(asynchronous.read::<f32>(&ranges)).unwrap())
        });
    }

    let mut group = c.benchmark_group("write");
    for (name, compression) in [
        ("fpx", OmCompressionType::FpxXor2d),
        ("pfor", OmCompressionType::PforDelta2dInt16),
    ] {
        group.bench_function(name, |b| {
            b.iter(|| {
                let mut backend = InMemoryBackend::new(Vec::new());
                write(&mut backend, &data, compression).unwrap();
                backend
            })
        });
    }
    group.bench_function("pfor-file", |b| {
        b.iter_batched_ref(
            || tempfile().unwrap(),
            |file| write(&*file, &data, OmCompressionType::PforDelta2dInt16).unwrap(),
            BatchSize::PerIteration,
        )
    });
}

criterion_group!(benches, benchmark, hierarchy);
criterion_main!(benches);
