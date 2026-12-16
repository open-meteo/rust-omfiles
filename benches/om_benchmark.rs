use criterion::{BatchSize, Criterion, criterion_group, criterion_main};
use futures_lite::future::block_on;
use ndarray::{Array, ArrayD};
use omfiles::{
    FileAccessMode, InMemoryBackend, MmapFile, OmCompressionType, OmFilesError,
    reader::OmFileReader,
    reader_async::OmFileReaderAsync,
    traits::{OmArrayVariable, OmFileWriterBackend},
    writer::OmFileWriter,
};
use std::{fs::File, sync::Arc};
use tempfile::tempfile;

const SHAPE: [usize; 3] = [64, 120, 253];

fn write(
    backend: impl OmFileWriterBackend,
    data: &ArrayD<f32>,
    compression: OmCompressionType,
) -> Result<(), OmFilesError> {
    let mut file = OmFileWriter::new(backend, 65536);
    let mut array = file.prepare_array::<f32>(
        SHAPE.map(|n| n as u64).to_vec(),
        vec![1, 12, 253],
        compression,
        10.0,
        0.0,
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
    let data = Array::from_shape_fn(SHAPE, |(y, x, t)| {
        let daily = (t as f32 * std::f32::consts::TAU / 24.0).sin();
        15.0 + 6.0 * daily + x as f32 * 0.04 - y as f32 * 0.1
    })
    .into_dyn();
    let file = tempfile().unwrap();
    write(&file, &data, OmCompressionType::PforDelta2dInt16).unwrap();
    file
}

fn benchmark(c: &mut Criterion) {
    let backend = Arc::new(MmapFile::new(input(), FileAccessMode::ReadOnly).unwrap());
    c.bench_function("open/mapped", |b| {
        b.iter(|| OmFileReader::new(backend.clone()).unwrap())
    });
    let reader = OmFileReader::new(backend.clone()).unwrap();
    let async_reader = block_on(OmFileReaderAsync::new(backend)).unwrap();
    let array = reader.expect_array().unwrap();
    let dims = array.get_dimensions();
    assert_eq!(dims.len(), 3);
    let [height, width, time] = SHAPE.map(|n| n as u64);
    assert!(dims[0] >= height && dims[1] >= width && dims[2] >= time);
    let y = dims[0] / 2;
    let x = dims[1] / 2;
    let rows = y - height / 2..y + height / 2;
    let cols = x - width / 2..x + width / 2;
    let volume = [rows.clone(), cols.clone(), 0..time];
    let data = array.read::<f32>(&volume).unwrap();

    for (name, ranges, max, merge) in [
        ("point", [y..y + 1, x..x + 1, 12..13], 65536, 512),
        ("timeseries", [y..y + 1, x..x + 1, 0..time], 65536, 512),
        ("fragmented", [y - 8..y + 8, x - 16..x + 16, 12..13], 1, 0),
        ("map", [rows, cols, 12..13], 65536, 512),
        ("volume", volume, 65536, 512),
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

criterion_group!(benches, benchmark);
criterion_main!(benches);
