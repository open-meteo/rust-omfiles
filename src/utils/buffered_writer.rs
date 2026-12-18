use crate::errors::OmFilesError;
use crate::traits::OmFileWriterBackend;

/// Initialized staging storage for writes to a backend.
pub struct OmBufferedWriter<Backend: OmFileWriterBackend> {
    buffer: Vec<u8>,
    backend: Backend,
    write_position: usize,
    pub total_bytes_written: usize,
    initial_capacity: usize,
}

fn size_error() -> OmFilesError {
    OmFilesError::FileWriterError {
        errno: 0,
        error: "Writer size or allocation exceeds available memory".into(),
    }
}

impl<Backend: OmFileWriterBackend> OmBufferedWriter<Backend> {
    pub fn try_new(backend: Backend, initial_capacity: usize) -> Result<Self, OmFilesError> {
        let mut buffer = Vec::new();
        buffer
            .try_reserve_exact(initial_capacity)
            .map_err(|_| size_error())?;
        buffer.resize(initial_capacity, 0);
        Ok(Self {
            buffer,
            backend,
            write_position: 0,
            total_bytes_written: 0,
            initial_capacity: initial_capacity.max(1),
        })
    }

    pub fn try_increment_write_position(&mut self, bytes: usize) -> Result<(), OmFilesError> {
        let next = self
            .write_position
            .checked_add(bytes)
            .ok_or_else(size_error)?;
        let total = self
            .total_bytes_written
            .checked_add(bytes)
            .ok_or_else(size_error)?;
        if next > self.buffer.len() {
            return Err(size_error());
        }
        self.write_position = next;
        self.total_bytes_written = total;
        Ok(())
    }

    pub fn append(&mut self, bytes: &[u8]) -> Result<(), OmFilesError> {
        self.reallocate(bytes.len())?;
        self.buffer_at_write_position()[..bytes.len()].copy_from_slice(bytes);
        self.try_increment_write_position(bytes.len())
    }

    pub fn align_to_8_bytes(&mut self) -> Result<(), OmFilesError> {
        let padding = (8 - self.total_bytes_written % 8) % 8;
        self.reallocate(padding)?;
        self.buffer[self.write_position..self.write_position + padding].fill(0);
        self.try_increment_write_position(padding)
    }

    pub fn remaining_capacity(&self) -> usize {
        self.buffer.len().saturating_sub(self.write_position)
    }

    pub fn buffer_at_write_position(&mut self) -> &mut [u8] {
        &mut self.buffer[self.write_position..]
    }

    pub fn reallocate(&mut self, minimum_capacity: usize) -> Result<(), OmFilesError> {
        if self.write_position > self.buffer.len()
            || minimum_capacity > isize::MAX as usize
            || self
                .total_bytes_written
                .checked_add(minimum_capacity)
                .is_none()
        {
            return Err(size_error());
        }
        if self.remaining_capacity() >= minimum_capacity {
            return Ok(());
        }
        self.write_to_file()?;
        if self.remaining_capacity() >= minimum_capacity {
            return Ok(());
        }
        let unit = self.initial_capacity;
        let new_capacity = minimum_capacity
            .div_ceil(unit)
            .checked_mul(unit)
            .ok_or_else(size_error)?;
        self.buffer
            .try_reserve_exact(new_capacity - self.buffer.len())
            .map_err(|_| size_error())?;
        self.buffer.resize(new_capacity, 0);
        Ok(())
    }

    pub fn write_to_file(&mut self) -> Result<(), OmFilesError> {
        if self.write_position > self.buffer.len() {
            return Err(size_error());
        }
        if self.write_position == 0 {
            return Ok(());
        }
        self.backend.write(&self.buffer[..self.write_position])?;
        self.write_position = 0;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backends::memory::InMemoryBackend;

    #[test]
    fn flush_preserves_bytes_at_every_file_offset() {
        use crate::traits::OmFileReaderBackend;
        let mut backend = InMemoryBackend::new(Vec::new());
        let mut expected = Vec::new();
        {
            let mut writer = OmBufferedWriter::try_new(&mut backend, 1).unwrap();
            for count in 1..33 {
                writer.reallocate(count).unwrap();
                writer.buffer_at_write_position()[..count].fill(count as u8);
                expected.extend(std::iter::repeat_n(count as u8, count));
                writer.try_increment_write_position(count).unwrap();
                writer.write_to_file().unwrap();
            }
        }
        assert_eq!(
            backend.get_bytes(0, expected.len() as u64).unwrap(),
            expected
        );
    }

    #[test]
    fn zero_capacity_grows_and_aligns_the_file_with_zero_bytes() {
        let mut backend = InMemoryBackend::new(Vec::new());
        let mut writer = OmBufferedWriter::try_new(&mut backend, 0).unwrap();
        writer.reallocate(13).unwrap();

        assert!(writer.buffer_at_write_position().iter().all(|&b| b == 0));
        writer.buffer_at_write_position().fill(0xa5);
        writer.try_increment_write_position(13).unwrap();
        writer.align_to_8_bytes().unwrap();
        assert_eq!(writer.total_bytes_written, 16);
        assert_eq!(&writer.buffer[..writer.write_position], &[0; 3]);
        assert!(writer.reallocate(usize::MAX).is_err());
        assert!(writer.try_increment_write_position(usize::MAX).is_err());
    }
}
