//! omfiles is a Rust library for working with the Open-Meteo file format.
//!
//! This library provides functionality for reading and writing OM file format.
//!
#![cfg_attr(docsrs, feature(doc_auto_cfg))]

pub mod reader;
pub mod reader_async;
pub mod traits;
mod variable;
pub mod writer;
pub(crate) mod backends {
    mod file;
    pub mod memory;
    pub mod mmapfile;
}
mod types;
pub(crate) mod utils {
    pub mod buffered_writer;
    pub mod byte_range;
    pub mod reader_utils;
}
mod errors;

pub use backends::memory::InMemoryBackend;
pub use backends::mmapfile::{FileAccessMode, MmapFile};
pub use types::{OmCompressionType, OmDataType};
pub use variable::OmOffsetSize;

pub use errors::OmFilesError;
