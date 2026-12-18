//! Public Rust names for the wire tags defined in the core.
use crate::{
    OmFilesError,
    traits::{OmFileArrayDataType, OmFileScalarDataType, scalar_sealed::ScalarSealed},
};
use om_file_format_core::{OmCompression_t, OmDataType_t, array::Element};

// Use the core discriminants and require exhaustive conversion in both directions.
macro_rules! wire_enum {
    ($(#[$doc:meta])* $name:ident, $core:ident { $($(#[$comment:meta])* $variant:ident => $tag:ident),+ $(,)? }) => {
        $(#[$doc])*
        #[derive(Debug, Clone, Copy, PartialEq)]
        #[repr(u8)]
        pub enum $name {
            $($(#[$comment])* $variant = $core::$tag as u8,)+
        }

        impl $name {
            pub(crate) const fn from_core(value: $core) -> Self {
                match value { $($core::$tag => Self::$variant,)+ }
            }
        }

        impl From<$name> for $core {
            fn from(value: $name) -> Self {
                match value { $($name::$variant => Self::$tag,)+ }
            }
        }
    };
}

wire_enum! {
    /// Data types supported in OM files.
    OmDataType, OmDataType_t {
        None => DATA_TYPE_NONE,
        Int8 => DATA_TYPE_INT8,
        Uint8 => DATA_TYPE_UINT8,
        Int16 => DATA_TYPE_INT16,
        Uint16 => DATA_TYPE_UINT16,
        Int32 => DATA_TYPE_INT32,
        Uint32 => DATA_TYPE_UINT32,
        Int64 => DATA_TYPE_INT64,
        Uint64 => DATA_TYPE_UINT64,
        Float => DATA_TYPE_FLOAT,
        Double => DATA_TYPE_DOUBLE,
        String => DATA_TYPE_STRING,
        Int8Array => DATA_TYPE_INT8_ARRAY,
        Uint8Array => DATA_TYPE_UINT8_ARRAY,
        Int16Array => DATA_TYPE_INT16_ARRAY,
        Uint16Array => DATA_TYPE_UINT16_ARRAY,
        Int32Array => DATA_TYPE_INT32_ARRAY,
        Uint32Array => DATA_TYPE_UINT32_ARRAY,
        Int64Array => DATA_TYPE_INT64_ARRAY,
        Uint64Array => DATA_TYPE_UINT64_ARRAY,
        FloatArray => DATA_TYPE_FLOAT_ARRAY,
        DoubleArray => DATA_TYPE_DOUBLE_ARRAY,
        StringArray => DATA_TYPE_STRING_ARRAY,
    }
}

impl TryFrom<u8> for OmDataType {
    type Error = &'static str;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        OmDataType_t::try_from(value)
            .map(Self::from_core)
            .map_err(|_| "Invalid data type value")
    }
}

impl OmDataType {
    /// Numeric arrays only. String arrays have no supported element type.
    pub fn is_array(&self) -> bool {
        (Self::Int8Array as u8..=Self::DoubleArray as u8).contains(&(*self as u8))
    }

    pub fn is_scalar(&self) -> bool {
        (Self::Int8 as u8..=Self::String as u8).contains(&(*self as u8))
    }

    pub fn is_group(&self) -> bool {
        *self == Self::None
    }
}

wire_enum! {
    /// Compression modes supported in OM files.
    OmCompressionType, OmCompression_t {
        /// Quantize floats to signed 16-bit integers before delta coding.
        PforDelta2dInt16 => COMPRESSION_PFOR_DELTA2D_INT16,
        /// Lossless XOR coding of floating-point bits.
        FpxXor2d => COMPRESSION_FPX_XOR2D,
        /// PFor integer compression with scaling for floating-point inputs.
        PforDelta2d => COMPRESSION_PFOR_DELTA2D,
        /// Apply log10(1+x) before 16-bit quantization.
        PforDelta2dInt16Logarithmic => COMPRESSION_PFOR_DELTA2D_INT16_LOGARITHMIC,
        None => COMPRESSION_NONE,
    }
}

impl TryFrom<u8> for OmCompressionType {
    type Error = OmFilesError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        OmCompression_t::try_from(value)
            .map(Self::from_core)
            .map_err(|_| OmFilesError::InvalidCompressionType)
    }
}

impl<T: Element> OmFileArrayDataType for T {
    const DATA_TYPE_ARRAY: OmDataType = OmDataType::from_core(T::ARRAY_TYPE);
}

// Preserve the alignment exposed by with_raw_bytes.
#[repr(C, align(8))]
struct ScalarBytes<const N: usize>([u8; N]);

macro_rules! numeric_types {
    ($($ty:ty => $scalar:ident),+ $(,)?) => {$(
        impl ScalarSealed for $ty {}
        impl OmFileScalarDataType for $ty {
            const DATA_TYPE_SCALAR: OmDataType = OmDataType::$scalar;

            fn from_raw_bytes(bytes: &[u8]) -> Self {
                Self::from_le_bytes(bytes[..size_of::<Self>()].try_into().unwrap())
            }

            fn with_raw_bytes<T, F: FnOnce(&[u8]) -> T>(&self, f: F) -> T {
                f(&ScalarBytes(self.to_le_bytes()).0)
            }
        }
    )+};
}

numeric_types! {
    i8 => Int8, u8 => Uint8, i16 => Int16, u16 => Uint16,
    i32 => Int32, u32 => Uint32, i64 => Int64, u64 => Uint64,
    f32 => Float, f64 => Double,
}

impl ScalarSealed for String {}
impl ScalarSealed for OmNone {}

impl OmFileScalarDataType for String {
    const DATA_TYPE_SCALAR: OmDataType = OmDataType::String;

    fn from_raw_bytes(bytes: &[u8]) -> Self {
        String::from_utf8_lossy(bytes).into_owned()
    }

    fn with_raw_bytes<T, F>(&self, f: F) -> T
    where
        F: FnOnce(&[u8]) -> T,
    {
        f(self.as_bytes())
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct OmNone();

impl OmFileScalarDataType for OmNone {
    const DATA_TYPE_SCALAR: OmDataType = OmDataType::None;

    fn from_raw_bytes(bytes: &[u8]) -> Self {
        assert!(bytes.is_empty(), "OmNone should not have any bytes");
        OmNone()
    }

    fn with_raw_bytes<T, F>(&self, f: F) -> T
    where
        F: FnOnce(&[u8]) -> T,
    {
        f(&[])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn public_tags_match_the_wire_format() {
        for tag in 0..=u8::MAX {
            assert_eq!(
                OmCompressionType::try_from(tag).ok().map(|v| v as u8),
                (tag <= 4).then_some(tag)
            );
            let ty = OmDataType::try_from(tag).ok();
            assert_eq!(ty.map(|v| v as u8), (tag <= 22).then_some(tag));
            if let Some(ty) = ty {
                assert_eq!(ty.is_scalar(), (1..=11).contains(&tag));
                assert_eq!(ty.is_array(), (12..=21).contains(&tag));
                assert_eq!(ty.is_group(), tag == 0);
            }
        }
    }
    #[test]
    fn numeric_scalars_use_little_endian_bytes() {
        let bytes = [0x78, 0x56, 0x34, 0x12];
        assert_eq!(u32::from_raw_bytes(&bytes), 0x1234_5678);
        0x1234_5678u32.with_raw_bytes(|encoded| assert_eq!(encoded, bytes));

        let bytes = [0x00, 0x00, 0xc0, 0x3f];
        assert_eq!(f32::from_raw_bytes(&bytes), 1.5);
        1.5f32.with_raw_bytes(|encoded| assert_eq!(encoded, bytes));
    }

    #[test]
    fn scalar_read_accepts_unaligned_input_and_ignores_trailing_bytes() {
        // The prefix places the value one byte past an aligned address.
        let storage = ScalarBytes([0xff, 8, 7, 6, 5, 4, 3, 2, 1, 0xee]);
        assert_eq!(u64::from_raw_bytes(&storage.0[1..]), 0x0102_0304_0506_0708);
    }

    #[test]
    fn scalar_write_provides_aligned_storage() {
        42u64.with_raw_bytes(|bytes| {
            assert_eq!(bytes.len(), 8);
            assert_eq!(bytes.as_ptr().align_offset(std::mem::align_of::<i64>()), 0);
        });
        1.5f64.with_raw_bytes(|bytes| {
            assert_eq!(bytes.len(), 8);
            assert_eq!(bytes.as_ptr().align_offset(std::mem::align_of::<i64>()), 0);
        });
    }

    #[test]
    #[should_panic]
    fn scalar_read_rejects_short_input() {
        u64::from_raw_bytes(&[0; 7]);
    }
}
