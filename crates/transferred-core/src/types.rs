//! Logical column types and their Arrow representation.

mod geo;
mod range;

use crate::{ArrowField, ArrowType, TransferredError, TransferredResult};
use arrow::error::ArrowError;
use arrow_schema::DECIMAL128_MAX_PRECISION;
use arrow_schema::IntervalUnit::MonthDayNano;
use arrow_schema::TimeUnit::Microsecond;
use arrow_schema::extension;

pub use geo::{Edges, Geo};
pub use range::{Range, RangeBounds, RangeElement};

/// `transferred`'s internal logical types that `Source`s can use.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColumnType {
    /// Boolean value.
    Bool,
    /// Signed 8-bit integer.
    Int8,
    /// Signed 16-bit integer.
    Int16,
    /// Signed 32-bit integer.
    Int32,
    /// Signed 64-bit integer.
    Int64,
    /// 32-bit floating-point number.
    Float32,
    /// 64-bit floating-point number.
    Float64,
    /// Fixed-point decimal number with up to 38 digits.
    Decimal(Decimal128),

    // Date & time
    /// Calendar date without time of day.
    Date,
    /// Microsecond-precision timestamp.
    Timestamp(TimeZone),
    /// Calendar duration of months, days, and nanoseconds (SQL `INTERVAL`).
    Interval,

    // Text & bytes
    /// Raw byte sequence.
    Binary,
    /// UTF-8 text string.
    Text,

    // Extended types
    /// Geometry or geography value stored as WKB.
    Geo(Geo),
    /// Ordered interval of values with explicit bound inclusivity.
    Range(Range),
    /// JSON document stored as UTF-8 text.
    Json,
    /// 128-bit universally unique identifier.
    Uuid,
    /// Source-specific type passed through as raw bytes with vendor metadata.
    Opaque(Opaque),
}

impl ColumnType {
    /// Picks corresponding `ArrowType` to store data in an Arrow batch for a given `ColumnType`.
    #[expect(
        clippy::too_many_lines,
        reason = "Types mapping function is intentionally long"
    )]
    pub fn arrow_type(&self) -> ArrowType {
        use ColumnType::{
            Binary, Bool, Date, Decimal, Float32, Float64, Geo, Int8, Int16, Int32, Int64,
            Interval, Json, Opaque, Range, Text, Timestamp, Uuid,
        };

        match self {
            Bool => ArrowType::Boolean,
            Int8 => ArrowType::Int8,
            Int16 => ArrowType::Int16,
            Int32 => ArrowType::Int32,
            Int64 => ArrowType::Int64,
            Float32 => ArrowType::Float32,
            Float64 => ArrowType::Float64,
            &Decimal(Decimal128 { precision, scale }) => {
                ArrowType::Decimal128(precision, scale.cast_signed())
            }

            Date => ArrowType::Date32,
            Timestamp(timezone) => match timezone {
                TimeZone::Utc => ArrowType::Timestamp(Microsecond, Some("UTC".into())),
                TimeZone::Naive => ArrowType::Timestamp(Microsecond, None),
            },
            Interval => ArrowType::Interval(MonthDayNano),

            Range(range) => range.arrow_type(),
            Text | Json => ArrowType::Utf8,
            Uuid => ArrowType::FixedSizeBinary(16),
            Opaque(_) | Geo(_) | Binary => ArrowType::Binary,
        }
    }

    /// Picks corresponding `ArrowField` to write values in an Arrow batch for a given `ColumnType`.
    ///
    /// # Errors
    ///
    /// Returns an error if attaching the Arrow extension metadata fails.
    pub fn arrow_field(&self, name: &str) -> TransferredResult<ArrowField> {
        use ColumnType::{
            Binary, Bool, Date, Decimal, Float32, Float64, Geo, Int8, Int16, Int32, Int64,
            Interval, Json, Opaque, Range, Text, Timestamp, Uuid,
        };
        let mut field = ArrowField::new(name, self.arrow_type(), true);

        match self {
            Range(range) => field.try_with_extension_type(*range)?,
            Geo(geo) => field.try_with_extension_type(geo.to_wkb())?,
            Uuid => field.try_with_extension_type(extension::Uuid)?,
            Json => field.try_with_extension_type(extension::Json::default())?,
            Opaque(opaque) => field.try_with_extension_type(opaque.to_extension())?,

            Bool | Int8 | Int16 | Int32 | Int64 | Float32 | Float64 | Decimal(_) | Date
            | Timestamp(_) | Interval | Text | Binary => {}
        }

        Ok(field)
    }
}

/// Only 128 bit decimal are present in `Source`s and `Destination`s so far.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Decimal128 {
    precision: u8,
    scale: u8,
}

impl Decimal128 {
    /// Creates a new `Decimal128`.
    ///
    /// # Errors
    ///
    /// Returns `TransferredError::DataType` for incorrect `precision` and `scale` pair.
    pub fn new(precision: u8, scale: u8) -> TransferredResult<Self> {
        if (1..=DECIMAL128_MAX_PRECISION).contains(&precision) && scale <= precision {
            return Ok(Self { precision, scale });
        }

        Err(TransferredError::in_data_type(format!(
            "Incorrect pair `precision = {precision:?}` and `scale = {scale:?}`"
        )))
    }

    /// Creates `transferred`'s `Decimal128` from the Arrow's `precision` and `scale` parameters.
    pub(crate) fn from_arrow(precision: u8, scale: i8) -> Result<Self, ArrowError> {
        u8::try_from(scale)
            .ok()
            .and_then(|unsigned| Self::new(precision, unsigned).ok())
            .ok_or_else(|| {
                ArrowError::InvalidArgumentError(format!("invalid decimal({precision}, {scale})"))
            })
    }

    /// Getter for precision.
    pub const fn precision(self) -> u8 {
        self.precision
    }

    /// Getter for scale.
    pub const fn scale(self) -> u8 {
        self.scale
    }
}

/// Only naive and UTC timezones are present in `Source`s and `Destination`s so far.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeZone {
    /// UTC timestamp.
    Utc,
    /// Timestamp without a time zone.
    Naive,
}

/// Metadata for a source-specific type passed through as raw bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
#[expect(clippy::struct_field_names, reason = "Keeping same names with arrow")]
pub struct Opaque {
    /// Source type name (for example, `"macaddr"`).
    pub type_name: String,
    /// Source vendor or engine name (for example, `"PostgreSQL"`).
    pub vendor_name: String,
}

impl Opaque {
    /// Constructor for the `Opaque`.
    pub fn new(type_name: impl Into<String>, vendor_name: impl Into<String>) -> Self {
        Self {
            type_name: type_name.into(),
            vendor_name: vendor_name.into(),
        }
    }

    /// Converts `transferred`'s `Opaque` type into `arrow`'s extension marker.
    fn to_extension(&self) -> extension::Opaque {
        extension::Opaque::new(&self.type_name, &self.vendor_name)
    }
}
