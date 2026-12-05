use crate::{ArrowField, ArrowType};
use crate::{Result, TransferredError};
use arrow_schema::DECIMAL128_MAX_PRECISION;
use arrow_schema::IntervalUnit::MonthDayNano;
use arrow_schema::TimeUnit::Microsecond;

/// `transferred`'s internal logical types that `Source`s can use.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ColumnType {
    Bool,
    Int8,
    Int16,
    Int32,
    Int64,
    Float32,
    Float64,
    Decimal(Decimal128),

    // Date & time
    Date,
    Timestamp(TimeZone),
    /// Calendar duration of months, days, and nanoseconds (SQL `INTERVAL`).
    Interval,

    // Text & bytes
    Binary,
    Text,

    // Extended types
    Json,
    Uuid,
}

impl ColumnType {
    /// Picks corresponding `ArrowType` to store data in an Arrow batch for a given `ColumnType`.
    #[must_use = "Constructs `ArrowType` for a use"]
    #[expect(
        clippy::too_many_lines,
        reason = "Types mapping function is intentionally long"
    )]
    pub fn arrow_type(self) -> ArrowType {
        use ColumnType::{
            Binary, Bool, Date, Decimal, Float32, Float64, Int8, Int16, Int32, Int64, Interval,
            Json, Text, Timestamp, Uuid,
        };

        match self {
            Bool => ArrowType::Boolean,
            Int8 => ArrowType::Int8,
            Int16 => ArrowType::Int16,
            Int32 => ArrowType::Int32,
            Int64 => ArrowType::Int64,
            Float32 => ArrowType::Float32,
            Float64 => ArrowType::Float64,
            Decimal(Decimal128 { precision, scale }) => {
                ArrowType::Decimal128(precision, scale.cast_signed())
            }

            // Date & time
            Date => ArrowType::Date32,
            Timestamp(timezone) => match timezone {
                TimeZone::Utc => ArrowType::Timestamp(Microsecond, Some("UTC".into())),
                TimeZone::Naive => ArrowType::Timestamp(Microsecond, None),
            },
            Interval => ArrowType::Interval(MonthDayNano),

            // Text & bytes
            Binary => ArrowType::Binary,
            Text | Json => ArrowType::Utf8,

            // Extended types
            Uuid => ArrowType::FixedSizeBinary(16),
        }
    }

    /// Picks corresponding `ArrowField` to write values in an Arrow batch for a given `ColumnType`.
    pub fn field(self, _name: &str) -> Result<ArrowField> {
        unimplemented!();
        // ArrowField::try_with_extension_type(&mut , extension_type)
    }
}

/// Only 128 bit decimal are present in `Source`s and `Destination`s so far.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Decimal128 {
    precision: u8,
    scale: u8,
}

impl Decimal128 {
    /// Creates new `Decimal128`.
    pub fn new(precision: u8, scale: u8) -> Result<Self> {
        if (1..DECIMAL128_MAX_PRECISION).contains(&precision) && scale <= precision {
            return Ok(Self { precision, scale });
        }

        Err(TransferredError::in_data_type(format!(
            "Incorrect pair `precision = {precision:?}` and `scale = {scale:?}`"
        )))
    }

    /// Getter for precision.
    #[must_use = "Function is a getter, use the value"]
    pub const fn precision(&self) -> u8 {
        self.precision
    }

    /// Getter for scale.
    #[must_use = "Function is a getter, use the value"]
    pub const fn scale(&self) -> u8 {
        self.scale
    }
}

/// Only naive and UTC timezones are present in `Source`s and `Destination`s so far.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum TimeZone {
    Utc,
    Naive,
}
