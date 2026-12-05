use crate::{ArrowField, ArrowType};
use crate::{TransferredError, TransferredResult};
use arrow_schema::DECIMAL128_MAX_PRECISION;
use arrow_schema::IntervalUnit::MonthDayNano;
use arrow_schema::TimeUnit::Microsecond;
use arrow_schema::extension;

/// `transferred`'s internal logical types that `Source`s can use.
#[derive(Debug, Clone, PartialEq, Eq)]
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
    Opaque(Opaque),
}

impl ColumnType {
    /// Picks corresponding `ArrowType` to store data in an Arrow batch for a given `ColumnType`.
    #[must_use = "Constructs `ArrowType` for a use"]
    #[expect(
        clippy::too_many_lines,
        reason = "Types mapping function is intentionally long"
    )]
    pub fn arrow_type(&self) -> ArrowType {
        use ColumnType::{
            Binary, Bool, Date, Decimal, Float32, Float64, Int8, Int16, Int32, Int64, Interval,
            Json, Opaque, Text, Timestamp, Uuid,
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

            Text | Json => ArrowType::Utf8,
            Uuid => ArrowType::FixedSizeBinary(16),
            Opaque(_) | Binary => ArrowType::Binary,
        }
    }

    /// Picks corresponding `ArrowField` to write values in an Arrow batch for a given `ColumnType`.
    #[expect(
        clippy::too_many_lines,
        reason = "Types mapping function is intentionally long"
    )]
    pub fn field(&self, name: &str) -> TransferredResult<ArrowField> {
        use ColumnType::{
            Binary, Bool, Date, Decimal, Float32, Float64, Int8, Int16, Int32, Int64, Interval,
            Json, Opaque, Text, Timestamp, Uuid,
        };
        let mut field = ArrowField::new(name, self.arrow_type(), true);

        match self {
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
    /// Creates new `Decimal128`.
    pub fn new(precision: u8, scale: u8) -> TransferredResult<Self> {
        if (1..=DECIMAL128_MAX_PRECISION).contains(&precision) && scale <= precision {
            return Ok(Self { precision, scale });
        }

        Err(TransferredError::in_data_type(format!(
            "Incorrect pair `precision = {precision:?}` and `scale = {scale:?}`"
        )))
    }

    /// Getter for precision.
    #[must_use = "Function is a getter, use the value"]
    pub const fn precision(self) -> u8 {
        self.precision
    }

    /// Getter for scale.
    #[must_use = "Function is a getter, use the value"]
    pub const fn scale(self) -> u8 {
        self.scale
    }
}

/// Only naive and UTC timezones are present in `Source`s and `Destination`s so far.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeZone {
    Utc,
    Naive,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[expect(clippy::struct_field_names, reason = "Keeping same names with arrow")]
pub struct Opaque {
    pub type_name: String,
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
    pub fn to_extension(&self) -> extension::Opaque {
        extension::Opaque::new(&self.type_name, &self.vendor_name)
    }
}
