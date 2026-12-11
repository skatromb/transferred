use arrow::error::ArrowError;
use arrow_schema::TimeUnit::Microsecond;
use arrow_schema::extension::ExtensionType;

use crate::types::{ColumnType, Decimal128, TimeZone};
use crate::{ArrowField, ArrowFields, ArrowType};

/// Field holding the lower bound.
const LOWER: &str = "lower";
/// Field holding the upper bound.
const UPPER: &str = "upper";
/// Field saying whether the lower bound is inclusive.
const LOWER_INCLUSIVE: &str = "lower_inclusive";
/// Field saying whether the upper bound is inclusive.
const UPPER_INCLUSIVE: &str = "upper_inclusive";
/// Field saying whether the range holds empty range.
const EMPTY: &str = "empty";

/// Field metadata saying whether the range is half open [inclusive, exclusive).
const HALF_OPEN: &str = "half_open";

/// Range column type with its element type and bounds inclusivity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Range {
    /// Element type of the range bounds.
    pub element: RangeElement,
    /// Whether bounds are guaranteed half-open or vary per row.
    pub bounds: RangeBounds,
}

impl Range {
    /// Creates a range column type with the given element type and bound rule.
    pub const fn new(element: RangeElement, bounds: RangeBounds) -> Self {
        Self { element, bounds }
    }

    /// Constructs Arrow's `Struct` to fill it with the transferred's `Range`.
    pub(crate) fn arrow_type(self) -> ArrowType {
        let element_type = ColumnType::from(self.element).arrow_type();
        let arrow_fields = Self::arrow_fields(element_type);

        ArrowType::Struct(arrow_fields)
    }

    /// Constructs Arrow fields from a given `ArrowType` for the transferred's `Range`.
    fn arrow_fields(arrow_type: ArrowType) -> ArrowFields {
        vec![
            ArrowField::new(LOWER, arrow_type.clone(), true),
            ArrowField::new(UPPER, arrow_type, true),
            ArrowField::new(LOWER_INCLUSIVE, ArrowType::Boolean, false),
            ArrowField::new(UPPER_INCLUSIVE, ArrowType::Boolean, false),
            ArrowField::new(EMPTY, ArrowType::Boolean, false),
        ]
        .into()
    }

    /// Checks if given arrow type is a transferred `Range`'s struct and returns its `RangeElement`.
    fn element_of(maybe_range: &ArrowType) -> Result<RangeElement, ArrowError> {
        if let ArrowType::Struct(fields) = maybe_range
            && let Some(maybe_lower) = fields.first()
            // Validate by building dummy fields struct with the `lower` arrow type
            && *fields == Self::arrow_fields(maybe_lower.data_type().clone())
        {
            return RangeElement::from_arrow(maybe_lower.data_type());
        }

        Err(ArrowError::InvalidArgumentError(format!(
            "`{}` expects a struct of `{LOWER}`, `{UPPER}`, `{LOWER_INCLUSIVE}`, `{UPPER_INCLUSIVE}` \
              and `{EMPTY}`, which `{maybe_range}` is not",
            Self::NAME
        )))
    }
}

impl ExtensionType for Range {
    const NAME: &'static str = "transferred.range";
    type Metadata = RangeBounds;

    fn metadata(&self) -> &RangeBounds {
        &self.bounds
    }

    fn serialize_metadata(&self) -> Option<String> {
        use RangeBounds::{Any, HalfOpen};

        match self.bounds {
            HalfOpen => Some(HALF_OPEN.into()),
            Any => None,
        }
    }

    fn deserialize_metadata(metadata: Option<&str>) -> Result<RangeBounds, ArrowError> {
        match metadata {
            Some(HALF_OPEN) => Ok(RangeBounds::HalfOpen),
            // Some serialisers write "" for empty extension metadata
            None | Some("") => Ok(RangeBounds::Any),
            Some(other) => Err(ArrowError::InvalidArgumentError(format!(
                "Unknown `RangeBounds`: `{other}`"
            ))),
        }
    }

    fn supports_data_type(&self, data_type: &ArrowType) -> Result<(), ArrowError> {
        let expected = self.arrow_type();

        if *data_type == expected {
            Ok(())
        } else {
            Err(ArrowError::InvalidArgumentError(format!(
                "`{data_type}` is not supported for the `{}`, should've been `{}`",
                Self::NAME,
                expected
            )))
        }
    }

    fn try_new(data_type: &ArrowType, metadata: RangeBounds) -> Result<Self, ArrowError> {
        let range_element = Self::element_of(data_type)?;

        Ok(Self::new(range_element, metadata))
    }
}

/// Type of the range element.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RangeElement {
    /// Signed 32-bit integer.
    Int32,
    /// Signed 64-bit integer.
    Int64,
    /// Fixed-point 128-bit decimal.
    Decimal(Decimal128),
    /// Calendar date.
    Date,
    /// Microsecond-precision timestamp.
    Timestamp(TimeZone),
}

impl RangeElement {
    /// Constructs `RangeElement` from an `ArrowType` if its type is supported.
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "Rest should fail intendedly"
    )]
    fn from_arrow(arrow_type: &ArrowType) -> Result<Self, ArrowError> {
        use TimeZone::{Naive, Utc};

        let element = match arrow_type {
            ArrowType::Int32 => Self::Int32,
            ArrowType::Int64 => Self::Int64,
            ArrowType::Decimal128(precision, scale) => {
                Self::Decimal(Decimal128::from_arrow(*precision, *scale)?)
            }
            ArrowType::Date32 => Self::Date,
            ArrowType::Timestamp(Microsecond, Some(timezone)) if timezone.as_ref() == "UTC" => {
                Self::Timestamp(Utc)
            }
            ArrowType::Timestamp(Microsecond, None) => Self::Timestamp(Naive),
            other => {
                return Err(ArrowError::InvalidArgumentError(format!(
                    "`{other}` is not supported as a `RangeElement` for the `Range`"
                )));
            }
        };

        Ok(element)
    }
}

impl From<RangeElement> for ColumnType {
    fn from(range_element: RangeElement) -> Self {
        use RangeElement::{Date, Decimal, Int32, Int64, Timestamp};

        match range_element {
            Int32 => Self::Int32,
            Int64 => Self::Int64,
            Decimal(decimal) => Self::Decimal(decimal),
            Date => Self::Date,
            Timestamp(timezone) => Self::Timestamp(timezone),
        }
    }
}

/// Type of bounds in `Range`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RangeBounds {
    /// `[lower, upper)`: lower included, upper excluded.
    HalfOpen,
    /// Unspecified, could vary on each row.
    Any,
}
