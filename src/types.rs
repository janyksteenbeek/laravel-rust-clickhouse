//! Column types that keep what a `f64` or a second-resolution timestamp would lose.
//!
//! - [`Decimal64`] and [`Decimal128`] hold a `Decimal(P, S)` as its exact scaled integer. The
//!   scale is part of the type, so `12.3400` stays `12.3400` and never passes through a float.
//! - [`DateTime64`] holds a `DateTime64(P)` as its exact tick count, with the precision in the
//!   type.
//!
//! Each one is the column's own wire representation in a row, and its exact text when bound as a
//! query parameter, so the same value can be inserted, read back and used in a `WHERE`.
//!
//! The other types need no wrapper: `UInt64` is a `u64` over its whole range, `UUID` is a
//! [`uuid::Uuid`] with `#[serde(with = "clickhouse::serde::uuid")]`, `Nullable(T)` is an
//! `Option<T>`, and `Array(T)` is a `Vec<T>`.

use std::fmt;
use std::str::FromStr;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::de::{self, Deserialize, Deserializer};
use serde::ser::{Serialize, Serializer};

/// The name the official client's parameter serializer writes without quotes, for its own wide
/// integers. A decimal or a timestamp inside an `Array(...)` parameter has to be a bare number
/// too: the server refuses `['12.3400']` for an `Array(Decimal(18, 4))`.
///
/// Only digits, a sign and a decimal point are ever written this way. The name belongs to the
/// client version this crate pins, and `tests/types.rs` binds such arrays against a real server.
const BARE_NUMBER: &str = "clickhouse::types::int256::Int256";

/// A decimal or a timestamp that couldn't be read from text.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("`{input}` isn't a valid {expected}")]
pub struct ParseError {
    input: String,
    expected: String,
}

impl ParseError {
    fn new(input: &str, expected: impl Into<String>) -> Self {
        Self {
            input: input.to_owned(),
            expected: expected.into(),
        }
    }
}

/// Writes a scaled integer as a decimal with exactly `scale` fractional digits.
fn format_scaled(
    f: &mut fmt::Formatter<'_>,
    negative: bool,
    magnitude: u128,
    scale: u32,
) -> fmt::Result {
    let sign = if negative { "-" } else { "" };
    if scale == 0 {
        return write!(f, "{sign}{magnitude}");
    }

    let divisor = 10_u128.pow(scale);
    write!(
        f,
        "{sign}{}.{:0width$}",
        magnitude / divisor,
        magnitude % divisor,
        width = scale as usize
    )
}

/// Reads a decimal into its scaled integer. Fewer fractional digits than `scale` are padded with
/// zeros; more are refused, since dropping them would change the value.
fn parse_scaled(input: &str, scale: u32) -> Option<i128> {
    let (negative, digits) = match input.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, input.strip_prefix('+').unwrap_or(input)),
    };
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));

    let all_digits = |part: &str| part.bytes().all(|byte| byte.is_ascii_digit());
    if whole.is_empty() && fraction.is_empty() || !all_digits(whole) || !all_digits(fraction) {
        return None;
    }
    if fraction.len() > scale as usize {
        return None;
    }

    let mut magnitude: i128 = 0;
    for byte in whole.bytes().chain(fraction.bytes()) {
        magnitude = magnitude
            .checked_mul(10)?
            .checked_add(i128::from(byte - b'0'))?;
    }
    for _ in fraction.len()..scale as usize {
        magnitude = magnitude.checked_mul(10)?;
    }

    Some(if negative { -magnitude } else { magnitude })
}

macro_rules! decimal {
    ($(#[$doc:meta])* $name:ident, $inner:ty, $precision:literal, $serialize:ident, $max_scale:literal) => {
        $(#[$doc])*
        #[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub struct $name<const SCALE: u32>($inner);

        impl<const SCALE: u32> $name<SCALE> {
            /// The number of fractional digits.
            pub const SCALE: u32 = {
                assert!(SCALE <= $max_scale, "the scale is larger than the type's precision");
                SCALE
            };

            /// The largest value the column can hold: every one of its digits a nine.
            pub const MAX: Self = Self((10 as $inner).pow($precision) - 1);

            /// The smallest value the column can hold.
            pub const MIN: Self = Self(-((10 as $inner).pow($precision) - 1));

            /// Zero.
            pub const ZERO: Self = Self(0);

            /// A decimal from its scaled integer: the value times `10^SCALE`. With a scale of 4,
            /// `123400` is `12.3400`.
            ///
            /// Returns `None` when the value has more digits than the column's precision. The
            /// server would store such a value and then refuse to read it back as text.
            #[must_use]
            pub const fn from_scaled(value: $inner) -> Option<Self> {
                let _ = Self::SCALE;
                if value > Self::MAX.0 || value < Self::MIN.0 {
                    return None;
                }

                Some(Self(value))
            }

            /// The scaled integer: the value times `10^SCALE`.
            #[must_use]
            pub const fn scaled(self) -> $inner {
                self.0
            }

            /// A decimal from a whole number, or `None` when it doesn't fit.
            #[must_use]
            pub const fn from_integer(value: $inner) -> Option<Self> {
                match value.checked_mul((10 as $inner).pow(Self::SCALE)) {
                    Some(scaled) => Self::from_scaled(scaled),
                    None => None,
                }
            }

            /// The sum, or `None` when it doesn't fit.
            #[must_use]
            pub const fn checked_add(self, other: Self) -> Option<Self> {
                match self.0.checked_add(other.0) {
                    Some(sum) => Self::from_scaled(sum),
                    None => None,
                }
            }

            /// The difference, or `None` when it doesn't fit.
            #[must_use]
            pub const fn checked_sub(self, other: Self) -> Option<Self> {
                match self.0.checked_sub(other.0) {
                    Some(difference) => Self::from_scaled(difference),
                    None => None,
                }
            }

            /// The ClickHouse type, such as `Decimal(18, 4)`, for a `{name:Type}` placeholder.
            #[must_use]
            pub fn sql_type() -> String {
                format!("Decimal({}, {})", $precision, Self::SCALE)
            }
        }

        impl<const SCALE: u32> fmt::Display for $name<SCALE> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                format_scaled(f, self.0 < 0, self.0.unsigned_abs() as u128, Self::SCALE)
            }
        }

        impl<const SCALE: u32> fmt::Debug for $name<SCALE> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}({self})", stringify!($name))
            }
        }

        impl<const SCALE: u32> FromStr for $name<SCALE> {
            type Err = ParseError;

            /// Reads a decimal such as `-12.34`. A value with more fractional digits than the
            /// scale is refused: it's never rounded.
            fn from_str(input: &str) -> Result<Self, ParseError> {
                parse_scaled(input, Self::SCALE)
                    .and_then(|scaled| <$inner>::try_from(scaled).ok())
                    .and_then(Self::from_scaled)
                    .ok_or_else(|| ParseError::new(input, Self::sql_type()))
            }
        }

        impl<const SCALE: u32> Serialize for $name<SCALE> {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                if serializer.is_human_readable() {
                    serializer.serialize_newtype_struct(BARE_NUMBER, &format_args!("{self}"))
                } else {
                    serializer.$serialize(self.0)
                }
            }
        }

        impl<'de, const SCALE: u32> Deserialize<'de> for $name<SCALE> {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                if deserializer.is_human_readable() {
                    String::deserialize(deserializer)?.parse().map_err(de::Error::custom)
                } else {
                    <$inner>::deserialize(deserializer).map(Self)
                }
            }
        }
    };
}

decimal!(
    /// A `Decimal(18, SCALE)` column, also written `Decimal64(SCALE)`: up to 18 significant
    /// digits, held exactly.
    ///
    /// ```
    /// use laravel_rust_clickhouse::types::Decimal64;
    ///
    /// let amount: Decimal64<4> = "12.34".parse().unwrap();
    ///
    /// assert_eq!(amount.scaled(), 123_400);
    /// assert_eq!(amount.to_string(), "12.3400");
    /// assert!("0.00001".parse::<Decimal64<4>>().is_err());
    /// ```
    Decimal64,
    i64,
    18,
    serialize_i64,
    18
);

decimal!(
    /// A `Decimal(38, SCALE)` column, also written `Decimal128(SCALE)`: up to 38 significant
    /// digits, held exactly.
    ///
    /// ```
    /// use laravel_rust_clickhouse::types::Decimal128;
    ///
    /// let balance: Decimal128<8> = "-99999999999999999999.00000001".parse().unwrap();
    ///
    /// assert_eq!(balance.to_string(), "-99999999999999999999.00000001");
    /// ```
    Decimal128,
    i128,
    38,
    serialize_i128,
    38
);

/// A `DateTime64(PRECISION)` column: an instant as its exact count of ticks since the Unix epoch,
/// where a tick is `10^-PRECISION` seconds. Precision 3 is milliseconds, 6 is microseconds and 9
/// is nanoseconds.
///
/// The instant is in UTC. A column's time zone changes how the server prints it and never what
/// is stored.
///
/// ```
/// use laravel_rust_clickhouse::types::DateTime64;
///
/// let posted_at = DateTime64::<6>::from_ticks(1_764_849_600_123_456);
///
/// assert_eq!(posted_at.unix_seconds(), 1_764_849_600);
/// assert_eq!(posted_at.subsec_ticks(), 123_456);
/// assert_eq!(posted_at.to_string(), "1764849600.123456");
/// ```
#[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DateTime64<const PRECISION: u32>(i64);

impl<const PRECISION: u32> DateTime64<PRECISION> {
    /// The number of fractional digits of a second.
    pub const PRECISION: u32 = {
        assert!(
            PRECISION <= 9,
            "DateTime64 has at most nanosecond precision"
        );
        PRECISION
    };

    /// How many ticks a second has.
    pub const TICKS_PER_SECOND: i64 = 10_i64.pow(Self::PRECISION);

    /// An instant from its tick count since the Unix epoch.
    #[must_use]
    pub const fn from_ticks(ticks: i64) -> Self {
        let _ = Self::PRECISION;
        Self(ticks)
    }

    /// The tick count since the Unix epoch.
    #[must_use]
    pub const fn ticks(self) -> i64 {
        self.0
    }

    /// An instant from whole seconds since the Unix epoch, or `None` when it doesn't fit.
    #[must_use]
    pub const fn from_unix_seconds(seconds: i64) -> Option<Self> {
        match seconds.checked_mul(Self::TICKS_PER_SECOND) {
            Some(ticks) => Some(Self(ticks)),
            None => None,
        }
    }

    /// The whole seconds since the Unix epoch, rounded toward the past.
    #[must_use]
    pub const fn unix_seconds(self) -> i64 {
        self.0.div_euclid(Self::TICKS_PER_SECOND)
    }

    /// The ticks past the whole second.
    #[must_use]
    pub const fn subsec_ticks(self) -> i64 {
        self.0.rem_euclid(Self::TICKS_PER_SECOND)
    }

    /// The current time, truncated to the precision.
    #[must_use]
    pub fn now() -> Self {
        Self::from_system_time(SystemTime::now()).unwrap_or_default()
    }

    /// An instant from a [`SystemTime`], truncated to the precision, or `None` when it doesn't
    /// fit.
    #[must_use]
    pub fn from_system_time(time: SystemTime) -> Option<Self> {
        let nanos_per_tick = 10_i128.pow(9 - Self::PRECISION);
        let nanos = match time.duration_since(UNIX_EPOCH) {
            Ok(after) => i128::try_from(after.as_nanos()).ok()?,
            Err(before) => -i128::try_from(before.duration().as_nanos()).ok()?,
        };

        i64::try_from(nanos.div_euclid(nanos_per_tick))
            .ok()
            .map(Self)
    }

    /// The instant as a [`SystemTime`], or `None` when the platform's clock can't represent it.
    #[must_use]
    pub fn to_system_time(self) -> Option<SystemTime> {
        let nanos_per_tick = 10_u64.pow(9 - Self::PRECISION);
        let seconds = self.unix_seconds();
        let subsec =
            Duration::from_nanos(u64::try_from(self.subsec_ticks()).ok()? * nanos_per_tick);

        if seconds >= 0 {
            UNIX_EPOCH
                .checked_add(Duration::from_secs(seconds.unsigned_abs()))?
                .checked_add(subsec)
        } else {
            UNIX_EPOCH
                .checked_sub(Duration::from_secs(seconds.unsigned_abs()))?
                .checked_add(subsec)
        }
    }

    /// The ClickHouse type, such as `DateTime64(6, 'UTC')`, for a `{name:Type}` placeholder.
    #[must_use]
    pub fn sql_type() -> String {
        format!("DateTime64({}, 'UTC')", Self::PRECISION)
    }
}

/// The instant as a Unix timestamp with exactly `PRECISION` fractional digits, such as
/// `1764849600.123456`. ClickHouse reads this form as UTC whatever the session's time zone is.
impl<const PRECISION: u32> fmt::Display for DateTime64<PRECISION> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        format_scaled(
            f,
            self.0 < 0,
            u128::from(self.0.unsigned_abs()),
            Self::PRECISION,
        )
    }
}

impl<const PRECISION: u32> fmt::Debug for DateTime64<PRECISION> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DateTime64({self})")
    }
}

impl<const PRECISION: u32> FromStr for DateTime64<PRECISION> {
    type Err = ParseError;

    /// Reads a Unix timestamp such as `1764849600.123456`.
    fn from_str(input: &str) -> Result<Self, ParseError> {
        parse_scaled(input, Self::PRECISION)
            .and_then(|ticks| i64::try_from(ticks).ok())
            .map(Self)
            .ok_or_else(|| {
                ParseError::new(
                    input,
                    format!("DateTime64({}) Unix timestamp", Self::PRECISION),
                )
            })
    }
}

impl<const PRECISION: u32> Serialize for DateTime64<PRECISION> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if serializer.is_human_readable() {
            serializer.serialize_newtype_struct(BARE_NUMBER, &format_args!("{self}"))
        } else {
            serializer.serialize_i64(self.0)
        }
    }
}

impl<'de, const PRECISION: u32> Deserialize<'de> for DateTime64<PRECISION> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        if deserializer.is_human_readable() {
            String::deserialize(deserializer)?
                .parse()
                .map_err(de::Error::custom)
        } else {
            i64::deserialize(deserializer).map(Self)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimals_keep_their_scale() {
        let amount: Decimal64<4> = "12.34".parse().unwrap();
        assert_eq!(amount.scaled(), 123_400);
        assert_eq!(amount.to_string(), "12.3400");

        assert_eq!(
            "-0.0001".parse::<Decimal64<4>>().unwrap().to_string(),
            "-0.0001"
        );
        assert_eq!("+7".parse::<Decimal64<2>>().unwrap().to_string(), "7.00");
        assert_eq!(".5".parse::<Decimal64<2>>().unwrap().scaled(), 50);
        assert_eq!(Decimal64::<0>::from_scaled(-42).unwrap().to_string(), "-42");
        assert_eq!(Decimal64::<4>::MIN.to_string(), "-99999999999999.9999");
        assert_eq!(
            Decimal128::<8>::MAX.to_string(),
            "999999999999999999999999999999.99999999"
        );
        assert_eq!(
            Decimal64::<4>::MIN
                .to_string()
                .parse::<Decimal64<4>>()
                .unwrap(),
            Decimal64::<4>::MIN
        );
    }

    #[test]
    fn decimals_refuse_what_they_can_t_hold_exactly() {
        for input in [
            "",
            "-",
            ".",
            "1.23456",
            "1e3",
            "12,5",
            "1.2.3",
            " 1",
            "100000000000000.0000",
        ] {
            assert!(
                input.parse::<Decimal64<4>>().is_err(),
                "`{input}` should be refused"
            );
        }
        assert_eq!(Decimal64::<4>::from_integer(i64::MAX), None);
        assert_eq!(Decimal64::<4>::from_scaled(i64::MAX), None);
        assert_eq!(
            Decimal64::<4>::MAX.checked_add(Decimal64::from_scaled(1).unwrap()),
            None
        );
    }

    #[test]
    fn wide_decimals_are_exact_past_the_range_of_a_float() {
        let balance: Decimal128<8> = "-99999999999999999999.00000001".parse().unwrap();

        assert_eq!(balance.scaled(), -9_999_999_999_999_999_999_900_000_001);
        assert_eq!(balance.to_string(), "-99999999999999999999.00000001");
        assert_eq!(Decimal128::<8>::sql_type(), "Decimal(38, 8)");
    }

    #[test]
    fn timestamps_keep_their_precision() {
        let posted_at = DateTime64::<6>::from_ticks(1_764_849_600_123_456);
        assert_eq!(posted_at.unix_seconds(), 1_764_849_600);
        assert_eq!(posted_at.subsec_ticks(), 123_456);
        assert_eq!(posted_at.to_string(), "1764849600.123456");
        assert_eq!(
            "1764849600.123456".parse::<DateTime64<6>>().unwrap(),
            posted_at
        );
        assert!("1764849600.1234567".parse::<DateTime64<6>>().is_err());

        let before_epoch = DateTime64::<3>::from_ticks(-1);
        assert_eq!(before_epoch.unix_seconds(), -1);
        assert_eq!(before_epoch.subsec_ticks(), 999);
        assert_eq!(before_epoch.to_string(), "-0.001");
    }

    #[test]
    fn timestamps_convert_to_and_from_the_system_clock() {
        let time = UNIX_EPOCH + Duration::new(1_764_849_600, 123_456_789);
        let micros = DateTime64::<6>::from_system_time(time).unwrap();

        assert_eq!(micros.ticks(), 1_764_849_600_123_456);
        assert_eq!(
            micros.to_system_time().unwrap(),
            UNIX_EPOCH + Duration::new(1_764_849_600, 123_456_000)
        );

        let before = UNIX_EPOCH - Duration::from_millis(1_500);
        let millis = DateTime64::<3>::from_system_time(before).unwrap();
        assert_eq!(millis.ticks(), -1_500);
        assert_eq!(millis.to_system_time().unwrap(), before);
    }
}
