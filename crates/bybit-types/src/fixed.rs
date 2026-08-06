use serde::{de, Deserialize, Deserializer, Serialize, Serializer};
use std::fmt;

/// Lossless decimal represented by an integer and base-10 scale.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct FixedPoint {
    pub value: i128,
    pub scale: u32,
}

impl FixedPoint {
    pub const fn new(value: i128, scale: u32) -> Self {
        Self { value, scale }
    }
    pub const fn from_integer(value: i128) -> Self {
        Self { value, scale: 0 }
    }
    pub fn parse(input: &str) -> Result<Self, &'static str> {
        let input = input.trim();
        if input.is_empty() {
            return Err("decimal string is empty");
        }
        let (negative, input) = match input.as_bytes()[0] {
            b'-' => (true, &input[1..]),
            b'+' => (false, &input[1..]),
            _ => (false, input),
        };
        if input.is_empty() {
            return Err("decimal string has no digits");
        }
        let (mantissa, exponent) = match input.find(|c| c == 'e' || c == 'E') {
            Some(i) => (
                &input[..i],
                input[i + 1..]
                    .parse::<i64>()
                    .map_err(|_| "invalid decimal exponent")?,
            ),
            None => (input, 0),
        };
        let mut value = 0u128;
        let mut scale = 0u32;
        let mut dot = false;
        let mut digits = 0;
        for c in mantissa.bytes() {
            if c == b'.' {
                if dot {
                    return Err("decimal string has multiple decimal points");
                }
                dot = true;
                continue;
            }
            if !c.is_ascii_digit() {
                return Err("invalid character in decimal string");
            }
            value = value
                .checked_mul(10)
                .and_then(|v| v.checked_add(u128::from(c - b'0')))
                .ok_or("decimal string overflows")?;
            digits += 1;
            if dot {
                scale = scale.checked_add(1).ok_or("decimal scale overflows")?;
            }
        }
        if digits == 0 {
            return Err("decimal string has no digits");
        }
        let scale_i = i64::from(scale) - exponent;
        let (value, scale) = if scale_i < 0 {
            let power = u32::try_from(-scale_i).map_err(|_| "decimal exponent overflows")?;
            (
                value
                    .checked_mul(
                        10u128
                            .checked_pow(power)
                            .ok_or("decimal exponent overflows")?,
                    )
                    .ok_or("decimal string overflows")?,
                0,
            )
        } else {
            (
                value,
                u32::try_from(scale_i).map_err(|_| "decimal scale overflows")?,
            )
        };
        let signed = i128::try_from(value).map_err(|_| "decimal string overflows")?;
        Ok(Self::new(
            if negative {
                signed.checked_neg().ok_or("decimal string overflows")?
            } else {
                signed
            },
            scale,
        ))
    }
    pub fn to_f64(self) -> f64 {
        self.value as f64 / 10f64.powi(self.scale as i32)
    }
}
impl fmt::Display for FixedPoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.scale == 0 {
            return self.value.fmt(f);
        }
        let negative = self.value < 0;
        let magnitude = self.value.unsigned_abs().to_string();
        let scale = self.scale as usize;
        let body = if magnitude.len() <= scale {
            format!("{}{}", "0".repeat(scale + 1 - magnitude.len()), magnitude)
        } else {
            magnitude
        };
        let split = body.len() - scale;
        if negative {
            write!(f, "-{}.{}", &body[..split], &body[split..])
        } else {
            write!(f, "{}.{}", &body[..split], &body[split..])
        }
    }
}
impl Serialize for FixedPoint {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&self.to_string())
    }
}
impl<'de> Deserialize<'de> for FixedPoint {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> de::Visitor<'de> for V {
            type Value = FixedPoint;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a decimal string or number")
            }
            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                FixedPoint::parse(v).map_err(E::custom)
            }
            fn visit_string<E: de::Error>(self, v: String) -> Result<Self::Value, E> {
                self.visit_str(&v)
            }
            fn visit_i64<E: de::Error>(self, v: i64) -> Result<Self::Value, E> {
                Ok(FixedPoint::from_integer(i128::from(v)))
            }
            fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
                i128::try_from(v)
                    .map(FixedPoint::from_integer)
                    .map_err(|_| E::custom("integer overflows"))
            }
            fn visit_f64<E: de::Error>(self, v: f64) -> Result<Self::Value, E> {
                if v.is_finite() {
                    FixedPoint::parse(&v.to_string()).map_err(E::custom)
                } else {
                    Err(E::custom("number is not finite"))
                }
            }
        }
        d.deserialize_any(V)
    }
}
pub type Price = FixedPoint;
pub type Quantity = FixedPoint;
