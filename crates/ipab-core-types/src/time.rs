use std::fmt;

use thiserror::Error;

/// UTC timestamp in canonical `YYYY-MM-DDTHH:mm:ss.sssZ` format.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Time(String);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum TimeError {
    #[error("expected UTC timestamp in YYYY-MM-DDTHH:mm:ss.sssZ format")]
    InvalidFormat,
    #[error("date is out of range")]
    InvalidDate,
    #[error("time of day is out of range")]
    InvalidTimeOfDay,
}

impl Time {
    pub fn parse(input: &str) -> Result<Self, TimeError> {
        let bytes = input.as_bytes();
        if bytes.len() != 24
            || !bytes.iter().enumerate().all(|(index, byte)| match index {
                4 | 7 => *byte == b'-',
                10 => *byte == b'T',
                13 | 16 => *byte == b':',
                19 => *byte == b'.',
                23 => *byte == b'Z',
                _ => byte.is_ascii_digit(),
            })
        {
            return Err(TimeError::InvalidFormat);
        }

        let number = |start, end| {
            bytes[start..end]
                .iter()
                .fold(0_u32, |value, &digit| value * 10 + u32::from(digit - b'0'))
        };
        let year = number(0, 4);
        let days = match number(5, 7) {
            1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
            4 | 6 | 9 | 11 => 30,
            2 if year % 400 == 0 || (year % 4 == 0 && year % 100 != 0) => 29,
            2 => 28,
            _ => return Err(TimeError::InvalidDate),
        };
        if !(1..=days).contains(&number(8, 10)) {
            return Err(TimeError::InvalidDate);
        }
        if number(11, 13) > 23 || number(14, 16) > 59 || number(17, 19) > 59 {
            return Err(TimeError::InvalidTimeOfDay);
        }
        Ok(Self(input.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Time {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_times_round_trip_in_chronological_order() {
        let inputs = [
            "1999-12-31T23:59:59.999Z",
            "2000-01-01T00:00:00.000Z",
            "2000-01-01T00:00:00.001Z",
            "2000-02-29T00:00:00.000Z",
            "2025-02-28T00:00:00.000Z",
            "2025-04-30T00:00:00.000Z",
            "2025-07-31T00:00:00.000Z",
        ];
        let times = inputs.map(|input| {
            let time = Time::parse(input).unwrap();
            assert_eq!(time.as_str(), input);
            assert_eq!(time.to_string(), input);
            time
        });
        assert!(times.windows(2).all(|pair| pair[0] < pair[1]));
    }

    #[test]
    fn distinguishes_format_date_and_time_errors() {
        use TimeError::*;
        for (error, inputs) in [
            (
                InvalidDate,
                &[
                    "1900-02-29T00:00:00.000Z",
                    "2025-02-29T00:00:00.000Z",
                    "2025-04-31T00:00:00.000Z",
                    "2025-00-01T00:00:00.000Z",
                    "2025-13-01T00:00:00.000Z",
                    "2025-01-00T00:00:00.000Z",
                    "2025-01-32T00:00:00.000Z",
                ][..],
            ),
            (
                InvalidTimeOfDay,
                &[
                    "2025-01-01T24:00:00.000Z",
                    "2025-01-01T00:60:00.000Z",
                    "2025-01-01T23:59:60.000Z",
                ][..],
            ),
            (
                InvalidFormat,
                &[
                    "2025-01-01T00:00:00.0Z",
                    "2025-01-01T00:00:00.00Z",
                    "2025-01-01T00:00:00.0000Z",
                    "2025-01-01T00:00:00.000+08:00",
                    "2025-01-01T00:00:00.000-00:00",
                    "2025-01-01t00:00:00.000z",
                    "2025-01-01T00:00:00.\u{00e9}0Z",
                    "",
                ][..],
            ),
        ] {
            for input in inputs {
                assert_eq!(Time::parse(input), Err(error), "{input}");
            }
        }
    }
}
