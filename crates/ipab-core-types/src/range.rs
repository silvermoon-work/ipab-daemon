use thiserror::Error;

/// A file byte range independent of the file length.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ByteRange {
    /// `[start, end_inclusive]`
    Inclusive { start: u64, end_inclusive: u64 },
    /// `[start, EOF)`
    From { start: u64 },
    /// The last `length` bytes.
    Suffix { length: u64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum ByteRangeError {
    #[error("inclusive range starts after its end")]
    Reversed,
    #[error("suffix range must have nonzero length")]
    EmptySuffix,
}

impl ByteRange {
    pub fn inclusive(start: u64, end_inclusive: u64) -> Result<Self, ByteRangeError> {
        let range = Self::Inclusive {
            start,
            end_inclusive,
        };
        range.validate()?;
        Ok(range)
    }

    pub const fn from_start(start: u64) -> Self {
        Self::From { start }
    }

    pub fn suffix(length: u64) -> Result<Self, ByteRangeError> {
        let range = Self::Suffix { length };
        range.validate()?;
        Ok(range)
    }

    /// Check standalone invariants, including for directly constructed variants.
    pub fn validate(&self) -> Result<(), ByteRangeError> {
        match *self {
            Self::Inclusive {
                start,
                end_inclusive,
            } if start > end_inclusive => Err(ByteRangeError::Reversed),
            Self::Suffix { length: 0 } => Err(ByteRangeError::EmptySuffix),
            _ => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_single_byte_and_full_u64_boundaries() {
        for (start, end_inclusive) in [(0, 0), (0, u64::MAX), (u64::MAX, u64::MAX)] {
            let range = ByteRange::inclusive(start, end_inclusive).unwrap();
            assert_eq!(
                range,
                ByteRange::Inclusive {
                    start,
                    end_inclusive
                }
            );
            assert_eq!(range.validate(), Ok(()));
        }
        for start in [0, u64::MAX] {
            let range = ByteRange::from_start(start);
            assert_eq!(range, ByteRange::From { start });
            assert_eq!(range.validate(), Ok(()));
        }
        for length in [1, u64::MAX] {
            let range = ByteRange::suffix(length).unwrap();
            assert_eq!(range, ByteRange::Suffix { length });
            assert_eq!(range.validate(), Ok(()));
        }
    }

    #[test]
    fn rejects_invalid_ranges_at_construction_and_revalidation() {
        use ByteRangeError::*;
        assert_eq!(ByteRange::inclusive(5, 4), Err(Reversed));
        assert_eq!(
            ByteRange::Inclusive {
                start: 2,
                end_inclusive: 1
            }
            .validate(),
            Err(Reversed)
        );
        assert_eq!(ByteRange::suffix(0), Err(EmptySuffix));
        assert_eq!(ByteRange::Suffix { length: 0 }.validate(), Err(EmptySuffix));
    }
}
