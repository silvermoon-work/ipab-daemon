use std::fmt;

use thiserror::Error;
use unicode_normalization::{is_nfc, UnicodeNormalization};

const MAX_PATH_BYTES: usize = 4096;
const MAX_SEGMENTS: usize = 256;
const MAX_SEGMENT_BYTES: usize = 255;
const MAX_BUNDLE_UTF16_UNITS: usize = 1024;

/// A canonical absolute path in the content tree.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ContentPath(String);

/// A canonical relative path inside a Bundle.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct BundleRelativePath(String);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum PathError {
    #[error("expected an absolute content path")]
    ExpectedAbsolute,
    #[error("expected a nonempty bundle-relative path")]
    ExpectedRelative,
    #[error("invalid path segment")]
    InvalidSegment,
    #[error("forbidden character in path segment")]
    ForbiddenCharacter,
    #[error("path must be Unicode NFC")]
    NonNfc,
    #[error("absolute path representation exceeds 4096 UTF-8 bytes")]
    PathTooLong,
    #[error("path exceeds 256 segments")]
    TooManySegments,
    #[error("path segment exceeds 255 UTF-8 bytes")]
    SegmentTooLong,
    #[error("bundle-relative path exceeds 1024 UTF-16 code units")]
    BundlePathTooLong,
}

impl ContentPath {
    pub fn root() -> Self {
        Self("/".to_owned())
    }

    pub fn is_root(&self) -> bool {
        self.as_str() == "/"
    }

    pub fn parse(input: &str) -> Result<Self, PathError> {
        validate(input, false, true)?;
        Ok(Self(input.to_owned()))
    }

    /// Explicitly normalize to NFC, applying the path budgets before and after normalization.
    pub fn normalize(input: &str) -> Result<Self, PathError> {
        normalize(input, false).map(Self)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ContentPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl BundleRelativePath {
    pub fn parse(input: &str) -> Result<Self, PathError> {
        validate(input, true, true)?;
        Ok(Self(input.to_owned()))
    }

    /// Explicitly normalize to NFC, applying the path budgets before and after normalization.
    pub fn normalize(input: &str) -> Result<Self, PathError> {
        normalize(input, true).map(Self)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for BundleRelativePath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

fn normalize(input: &str, relative: bool) -> Result<String, PathError> {
    validate(input, relative, false)?;
    let canonical: String = input.nfc().collect();
    validate(&canonical, relative, true)?;
    Ok(canonical)
}

fn validate(input: &str, relative: bool, require_nfc: bool) -> Result<(), PathError> {
    let segments = if relative {
        if input.is_empty() || input.starts_with('/') {
            return Err(PathError::ExpectedRelative);
        }
        input
    } else {
        let segments = input.strip_prefix('/').ok_or(PathError::ExpectedAbsolute)?;
        if segments.is_empty() {
            return Ok(());
        }
        segments
    };

    if input.len() > MAX_PATH_BYTES - usize::from(relative) {
        return Err(PathError::PathTooLong);
    }
    if relative && input.encode_utf16().count() > MAX_BUNDLE_UTF16_UNITS {
        return Err(PathError::BundlePathTooLong);
    }
    for (index, segment) in segments.split('/').enumerate() {
        if index >= MAX_SEGMENTS {
            return Err(PathError::TooManySegments);
        }
        validate_segment(segment, relative, require_nfc)?;
    }
    Ok(())
}

pub(crate) fn validate_segment(
    segment: &str,
    relative: bool,
    require_nfc: bool,
) -> Result<(), PathError> {
    if segment.len() > MAX_SEGMENT_BYTES {
        return Err(PathError::SegmentTooLong);
    }
    if matches!(segment, "" | "." | "..") || (relative && segment.ends_with(['.', ' '])) {
        return Err(PathError::InvalidSegment);
    }
    if segment.chars().any(|ch| {
        matches!(ch, '/' | '\\')
            || ch.is_control()
            || (relative && matches!(ch, ':' | '*' | '?' | '"' | '<' | '>' | '|'))
    }) {
        return Err(PathError::ForbiddenCharacter);
    }
    if require_nfc && !is_nfc(segment) {
        return Err(PathError::NonNfc);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{collections::HashSet, iter::repeat_n};

    #[test]
    fn canonical_paths_are_literal_values() {
        let root = ContentPath::root();
        assert!(root.is_root());
        assert_eq!(ContentPath::parse("/"), Ok(root.clone()));
        assert_eq!(ContentPath::normalize("/"), Ok(root.clone()));
        let value = "/\u{4e2d}/\u{1f600}/literal %20#";
        let path = ContentPath::parse(value).unwrap();
        assert!(!path.is_root());
        assert_eq!(path.as_str(), value);
        assert_eq!(path.to_string(), value);
        assert!(root < path);
        assert!(HashSet::from([path]).contains(&ContentPath::parse(value).unwrap()));
        for value in ["index.js", "types/app.yaml", "\u{4e2d}/\u{1f600}"] {
            let path = BundleRelativePath::parse(value).unwrap();
            assert_eq!(path.as_str(), value);
            assert_eq!(path.to_string(), value);
            assert!(HashSet::from([path]).contains(&BundleRelativePath::parse(value).unwrap()));
        }
    }

    #[test]
    fn rejects_invalid_shape_and_segments() {
        for input in ["", "a", ".", ".."] {
            assert_eq!(ContentPath::parse(input), Err(PathError::ExpectedAbsolute));
        }
        for input in ["", "/", "/a", "//server/share"] {
            assert_eq!(
                BundleRelativePath::parse(input),
                Err(PathError::ExpectedRelative)
            );
        }
        assert_eq!(ContentPath::parse("//"), Err(PathError::InvalidSegment));
        for input in ["a/", "a//b", ".", "..", "a/./b", "a/../b"] {
            assert_eq!(
                ContentPath::parse(&format!("/{input}")),
                Err(PathError::InvalidSegment)
            );
            assert_eq!(
                BundleRelativePath::parse(input),
                Err(PathError::InvalidSegment)
            );
        }
        for input in ["a\\b", "a\0b", "a\tb", "a\nb", "a\x1fb", "a\u{0085}b"] {
            assert_eq!(
                ContentPath::parse(&format!("/{input}")),
                Err(PathError::ForbiddenCharacter)
            );
            assert_eq!(
                BundleRelativePath::parse(input),
                Err(PathError::ForbiddenCharacter)
            );
        }
    }

    #[test]
    fn bundle_segments_also_enforce_portable_spelling() {
        for input in ["a./b", "a /b", "a.", "a "] {
            assert_eq!(
                BundleRelativePath::parse(input),
                Err(PathError::InvalidSegment)
            );
            assert!(ContentPath::parse(&format!("/{input}")).is_ok());
        }
        for input in [
            "a:b",
            "a*b",
            "a?b",
            "a\"b",
            "a<b",
            "a>b",
            "a|b",
            "C:/a",
            "C:\\a",
            "\\\\server\\share",
        ] {
            assert_eq!(
                BundleRelativePath::parse(input),
                Err(PathError::ForbiddenCharacter)
            );
        }
    }

    #[test]
    fn normalization_is_explicit_and_idempotent() {
        let canonical = "/\u{00e9}/a";
        assert_eq!(ContentPath::parse("/e\u{0301}/a"), Err(PathError::NonNfc));
        assert_eq!(
            ContentPath::normalize("/e\u{0301}/a"),
            ContentPath::parse(canonical)
        );
        assert_eq!(
            ContentPath::normalize(canonical),
            ContentPath::parse(canonical)
        );

        let canonical = "\u{00e9}/a";
        assert_eq!(
            BundleRelativePath::parse("e\u{0301}/a"),
            Err(PathError::NonNfc)
        );
        assert_eq!(
            BundleRelativePath::normalize("e\u{0301}/a"),
            BundleRelativePath::parse(canonical)
        );
        assert_eq!(
            BundleRelativePath::normalize(canonical),
            BundleRelativePath::parse(canonical)
        );
        assert_eq!(
            BundleRelativePath::normalize("e\u{0301}/../a"),
            Err(PathError::InvalidSegment)
        );
    }

    #[test]
    fn enforces_segment_byte_and_count_boundaries() {
        let segment = "\u{4e2d}".repeat(85);
        let too_long = format!("{segment}x");
        let segments = repeat_n("a", 256).collect::<Vec<_>>().join("/");
        let too_many = format!("{segments}/a");
        for (valid, invalid, error) in [
            (segment, too_long, PathError::SegmentTooLong),
            (segments, too_many, PathError::TooManySegments),
        ] {
            assert!(ContentPath::parse(&format!("/{valid}")).is_ok());
            assert!(BundleRelativePath::parse(&valid).is_ok());
            assert_eq!(ContentPath::parse(&format!("/{invalid}")), Err(error));
            assert_eq!(BundleRelativePath::parse(&invalid), Err(error));
        }
    }

    #[test]
    fn enforces_absolute_byte_boundary() {
        let path = format!(
            "/{}",
            repeat_n("a".repeat(255), 16).collect::<Vec<_>>().join("/")
        );
        assert_eq!(path.len(), 4096);
        assert!(ContentPath::parse(&path).is_ok());
        // Add one byte without growing any segment past 255 bytes.
        let path = format!("{}/a", &path[..4095]);
        assert_eq!(path.len(), 4097);
        assert_eq!(ContentPath::parse(&path), Err(PathError::PathTooLong));
    }

    #[test]
    fn enforces_bundle_utf16_boundary_for_bmp_and_non_bmp() {
        let bmp = repeat_n("\u{4e2d}".repeat(77), 13)
            .chain(["xxxxxxxxxx".into()])
            .collect::<Vec<_>>()
            .join("/");
        let supplementary = repeat_n("\u{1f600}".repeat(63), 8)
            .chain(["xxxxxxxx".into()])
            .collect::<Vec<_>>()
            .join("/");
        for path in [bmp, supplementary] {
            assert_eq!(path.encode_utf16().count(), 1024);
            assert!(BundleRelativePath::parse(&path).is_ok());
            let too_long = format!("{path}x");
            assert_eq!(too_long.encode_utf16().count(), 1025);
            assert_eq!(
                BundleRelativePath::parse(&too_long),
                Err(PathError::BundlePathTooLong)
            );
        }
    }

    #[test]
    fn enforces_budgets_before_and_after_normalization() {
        let shrinking = "e\u{0301}".repeat(86);
        // U+0344 decomposes into two combining marks even in NFC.
        let growing = "\u{0344}".repeat(64);
        for segment in [shrinking, growing] {
            assert_eq!(
                ContentPath::normalize(&format!("/{segment}")),
                Err(PathError::SegmentTooLong)
            );
            assert_eq!(
                BundleRelativePath::normalize(&segment),
                Err(PathError::SegmentTooLong)
            );
        }
        let growing_absolute = repeat_n("\u{0344}".repeat(61), 17)
            .collect::<Vec<_>>()
            .join("/");
        assert_eq!(
            ContentPath::normalize(&format!("/{growing_absolute}")),
            Err(PathError::PathTooLong)
        );
        let growing_relative = repeat_n("\u{0344}".repeat(44), 12)
            .collect::<Vec<_>>()
            .join("/");
        assert_eq!(
            BundleRelativePath::normalize(&growing_relative),
            Err(PathError::BundlePathTooLong)
        );
        assert_eq!(
            BundleRelativePath::normalize(&"\u{4e2d}".repeat(1366)),
            Err(PathError::PathTooLong)
        );
    }
}
