use std::{fmt, str::FromStr};

use cid::multibase;
use thiserror::Error;
use uuid::Uuid;

/// A canonical CIDv1 with a raw, dag-pb, or dag-cbor codec and a SHA-256 digest.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Cid(String);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum CidError {
    #[error("expected a 59-byte lowercase base32 CIDv1")]
    InvalidFormat,
    #[error("noncanonical CID encoding")]
    NonCanonical,
    #[error("unsupported CID codec")]
    UnsupportedCodec,
    #[error("expected a SHA-256 multihash with a 32-byte digest")]
    InvalidMultihash,
}

impl Cid {
    pub fn parse(input: &str) -> Result<Self, CidError> {
        let body = input.strip_prefix('b').ok_or(CidError::InvalidFormat)?;
        if body.len() != 58 || !body.bytes().all(|b| matches!(b, b'a'..=b'z' | b'2'..=b'7')) {
            return Err(CidError::InvalidFormat);
        }

        // After the alphabet and length checks, only nonzero padding bits can fail decoding.
        let (_, bytes) = multibase::decode(input).map_err(|_| CidError::NonCanonical)?;
        let mut remaining = bytes.as_slice();
        let cid = cid::Cid::read_bytes(&mut remaining).map_err(|_| CidError::InvalidFormat)?;
        if cid.version() != cid::Version::V1 {
            return Err(CidError::InvalidFormat);
        }
        if !matches!(cid.codec(), 0x55 | 0x70 | 0x71) {
            return Err(CidError::UnsupportedCodec);
        }
        if cid.hash().code() != 0x12 || cid.hash().size() != 32 {
            return Err(CidError::InvalidMultihash);
        }
        if !remaining.is_empty()
            || multibase::encode(multibase::Base::Base32Lower, cid.to_bytes()) != input
        {
            return Err(CidError::NonCanonical);
        }
        Ok(Self(input.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Cid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for Cid {
    type Err = CidError;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        Self::parse(input)
    }
}

/// An opaque root identifier supplied by the content store.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct RootId(pub Uuid);

/// An instance identifier preallocated by the caller and never reused within a host process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct InstanceId(pub Uuid);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum IdError {
    #[error("expected a lowercase hyphenated UUID")]
    InvalidFormat,
}

fn parse_uuid(input: &str) -> Result<Uuid, IdError> {
    if input.len() != uuid::fmt::Hyphenated::LENGTH {
        return Err(IdError::InvalidFormat);
    }
    let id = Uuid::try_parse(input).map_err(|_| IdError::InvalidFormat)?;
    let mut buffer = Uuid::encode_buffer();
    if id.hyphenated().encode_lower(&mut buffer) != input {
        return Err(IdError::InvalidFormat);
    }
    Ok(id)
}

impl RootId {
    pub fn parse(input: &str) -> Result<Self, IdError> {
        parse_uuid(input).map(Self)
    }
}

impl fmt::Display for RootId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.hyphenated().fmt(f)
    }
}

impl InstanceId {
    pub fn parse(input: &str) -> Result<Self, IdError> {
        parse_uuid(input).map(Self)
    }
}

impl fmt::Display for InstanceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.hyphenated().fmt(f)
    }
}

#[cfg(test)]
pub(crate) const RAW_CID: &str = "bafkreiaaaebagbafaydqqcikbmga2dqpcaireeyuculbogazdinryhi6ae";
#[cfg(test)]
pub(crate) const DAG_PB_CID: &str = "bafybeiaaaebagbafaydqqcikbmga2dqpcaireeyuculbogazdinryhi6ai";
#[cfg(test)]
pub(crate) const DAG_CBOR_CID: &str = "bafyreiaaaebagbafaydqqcikbmga2dqpcaireeyuculbogazdinryhi6am";

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{BTreeSet, HashSet};

    #[test]
    fn canonical_cids_round_trip_and_compare_by_text() {
        let vectors = [RAW_CID, DAG_PB_CID, DAG_CBOR_CID];
        let mut ordered = BTreeSet::new();
        let mut hashed = HashSet::new();
        for input in vectors.into_iter().rev() {
            let cid = Cid::parse(input).unwrap();
            assert_eq!(cid.as_str(), input);
            assert_eq!(cid.to_string(), input);
            ordered.insert(cid.clone());
            hashed.insert(cid);
            assert!(hashed.contains(&input.parse::<Cid>().unwrap()));
        }
        assert_eq!(ordered.iter().map(Cid::as_str).collect::<Vec<_>>(), vectors);
        assert_eq!(hashed.len(), 3);
    }

    #[test]
    fn rejects_noncanonical_or_unsupported_cids() {
        use CidError::*;
        let body = &RAW_CID[1..];
        for input in [
            "QmYwAPJzv5CZsnAzt8auVZRn1sVjY4o7PQa1WbhiTPR7o8".to_owned(),
            format!("z{body}"),
            format!("f{body}"),
            RAW_CID.to_ascii_uppercase(),
            format!("b{}", body.to_ascii_uppercase()),
            format!("{}=", &RAW_CID[..58]),
            RAW_CID[..58].to_owned(),
            format!("{RAW_CID}a"),
            "bajkreiaaaebagbafaydqqcikbmga2dqpcaireeyuculbogazdinryhi6ba".to_owned(),
        ] {
            assert_eq!(Cid::parse(&input), Err(InvalidFormat), "{input}");
        }
        for (input, error) in [
            (
                "baeareiaaaebagbafaydqqcikbmga2dqpcaireeyuculbogazdinryhi6aq",
                UnsupportedCodec,
            ),
            (
                "bafzbeiaaaebagbafaydqqcikbmga2dqpcaireeyuculbogazdinryhi6au",
                UnsupportedCodec,
            ),
            (
                "bafkrgiaaaebagbafaydqqcikbmga2dqpcaireeyuculbogazdinryhi6ay",
                InvalidMultihash,
            ),
            (
                "bafkrehyaaebagbafaydqqcikbmga2dqpcaireeyuculbogazdinryhi6a4",
                InvalidMultihash,
            ),
            (
                "bafkreiaaaebagbafaydqqcikbmga2dqpcaireeyuculbogazdinryhi6af",
                NonCanonical,
            ),
        ] {
            assert_eq!(Cid::parse(input), Err(error), "{input}");
        }
    }

    #[test]
    fn both_ids_preserve_opaque_uuid_values() {
        for input in [
            "12345678-9abc-4def-8123-456789abcdef",
            "00000000-0000-0000-0000-000000000000",
            "ffffffff-ffff-ffff-ffff-ffffffffffff",
        ] {
            let uuid = Uuid::try_parse(input).unwrap();
            let root = RootId::parse(input).unwrap();
            let instance = InstanceId::parse(input).unwrap();
            assert_eq!(root, RootId(uuid));
            assert_eq!(instance, InstanceId(uuid));
            assert_eq!(root.to_string(), input);
            assert_eq!(instance.to_string(), input);
        }
        assert!(RootId(Uuid::nil()) < RootId(Uuid::max()));
    }

    #[test]
    fn both_ids_reject_alternate_uuid_spellings() {
        for input in [
            "12345678-9ABC-4DEF-8123-456789ABCDEF",
            "123456789abc4def8123456789abcdef",
            "{12345678-9abc-4def-8123-456789abcdef}",
            "",
            "12345678-9abc-4def-8123-456789abcde",
            "12345678-9abc-4def-8123-456789abcdeg",
        ] {
            assert_eq!(RootId::parse(input), Err(IdError::InvalidFormat));
            assert_eq!(InstanceId::parse(input), Err(IdError::InvalidFormat));
        }
    }
}
