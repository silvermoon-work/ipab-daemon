use crate::{path::validate_segment, BundleRelativePath, Cid, ContentPath, PathError, RootId};

/// The five fields of a basic `.bundle.yaml` manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Manifest {
    pub entry: BundleRelativePath,
    pub r#type: BundleRelativePath,
    pub title: Option<String>,
    pub description: Option<String>,
    pub preview: Option<BundleRelativePath>,
}

/// A target addressed by a mutable root or immutable CID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Target {
    Root { root_id: RootId, path: ContentPath },
    Cid { cid: Cid, path: ContentPath },
}

impl Target {
    /// Address the CID itself rather than a descendant.
    pub fn from_cid(cid: Cid) -> Self {
        Self::Cid {
            cid,
            path: ContentPath::root(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeKind {
    File,
    Directory,
    Bundle,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BundleInfo {
    pub manifest: Manifest,
    pub tid: Cid,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NodeDetails {
    File { size_bytes: u64 },
    Directory,
    Bundle(BundleInfo),
}

impl NodeDetails {
    pub fn kind(&self) -> NodeKind {
        match self {
            Self::File { .. } => NodeKind::File,
            Self::Directory => NodeKind::Directory,
            Self::Bundle(_) => NodeKind::Bundle,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeInfo {
    /// The snapshot HEAD of the starting root, or the starting CID.
    pub origin_cid: Cid,
    /// The CID of the addressed node.
    pub cid: Cid,
    pub details: NodeDetails,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirEntry {
    pub name: String,
    pub cid: Cid,
    pub kind: NodeKind,
    /// Present only for ordinary files, including empty files.
    pub size_bytes: Option<u64>,
}

impl DirEntry {
    /// Project a node into a listing entry using a single canonical content name.
    pub fn from_node(name: &str, node: &NodeInfo) -> Result<Self, PathError> {
        validate_segment(name, false, true)?;
        Ok(Self {
            name: name.to_owned(),
            cid: node.cid.clone(),
            kind: node.details.kind(),
            size_bytes: match node.details {
                NodeDetails::File { size_bytes } => Some(size_bytes),
                NodeDetails::Directory | NodeDetails::Bundle(_) => None,
            },
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteCondition {
    Overwrite,
    MustNotExist,
    MustMatch(Cid),
}

/// One change in an ordered, atomic batch against a single root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Change {
    Set {
        path: ContentPath,
        cid: Cid,
        condition: WriteCondition,
    },
    Mkdir {
        path: ContentPath,
    },
    Delete {
        path: ContentPath,
        ignore_missing: bool,
    },
    Copy {
        from: ContentPath,
        to: ContentPath,
        condition: WriteCondition,
    },
    Move {
        from: ContentPath,
        to: ContentPath,
        condition: WriteCondition,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::id::{DAG_CBOR_CID, DAG_PB_CID, RAW_CID};

    fn minimal_manifest() -> Manifest {
        Manifest {
            entry: BundleRelativePath::parse("index.js").unwrap(),
            r#type: BundleRelativePath::parse("types/app.yaml").unwrap(),
            title: None,
            description: None,
            preview: None,
        }
    }

    #[test]
    fn bundle_info_preserves_required_and_optional_manifest_fields() {
        let minimal = minimal_manifest();
        let full = Manifest {
            title: Some("A bundle".into()),
            description: Some("A description".into()),
            preview: Some(BundleRelativePath::parse("preview.png").unwrap()),
            ..minimal.clone()
        };
        assert_ne!(minimal, full);
        for manifest in [minimal, full] {
            let tid = Cid::parse(DAG_CBOR_CID).unwrap();
            let info = BundleInfo {
                manifest: manifest.clone(),
                tid: tid.clone(),
            };
            assert_eq!(info.manifest, manifest);
            assert_eq!(info.tid, tid);
        }
    }

    #[test]
    fn addressing_distinguishes_roots_subpaths_and_the_cid_itself() {
        let path = ContentPath::parse("/child").unwrap();
        let root_id = RootId::parse("00000000-0000-0000-0000-000000000001").unwrap();
        let cid = Cid::parse(DAG_PB_CID).unwrap();
        let root = Target::Root {
            root_id,
            path: path.clone(),
        };
        let subpath = Target::Cid {
            cid: cid.clone(),
            path,
        };
        let direct = Target::from_cid(cid.clone());
        assert_ne!(root, subpath);
        assert_ne!(subpath, direct);
        assert_eq!(
            direct,
            Target::Cid {
                cid,
                path: ContentPath::root()
            }
        );
    }

    #[test]
    fn projections_have_exclusive_kinds_and_sizes() {
        let origin_cid = Cid::parse(DAG_PB_CID).unwrap();
        let cid = Cid::parse(RAW_CID).unwrap();
        let bundle = BundleInfo {
            manifest: minimal_manifest(),
            tid: Cid::parse(DAG_CBOR_CID).unwrap(),
        };
        for (details, kind, size_bytes) in [
            (
                NodeDetails::File { size_bytes: 42 },
                NodeKind::File,
                Some(42),
            ),
            (NodeDetails::File { size_bytes: 0 }, NodeKind::File, Some(0)),
            (NodeDetails::Directory, NodeKind::Directory, None),
            (NodeDetails::Bundle(bundle), NodeKind::Bundle, None),
        ] {
            assert_eq!(details.kind(), kind);
            let node = NodeInfo {
                origin_cid: origin_cid.clone(),
                cid: cid.clone(),
                details,
            };
            assert_ne!(node.origin_cid, node.cid);
            assert_eq!(
                DirEntry::from_node("child", &node),
                Ok(DirEntry {
                    name: "child".into(),
                    cid: cid.clone(),
                    kind,
                    size_bytes,
                })
            );
            assert_eq!(
                DirEntry::from_node("a/b", &node),
                Err(PathError::ForbiddenCharacter)
            );
            assert_eq!(
                DirEntry::from_node("..", &node),
                Err(PathError::InvalidSegment)
            );
            assert_eq!(
                DirEntry::from_node("e\u{0301}", &node),
                Err(PathError::NonNfc)
            );
        }
    }

    #[test]
    fn changes_distinguish_write_conditions_and_delete_policies() {
        let from = ContentPath::parse("/source").unwrap();
        let to = ContentPath::parse("/destination").unwrap();
        let cid = Cid::parse(RAW_CID).unwrap();
        let expected = WriteCondition::MustMatch(cid.clone());
        let set = |condition| Change::Set {
            path: to.clone(),
            cid: cid.clone(),
            condition,
        };
        let changes = [
            set(WriteCondition::Overwrite),
            set(WriteCondition::MustNotExist),
            set(expected.clone()),
            Change::Mkdir { path: to.clone() },
            Change::Delete {
                path: to.clone(),
                ignore_missing: false,
            },
            Change::Delete {
                path: to.clone(),
                ignore_missing: true,
            },
            Change::Copy {
                from: from.clone(),
                to: to.clone(),
                condition: expected.clone(),
            },
            Change::Move {
                from,
                to: to.clone(),
                condition: expected,
            },
        ];
        assert_eq!(changes[2], set(WriteCondition::MustMatch(cid.clone())));
        assert_ne!(
            changes[2],
            set(WriteCondition::MustMatch(Cid::parse(DAG_PB_CID).unwrap()))
        );
        for (index, change) in changes.iter().enumerate() {
            assert!(!changes[..index].contains(change));
        }
    }
}
