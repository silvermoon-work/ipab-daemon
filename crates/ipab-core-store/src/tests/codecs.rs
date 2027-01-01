use std::{
    collections::{BTreeMap, HashSet},
    fs,
    io::{self, Write},
    process::Command,
    thread,
};

use ipab_core_types::{ByteRange, NodeDetails};

use crate::{
    blockstore::{
        cid_from_bytes, cid_to_bytes, compute_cid, Block, CODEC_DAG_PB, CODEC_RAW, MAX_BLOCK_BYTES,
    },
    bundle::{parse_and_encode_bundle_type, parse_bundle_manifest},
    car::{encode_car_v1_header, read_car_v1_header, read_car_v1_next_block},
    unixfs::{
        dir::{encode_directory, DirEntryInput, DirectoryLayout},
        file::{build_file_parent_node, FileChildMeta},
        proto::{decode_pb_node_strict, encode_pb_node, encode_varint, PbNode},
        validate::validate_graph,
        CHUNK_SIZE, HAMT_SPLIT_THRESHOLD_BYTES, MAX_GRAPH_DEPTH,
    },
};

use super::*;

#[test]
fn lock_child() {
    let Some(dir) = std::env::var_os("IPAB_CORE_STORE_LOCK_TEST_DIR") else {
        return;
    };
    let dir = PathBuf::from(dir);
    assert!(matches!(ContentStore::open(StoreConfig::new(dir.clone())),
        Err(StoreError::AlreadyOpen(path)) if path == dir.canonicalize().unwrap()));
}

fn assert_locked(dir: &Path) {
    assert!(matches!(ContentStore::open(StoreConfig::new(dir.into())),
        Err(StoreError::AlreadyOpen(path)) if path == dir.canonicalize().unwrap()));
    let output = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "tests::codecs::lock_child", "--nocapture"])
        .env("IPAB_CORE_STORE_LOCK_TEST_DIR", dir)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
}

#[cfg(windows)]
fn directory_alias(src: &Path, alias: &Path) {
    use std::os::windows::process::CommandExt;
    let output = Command::new("cmd.exe")
        .args(["/d", "/c"])
        .raw_arg(format!(
            "mklink /J \"{}\" \"{}\"",
            alias.display(),
            src.display()
        ))
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "mklink did not create junction: {} {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[cfg(unix)]
fn directory_alias(src: &Path, alias: &Path) {
    std::os::unix::fs::symlink(src, alias).unwrap();
}

#[test]
fn t_lock_01_os_exclusion_and_internal_alias_rejection() {
    let (dir, store) = fresh();
    assert_locked(dir.path());
    let alt = tempfile::tempdir().unwrap();
    let alias = alt.path().join("alias");
    directory_alias(dir.path(), &alias);
    assert_locked(&alias);
    #[cfg(windows)]
    fs::remove_dir(&alias).unwrap();
    #[cfg(unix)]
    fs::remove_file(&alias).unwrap();
    drop(store);
    let _store = ContentStore::open(StoreConfig::new(dir.path().into())).unwrap();
    let foreign = dir.path().join("blocks");
    let redirection = alt.path().join("blocks");
    directory_alias(&foreign, &redirection);
    assert!(matches!(
        ContentStore::open(StoreConfig::new(alt.path().into())),
        Err(StoreError::StorageFailure(_))
    ));
    #[cfg(windows)]
    fs::remove_dir(&redirection).unwrap();
}

#[test]
fn t_lock_02_derived_objects_keep_the_os_lock_and_pin() {
    for kind in 0..3 {
        let dir = tempfile::tempdir().unwrap();
        let clock = Arc::default();
        let open = || ContentStore::open(config(dir.path(), &clock, 0, 0)).unwrap();
        let store = open();
        let cid = store.put_raw_block(b"pinned").unwrap();
        let root = store.create_root(None).unwrap().0;
        let head = apply(&store, root.root_id, &[set("/child", &cid)])
            .head_cid()
            .clone();
        let parent = capture(&store, &head);
        let mut reader = (kind == 0).then(|| {
            parent
                .child("child")
                .unwrap()
                .unwrap()
                .open_file_reader(None)
                .unwrap()
        });
        let child = (kind == 1).then(|| parent.child("child").unwrap().unwrap());
        let mut links = (kind == 2).then(|| parent.raw_dir_links().unwrap());
        drop(parent);
        store.delete_root(root.root_id).unwrap();
        sweep(&store);
        assert!(present(&store, &cid));
        drop(store);
        assert_locked(dir.path());
        if let Some(reader) = &mut reader {
            let mut actual = String::new();
            reader.read_to_string(&mut actual).unwrap();
            assert_eq!(actual, "pinned");
        }
        if let Some(child) = &child {
            assert_eq!(child.read_file_bounded(6).unwrap(), b"pinned");
        }
        if let Some(links) = &mut links {
            assert_eq!(links.next().unwrap().unwrap().cid, cid);
            assert!(links.next().is_none());
        }
        drop((reader, child, links));
        let store = open();
        sweep(&store);
        assert!(!present(&store, &cid));
    }
}

struct Short<R>(R, usize);

impl<R: Read> Read for Short<R> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let size = out.len().min(self.1);
        self.0.read(&mut out[..size])
    }
}

#[test]
fn t_ufs_01_balanced_chunking_is_independent_of_read_boundaries() {
    let (_dir, store) = fresh();
    for (len, known) in [
        (
            0,
            "bafkreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku",
        ),
        (
            1,
            "bafkreidogqfzz75tpkmjzjke425xqcrmpcib2p5tg44hnbirumdbpl5adu",
        ),
        (
            CHUNK_SIZE + 1,
            "bafybeiexg2oqkfnj56l7fcmawswqbijt5shq4b5rg6a546uwpkqqzwjioi",
        ),
    ] {
        let data: Vec<_> = (0..len).map(|i| (i % 251) as u8).collect();
        let a = store.upload_file(data.as_slice()).unwrap();
        let b = store.upload_file(Short(data.as_slice(), 1)).unwrap();
        assert_eq!(a, b);
        assert!(parse_and_encode_bundle_type(
            b"contentType: 'text/plain; name=\"a;b\\\"c\"; charset=utf-8'"
        )
        .is_ok());
        assert_eq!(a.cid.as_str(), known);
        assert_eq!(a.size_bytes, len as u64);
        assert_eq!(
            capture(&store, &a.cid).read_file_bounded(len).unwrap(),
            data
        );
    }
    let size = CHUNK_SIZE * 175;
    let data: Vec<_> = (0..size).map(|i| (i % 251) as u8).collect();
    let multi = store.upload_file(Short(data.as_slice(), 9011)).unwrap();
    assert_eq!(
        multi.cid.as_str(),
        "bafybeie73j3heycdgkdsehpoe6cxh2y3iywtf6djpi3dzqrywevvjmazny"
    );
    let view = capture(&store, &multi.cid);
    let mut reader = view
        .open_file_reader(Some(ByteRange::Inclusive {
            start: (CHUNK_SIZE * 174 - 4) as u64,
            end_inclusive: (CHUNK_SIZE * 174 + 3) as u64,
        }))
        .unwrap();
    let mut out = Vec::new();
    reader.read_to_end(&mut out).unwrap();
    assert_eq!(out, data[CHUNK_SIZE * 174 - 4..CHUNK_SIZE * 174 + 4]);
    let repeated = vec![111; CHUNK_SIZE * 2];
    let a = store.upload_file(repeated.as_slice()).unwrap();
    assert_eq!(
        capture(&store, &a.cid)
            .read_file_bounded(repeated.len())
            .unwrap(),
        repeated
    );
    assert!(matches!(
        store.put_raw_block(&vec![0; MAX_BLOCK_BYTES + 1]),
        Err(StoreError::SizeLimitExceeded {
            max_bytes: MAX_BLOCK_BYTES
        })
    ));
}

pub(super) fn archive(root: &Cid, blocks: &[(Cid, Vec<u8>)]) -> Vec<u8> {
    let header = encode_car_v1_header(root).unwrap();
    let mut out = Vec::new();
    encode_varint(header.len() as u64, &mut out);
    out.extend(header);
    for (cid, bytes) in blocks {
        let cid = cid_to_bytes(cid);
        encode_varint((cid.len() + bytes.len()) as u64, &mut out);
        out.extend(cid);
        out.extend(bytes);
    }
    out
}

fn archive_blocks(bytes: &[u8]) -> (Cid, Vec<(Cid, Vec<u8>)>) {
    let mut input = bytes;
    let root = read_car_v1_header(&mut input).unwrap();
    let mut blocks = Vec::new();
    while let Some(Block { cid, data }) = read_car_v1_next_block(&mut input).unwrap() {
        blocks.push((cid, data));
    }
    (root, blocks)
}

#[test]
fn t_car_01_validations_and_deterministic_deduplicated_transfer() {
    let (_dir, source) = fresh();
    let (_other, dest) = fresh();
    let data = vec![71; CHUNK_SIZE * 2];
    let cid = source.upload_file(data.as_slice()).unwrap().cid;
    let root = source.create_root(None).unwrap().0;
    let outcome = apply(
        &source,
        root.root_id,
        &[set("/dir/file", &cid), set("/same", &cid)],
    );
    let view = capture(&source, outcome.head_cid());
    let mut bytes = Vec::new();
    let meta = view.export_car(&mut bytes).unwrap();
    let (root, mut blocks) = archive_blocks(&bytes);
    assert_eq!(root, meta.root_cid);
    assert_eq!(meta.block_count, 4);
    assert_eq!(meta.size_bytes, bytes.len() as u64);
    assert_eq!(
        blocks.iter().map(|(c, _)| c).collect::<HashSet<_>>().len(),
        blocks.len()
    );
    let mut check = Vec::new();
    view.export_car(&mut check).unwrap();
    assert_eq!(check, bytes);
    blocks.reverse();
    blocks.push(blocks[0].clone());
    let shuffled = archive(&root, &blocks);
    let imported = dest.import_car(Short(shuffled.as_slice(), 17)).unwrap();
    assert_eq!(imported.root_cid, root);
    assert_eq!(imported.block_count, meta.block_count);
    assert_eq!(imported.size_bytes, shuffled.len() as u64);
    assert_eq!(contents(&capture(&dest, &root), "same"), data);
    let omitted = blocks.remove(0);
    blocks.pop();
    let omitted = omitted.0;
    assert!(present(&dest, &omitted));
    assert!(
        matches!(dest.import_car(archive(&root, &blocks).as_slice()),
        Err(StoreError::IncompleteGraph { missing_cids }) if missing_cids == [omitted])
    );
    let frames = archive_blocks(&bytes).1;
    let node = &frames[0];
    let mut missing: Vec<_> = decode_pb_node_strict(&node.1)
        .unwrap()
        .links
        .iter()
        .map(|link| cid_from_bytes(&link.hash).unwrap())
        .collect();
    missing.sort();
    assert_eq!(missing.len(), 2);
    assert!(missing.iter().all(|cid| present(&dest, cid)));
    assert!(
        matches!(dest.import_car(archive(&root, std::slice::from_ref(node)).as_slice()),
        Err(StoreError::IncompleteGraph { missing_cids }) if missing_cids == missing)
    );
    let mut foreign = archive_blocks(&bytes).1;
    foreign.push((
        compute_cid(CODEC_RAW, b"unreachable"),
        b"unreachable".to_vec(),
    ));
    assert!(matches!(
        dest.import_car(archive(&root, &foreign).as_slice()),
        Err(StoreError::InvalidGraph(_))
    ));
    let mut corrupted = bytes.clone();
    *corrupted.last_mut().unwrap() ^= 1;
    assert!(matches!(
        dest.import_car(corrupted.as_slice()),
        Err(StoreError::DigestMismatch { .. })
    ));
    assert!(matches!(
        dest.import_car(&bytes[..bytes.len() - 1]),
        Err(StoreError::InvalidGraph(_))
    ));
    let mut trailing = bytes;
    trailing.push(0);
    assert!(matches!(
        dest.import_car(trailing.as_slice()),
        Err(StoreError::InvalidGraph(_))
    ));
    assert!(matches!(
        dest.import_car([0x81, 0x20].as_slice()),
        Err(StoreError::InvalidGraph(_))
    ));
    let binary = cid::Cid::try_from(root.as_str()).unwrap();
    use ipld_core::ipld::Ipld;
    for (version, links) in [
        (2, vec![Ipld::Link(binary)]),
        (1, vec![Ipld::Link(binary); 2]),
    ] {
        let header = serde_ipld_dagcbor::to_vec(&Ipld::Map(BTreeMap::from([
            ("version".into(), Ipld::Integer(version)),
            ("roots".into(), Ipld::List(links)),
        ])))
        .unwrap();
        let mut bad = Vec::new();
        encode_varint(header.len() as u64, &mut bad);
        bad.extend(header);
        assert!(matches!(
            dest.import_car(bad.as_slice()),
            Err(StoreError::InvalidGraph(_))
        ));
    }
    struct BadWriter;
    impl Write for BadWriter {
        fn write(&mut self, _: &[u8]) -> io::Result<usize> {
            Err(io::Error::other("closed output"))
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    assert!(
        matches!(view.export_car(BadWriter), Err(StoreError::StorageFailure(s)) if s.contains("closed output"))
    );
}

#[test]
fn t_view_01_hamt_known_answers_incremental_iteration_and_flat_fallback() {
    let (_dir, store) = fresh();
    let raw = store.put_raw_block(&[0]).unwrap();
    let (file, file_bytes, meta) = build_file_parent_node(&[FileChildMeta {
        cid: raw.clone(),
        logical_size: 1,
        tsize: 1,
    }])
    .unwrap();
    let entries = |length: usize| -> Vec<_> {
        (0..5461)
            .map(|i| DirEntryInput {
                name: if i == 5460 {
                    format!("{i:04}{}", "x".repeat(length))
                } else {
                    format!("{i:04}")
                },
                cid: file.clone(),
                tsize: meta.tsize,
            })
            .collect()
    };
    let flat_entries = entries(12);
    let hamt_entries = entries(13);
    let flat = encode_directory(&flat_entries).unwrap();
    assert_eq!(flat.flat_block_bytes, HAMT_SPLIT_THRESHOLD_BYTES);
    assert_eq!(flat.layout, DirectoryLayout::Directory);
    assert_eq!(
        flat.root_cid.as_str(),
        "bafybeibupoubigv3zirxfjh73elrti5oxvqimb7wh2ipq7f7lu76oppxpq"
    );
    let hamt = encode_directory(&hamt_entries).unwrap();
    assert_eq!(hamt.flat_block_bytes, HAMT_SPLIT_THRESHOLD_BYTES + 1);
    assert_eq!(hamt.layout, DirectoryLayout::HamtShard);
    assert_eq!(
        hamt.root_cid.as_str(),
        "bafybeia7dq442pmotw7tq4fpw3yhyhkpu6keydrcsnhlsduwmcgzvuhkx4"
    );
    let mut blocks: Vec<_> = hamt.blocks.into_iter().collect();
    blocks.push((file.clone(), file_bytes));
    blocks.push((raw, vec![0]));
    let car = archive(&hamt.root_cid, &blocks);
    let imported = store.import_car(car.as_slice()).unwrap();
    let root = store.create_root(Some(&imported.root_cid)).unwrap().0;
    let view = store.capture(&root_target(root.root_id, "/")).unwrap();
    assert_eq!(view.origin_cid(), &root.head_cid);
    assert_eq!(view.inspect().unwrap().details, NodeDetails::Directory);
    let pb = decode_pb_node_strict(&hamt.root_bytes).unwrap();
    let later = pb
        .links
        .iter()
        .rev()
        .find(|l| l.name.as_ref().unwrap().len() == 2)
        .unwrap();
    let late = store
        .inner
        .blocks_dir
        .join(cid_from_bytes(&later.hash).unwrap().as_str());
    let valid = fs::read(&late).unwrap();
    fs::write(&late, b"later shard corruption").unwrap();
    let mut lazy = view.raw_dir_links().unwrap();
    let first = lazy.next().unwrap().unwrap();
    assert_eq!(first.name.len(), 4);
    assert_eq!(first.cid, file);
    fs::write(&late, valid).unwrap();
    thread::scope(|s| {
        s.spawn(|| {
            apply(
                &store,
                root.root_id,
                &[
                    Change::Delete {
                        path: path(&format!("/{}", hamt_entries[5460].name)),
                        ignore_missing: false,
                    },
                    set(&format!("/{}", flat_entries[5460].name), &file),
                ],
            );
            sweep(&store);
        })
        .join()
        .unwrap();
    });
    let links = std::iter::once(first)
        .chain(lazy.map(Result::unwrap))
        .map(|link| link.name)
        .collect::<HashSet<_>>();
    assert_eq!(links, hamt_entries.into_iter().map(|e| e.name).collect());
    assert_eq!(view.cid(), &imported.root_cid);
    assert_eq!(
        store.get_root(root.root_id).unwrap().head_cid,
        flat.root_cid
    );
    assert!(view.child("missing").unwrap().is_none());
    assert_eq!(
        view.child("0012").unwrap().unwrap().origin_cid(),
        &root.head_cid
    );
    let page = view
        .list(DirListOptions {
            offset: 5459,
            limit: NonZeroUsize::MIN,
        })
        .unwrap();
    assert_eq!(page.entries.len(), 1);
    assert_eq!(page.next_offset, Some(5460));
    let last = view
        .list(DirListOptions {
            offset: 5460,
            limit: NonZeroUsize::MIN,
        })
        .unwrap();
    assert_eq!(last.entries.len(), 1);
    assert_ne!(page.entries[0], last.entries[0]);
    assert_eq!(last.next_offset, None);
    let (_other, dest) = fresh();
    let mut exported = Vec::new();
    view.export_car(&mut exported).unwrap();
    assert_eq!(
        dest.import_car(exported.as_slice()).unwrap().root_cid,
        root.head_cid
    );
}

#[test]
fn t_ufs_01_directory_order_invalid_protobuf_and_depth() {
    let (_dir, store) = fresh();
    let root = store.create_root(None).unwrap().0;
    assert_eq!(
        root.head_cid.as_str(),
        "bafybeiczsscdsbs7ffqz55asqdf3smv6klcw3gofszvwlyarci47bgf354"
    );
    let cid = store.put_raw_block(b"name").unwrap();
    let outcome = apply(
        &store,
        root.root_id,
        &[
            set("/\u{1f600}", &cid),
            set("/\u{e9}", &cid),
            set("/z", &cid),
            set("/a", &cid),
        ],
    );
    let names: Vec<_> = capture(&store, outcome.head_cid())
        .raw_dir_links()
        .unwrap()
        .map(|l| l.unwrap().name)
        .collect();
    assert_eq!(names, ["a", "z", "\u{e9}", "\u{1f600}"]);
    let probe = store
        .probe(&[cid.clone(), compute_cid(CODEC_RAW, b"absent"), cid.clone()])
        .unwrap();
    assert_eq!(
        probe.iter().map(|p| p.present).collect::<Vec<_>>(),
        [true, false, true]
    );
    assert_eq!(probe[0], probe[2]);
    let malformed = vec![0x00];
    let malformed_cid = compute_cid(CODEC_DAG_PB, &malformed);
    assert!(matches!(
        store.import_car(archive(&malformed_cid, &[(malformed_cid.clone(), malformed)]).as_slice()),
        Err(StoreError::InvalidGraph(_))
    ));
    let mut blocks = BTreeMap::from([(cid.clone(), b"name".to_vec())]);
    let mut child = cid;
    let mut tsize = 4;
    for i in 0..=MAX_GRAPH_DEPTH {
        let encoded = encode_directory(&[DirEntryInput {
            name: "x".into(),
            cid: child,
            tsize,
        }])
        .unwrap();
        child = encoded.root_cid;
        tsize = encoded.tsize;
        blocks.extend(encoded.blocks);
        if i + 1 == MAX_GRAPH_DEPTH {
            assert!(validate_graph(&child, |c| Ok(blocks.get(c).cloned())).is_ok());
        }
    }
    assert!(
        matches!(validate_graph(&child, |c| Ok(blocks.get(c).cloned())), Err(StoreError::InvalidGraph(s)) if s.contains("depth"))
    );
    let root = capture(&store, outcome.head_cid());
    let mut pb = decode_pb_node_strict(&store.inner.read(root.cid()).unwrap()).unwrap();
    pb.links.insert(0, pb.links[0].clone());
    let invalid = encode_pb_node(&PbNode {
        links: pb.links,
        data: pb.data,
    })
    .unwrap();
    let invalid_cid = compute_cid(CODEC_DAG_PB, &invalid);
    assert!(matches!(
        validate_graph(&invalid_cid, |c| {
            Ok(if c == &invalid_cid {
                Some(invalid.clone())
            } else {
                blocks.get(c).cloned()
            })
        }),
        Err(StoreError::InvalidGraph(_))
    ));
}

#[test]
fn t_range_01_resolves_boundaries_and_does_not_scan_prior_blocks() {
    let (_dir, store) = fresh();
    let head = vec![2; CHUNK_SIZE];
    let data = [head.as_slice(), b"abcdef"].concat();
    let a = store.upload_file(data.as_slice()).unwrap();
    let node = capture(&store, &a.cid);
    assert!(matches!(
        node.read_file_bounded(CHUNK_SIZE),
        Err(StoreError::SizeLimitExceeded {
            max_bytes: CHUNK_SIZE
        })
    ));
    let run = |range, offset: usize, expected: &[u8]| {
        let mut reader = node.open_file_reader(range).unwrap();
        assert_eq!(reader.metadata().offset, offset as u64);
        assert_eq!(reader.metadata().length, expected.len() as u64);
        let mut got = Vec::new();
        reader.read_to_end(&mut got).unwrap();
        assert_eq!(got, expected);
    };
    run(None, 0, &data);
    run(
        Some(ByteRange::Inclusive {
            start: CHUNK_SIZE as u64 - 2,
            end_inclusive: CHUNK_SIZE as u64 + 2,
        }),
        CHUNK_SIZE - 2,
        &data[CHUNK_SIZE - 2..CHUNK_SIZE + 3],
    );
    run(Some(ByteRange::Suffix { length: u64::MAX }), 0, &data);
    for bad in [
        ByteRange::From {
            start: data.len() as u64,
        },
        ByteRange::Inclusive {
            start: 9,
            end_inclusive: 8,
        },
        ByteRange::Suffix { length: 0 },
    ] {
        assert!(matches!(
            node.open_file_reader(Some(bad)),
            Err(StoreError::InvalidByteRange)
        ));
    }
    let first = store
        .inner
        .blocks_dir
        .join(compute_cid(CODEC_RAW, &head).as_str());
    fs::write(&first, b"unreadable first block").unwrap();
    run(
        Some(ByteRange::From {
            start: CHUNK_SIZE as u64,
        }),
        CHUNK_SIZE,
        b"abcdef",
    );
    run(
        Some(ByteRange::Inclusive {
            start: CHUNK_SIZE as u64 + 2,
            end_inclusive: u64::MAX,
        }),
        CHUNK_SIZE + 2,
        b"cdef",
    );
    run(
        Some(ByteRange::Suffix { length: 3 }),
        CHUNK_SIZE + 3,
        b"def",
    );
    let empty = store.upload_file(io::empty()).unwrap().cid;
    let view = capture(&store, &empty);
    assert!(view.read_file_bounded(0).unwrap().is_empty());
    assert!(matches!(
        view.open_file_reader(Some(ByteRange::From { start: 0 })),
        Err(StoreError::InvalidByteRange)
    ));
}

#[test]
fn t_bnd_01_five_field_manifest_hashes_only_type_and_rejects_extensions() {
    let (_dir, store) = fresh();
    let root = store.create_root(None).unwrap().0;
    let file = store.put_raw_block(b"file").unwrap();
    let ty = store
        .put_raw_block(b"contentType: application/json")
        .unwrap();
    let minimal = store
        .put_raw_block(b"entry: ui/index.html\ntype: type.yaml")
        .unwrap();
    let verbose = store.put_raw_block(
        b"# comment\npreview: preview.png\ntitle: A title\ndescription: A description\ntype: type.yaml\nentry: ui/index.html").unwrap();
    let install = |cid: &Cid| {
        apply(
            &store,
            root.root_id,
            &[
                set("/.bundle.yaml", cid),
                set("/ui/index.html", &file),
                set("/type.yaml", &ty),
                set("/preview.png", &file),
            ],
        )
    };
    assert_eq!(
        capture(&store, &root.head_cid).inspect().unwrap().details,
        NodeDetails::Directory
    );
    for (cid, title) in [(minimal, None), (verbose, Some("A title"))] {
        let outcome = install(&cid);
        let view = capture(&store, outcome.head_cid());
        let NodeDetails::Bundle(info) = view.inspect().unwrap().details else {
            panic!("expected bundle");
        };
        assert_eq!(info.manifest.title.as_deref(), title);
        assert_eq!(
            info.tid.as_str(),
            "bafyreih6dqouekbhhaxm6vzlueav7k3dw37mxjmhsybbn5qzgv37mq57am"
        );
        assert_eq!(
            view.raw_dir_links().unwrap().next().unwrap().unwrap().name,
            ".bundle.yaml"
        );
    }
    let a = parse_and_encode_bundle_type(
        b"contentType: application/json\nschema: {type: string, minLength: 1}",
    )
    .unwrap();
    let b = parse_and_encode_bundle_type(
        b"# x\nschema: {minLength: 1, type: string}\ncontentType: application/json",
    )
    .unwrap();
    assert_eq!(a, b);
    for manifest in [
        "entry: ui/index.html\ntype: type.yaml\nversion: 0",
        "entry: ui/index.html\ntype: type.yaml\nsignatures: signatures.json",
        "entry: ui/index.html\ntype: type.yaml\npreview: missing.png",
        "entry: ui/index.html\ntype: missing.yaml",
        "entry: missing\ntype: type.yaml",
        "entry: ui/index.html\ntype: type.yaml\ntitle: null",
        "entry: &an ui/index.html\ntype: type.yaml",
        "entry: ui/index.html\ntype: type.yaml\n---\n{}",
        "entry: ui/index.html\ntype: type.yaml\ntype: duplicate",
        "entry: ui/index.html\ntype: type.yaml\ntrue: string",
        "entry: ui/index.html\ntype: type.yaml\ntitle: !custom string",
        "entry: ui/index.html\ntype: type.yaml\ntitle: .inf",
    ] {
        let raw = store.put_raw_block(manifest.as_bytes()).unwrap();
        let outcome = install(&raw);
        assert!(
            matches!(
                capture(&store, outcome.head_cid()).inspect(),
                Err(StoreError::InvalidBundle(_))
            ),
            "{manifest}"
        );
    }
    assert!(matches!(
        parse_bundle_manifest(&vec![b'X'; 64 * 1024 + 1]),
        Err(StoreError::InvalidBundle(_))
    ));
    for doc in [
        "contentType: application/json\nschema: {<<: {type: string}}".to_owned(),
        "contentType: application/json\nschema: {type: &a string, title: *a}".to_owned(),
        "contentType: application/json\nschema: null".to_owned(),
        "contentType: application/json\nschema: {maximum: .NaN}".to_owned(),
        "contentType: 'text/plain; name=\"a\"oops'".to_owned(),
        "contentType: application/json\nschema: {x: ".to_owned()
            + &"[".repeat(66)
            + &"]".repeat(66)
            + "}",
        "contentType: application/json\nschema: {enum: [".to_owned()
            + &"0,".repeat(100_001)
            + "0]}",
        "#".repeat(1024 * 1024 + 1),
    ] {
        assert!(matches!(
            parse_and_encode_bundle_type(doc.as_bytes()),
            Err(StoreError::InvalidBundle(_))
        ));
    }
}
