use std::collections::BTreeMap;

use ipab_core_types::{Change, Cid, ContentPath, RootId, Target, WriteCondition};
use rusqlite::{params, TransactionBehavior};
use uuid::Uuid;

use crate::{
    db::{Deadline, State, StoreInner, Window},
    unixfs::dir::{encode_directory, DirEntryInput},
    view::{collect_links, is_dir},
    CommitOutcome, CommitRequest, ContentStore, EventToken, MissingTarget, RootEvent, RootRecord,
    StoreError,
};

impl ContentStore {
    pub fn get_root(&self, root_id: RootId) -> Result<RootRecord, StoreError> {
        self.inner.lock()?.root(root_id)
    }

    pub fn list_roots(&self) -> Result<Vec<RootRecord>, StoreError> {
        self.inner.lock()?.roots()
    }

    pub fn create_root(
        &self,
        initial_head_cid: Option<&Cid>,
    ) -> Result<(RootRecord, EventToken), StoreError> {
        let mut state = self.inner.lock_for_edit()?;
        let max_roots = self.inner.config.max_roots;
        // Take the gate before preparing blocks, then enforce the same limit
        // again in the root write transaction.
        let count: usize = state
            .conn
            .query_row("SELECT count(*) FROM roots", [], |r| r.get(0))?;
        if count >= max_roots {
            return Err(StoreError::RootLimitExceeded { max_roots });
        }
        let head_cid = match initial_head_cid {
            Some(cid) => {
                if !state.ready(cid) {
                    return Err(StoreError::NotFound(MissingTarget::Block(cid.clone())));
                }
                cid.clone()
            }
            None => store_directory(&self.inner, &mut state, &[])?.cid,
        };
        let (closure, _) = state.verify(&self.inner.blocks_dir, &head_cid, None)?;
        let tx = state
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let count: usize = tx.query_row("SELECT count(*) FROM roots", [], |r| r.get(0))?;
        if count >= max_roots {
            return Err(StoreError::RootLimitExceeded { max_roots });
        }
        let root_id = loop {
            let id = RootId(Uuid::new_v4());
            if tx.execute(
                "INSERT INTO roots(root_id,head_cid) VALUES (?1,?2) ON CONFLICT(root_id) DO NOTHING",
                params![id.0.as_bytes(), head_cid.as_str()],
            )? == 1 {
                break id;
            }
        };
        let result = tx.commit();
        finish(&mut state, result)?;
        state.retain(&closure);
        state.barrier(&closure);
        state.mark_verified(&head_cid);
        let token = self
            .inner
            .config
            .event_hook
            .on_root_event(&RootEvent::Created {
                root_id,
                head_cid: head_cid.clone(),
            });
        Ok((RootRecord { root_id, head_cid }, token))
    }

    pub fn delete_root(&self, root_id: RootId) -> Result<EventToken, StoreError> {
        let mut state = self.inner.lock()?;
        let last_head_cid = state.root(root_id)?.head_cid;
        let closure = state
            .verify(&self.inner.blocks_dir, &last_head_cid, None)?
            .0;
        let grace = Deadline::new(&self.inner.config, Window::Grace);
        let tx = state
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let removed = tx.execute(
            "DELETE FROM roots WHERE root_id=?1 AND head_cid=?2",
            params![root_id.0.as_bytes(), last_head_cid.as_str()],
        )?;
        expect_one(removed)?;
        grace.persist(&tx, &last_head_cid)?;
        let result = tx.commit();
        finish(&mut state, result)?;
        state.install_window(&last_head_cid, &grace, &closure);
        state.barrier(&closure);
        state.release(&closure);
        Ok(self
            .inner
            .config
            .event_hook
            .on_root_event(&RootEvent::Deleted {
                root_id,
                last_head_cid,
            }))
    }

    pub fn commit(&self, req: CommitRequest<'_>) -> Result<CommitOutcome, StoreError> {
        self.commit_with_hook(req, |event| {
            self.inner.config.event_hook.on_root_event(event)
        })
    }

    /// Commit with a per-call replacement for the configured event hook.
    /// The hook has the same ordering and nonblocking requirements as `RootEventHook`.
    pub fn commit_with_hook(
        &self,
        req: CommitRequest<'_>,
        hook: impl FnOnce(&RootEvent) -> EventToken,
    ) -> Result<CommitOutcome, StoreError> {
        let mut state = self.inner.lock_for_edit()?;
        let root_id = req.root_id;
        let previous_head_cid = state.root(root_id)?.head_cid;
        if let Some(expected) = req
            .expected_head_cid
            .filter(|cid| **cid != previous_head_cid)
        {
            return Err(StoreError::CasConflict {
                root_id,
                expected_head_cid: expected.clone(),
                actual_head_cid: previous_head_cid,
            });
        }
        let (old, tsize) = state.verify(&self.inner.blocks_dir, &previous_head_cid, None)?;
        let mut tree = Edit::Stored(Stored {
            cid: previous_head_cid.clone(),
            tsize,
        });
        let mut batch = Batch {
            store: &self.inner,
            state: &mut state,
            root_id,
        };
        for change in req.changes {
            batch.apply(&mut tree, change)?;
        }
        let head_cid = tree.materialize(batch.store, batch.state)?.cid;
        let (new, _) = state.verify(&self.inner.blocks_dir, &head_cid, None)?;
        let event_token = if head_cid == previous_head_cid {
            state.barrier(&new);
            None
        } else {
            let grace = Deadline::new(&self.inner.config, Window::Grace);
            let tx = state
                .conn
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            let updated = tx.execute(
                "UPDATE roots SET head_cid=?1 WHERE root_id=?2 AND head_cid=?3",
                params![
                    head_cid.as_str(),
                    root_id.0.as_bytes(),
                    previous_head_cid.as_str()
                ],
            )?;
            expect_one(updated)?;
            grace.persist(&tx, &previous_head_cid)?;
            let result = tx.commit();
            finish(&mut state, result)?;
            state.retain(&new);
            state.barrier(&new);
            state.install_window(&previous_head_cid, &grace, &old);
            state.barrier(&old);
            state.release(&old);
            Some(hook(&RootEvent::HeadChanged {
                root_id,
                previous_head_cid: previous_head_cid.clone(),
                new_head_cid: head_cid.clone(),
            }))
        };
        state.mark_verified(&head_cid);
        Ok(CommitOutcome {
            root_id,
            previous_head_cid,
            head_cid,
            event_token,
        })
    }
}

fn finish(state: &mut State, result: Result<(), rusqlite::Error>) -> Result<(), StoreError> {
    if let Err(error) = result {
        state.failed = true;
        return Err(error.into());
    }
    Ok(())
}

fn expect_one(rows: usize) -> Result<(), StoreError> {
    if rows != 1 {
        return Err(StoreError::StorageFailure(
            "root changed outside publication gate".into(),
        ));
    }
    Ok(())
}

#[derive(Clone)]
struct Stored {
    cid: Cid,
    tsize: u64,
}

enum Edit {
    Stored(Stored),
    Directory(BTreeMap<String, Edit>),
}

impl Edit {
    fn empty() -> Self {
        Self::Directory(BTreeMap::new())
    }

    fn directory(
        &mut self,
        store: &StoreInner,
        path: &ContentPath,
    ) -> Result<&mut BTreeMap<String, Edit>, StoreError> {
        if let Self::Stored(stored) = self {
            if !is_dir(store, &stored.cid)? {
                return Err(conflict(path, "path traverses a file"));
            }
            let links = collect_links(store, &stored.cid)?;
            *self = Self::Directory(
                links
                    .into_iter()
                    .map(|link| {
                        (
                            link.name,
                            Self::Stored(Stored {
                                cid: link.cid,
                                tsize: link.tsize,
                            }),
                        )
                    })
                    .collect(),
            );
        }
        match self {
            Self::Directory(children) => Ok(children),
            Self::Stored(_) => unreachable!(),
        }
    }

    fn materialize(&mut self, store: &StoreInner, state: &mut State) -> Result<Stored, StoreError> {
        match self {
            Self::Stored(stored) => Ok(stored.clone()),
            Self::Directory(children) => {
                let mut entries = Vec::with_capacity(children.len());
                for (name, edit) in children {
                    let child = edit.materialize(store, state)?;
                    entries.push(DirEntryInput {
                        name: name.clone(),
                        cid: child.cid,
                        tsize: child.tsize,
                    });
                }
                let result = store_directory(store, state, &entries)?;
                *self = Self::Stored(result.clone());
                Ok(result)
            }
        }
    }
}

fn store_directory(
    store: &StoreInner,
    state: &mut State,
    entries: &[DirEntryInput],
) -> Result<Stored, StoreError> {
    let encoded = encode_directory(entries)?;
    for (cid, bytes) in encoded.blocks {
        state.install(store, &cid, &bytes)?;
    }
    Ok(Stored {
        cid: encoded.root_cid,
        tsize: encoded.tsize,
    })
}

fn segments(path: &ContentPath) -> impl DoubleEndedIterator<Item = &str> {
    path.as_str()
        .split('/')
        .filter(|segment| !segment.is_empty())
}

fn conflict(path: &ContentPath, reason: &str) -> StoreError {
    StoreError::PathConflict {
        path: path.clone(),
        reason: reason.into(),
    }
}

struct Batch<'a> {
    store: &'a StoreInner,
    state: &'a mut State,
    root_id: RootId,
}

type ResolvedParent<'a, 'b> = (&'a mut BTreeMap<String, Edit>, &'b str);

impl Batch<'_> {
    fn missing(&self, path: &ContentPath) -> StoreError {
        StoreError::NotFound(MissingTarget::Node(Target::Root {
            root_id: self.root_id,
            path: path.clone(),
        }))
    }

    fn parent<'a, 'b>(
        &self,
        mut tree: &'a mut Edit,
        path: &'b ContentPath,
        create: bool,
    ) -> Result<Option<ResolvedParent<'a, 'b>>, StoreError> {
        let mut parts = segments(path);
        let name = parts.next_back().expect("non-root path");
        for segment in parts {
            let children = tree.directory(self.store, path)?;
            tree = if create {
                children
                    .entry(segment.to_owned())
                    .or_insert_with(Edit::empty)
            } else if let Some(child) = children.get_mut(segment) {
                child
            } else {
                return Ok(None);
            };
        }
        Ok(Some((tree.directory(self.store, path)?, name)))
    }

    fn check_condition(
        &mut self,
        old: Option<&mut Edit>,
        path: &ContentPath,
        condition: &WriteCondition,
    ) -> Result<(), StoreError> {
        let matches = match (condition, old) {
            (WriteCondition::Overwrite, _) | (WriteCondition::MustNotExist, None) => true,
            (WriteCondition::MustMatch(cid), Some(edit)) => {
                edit.materialize(self.store, self.state)?.cid == *cid
            }
            _ => false,
        };
        if !matches {
            return Err(StoreError::ConditionFailed {
                path: path.clone(),
                reason: format!("expected {condition:?}"),
            });
        }
        Ok(())
    }

    fn set(
        &mut self,
        tree: &mut Edit,
        path: &ContentPath,
        value: Stored,
        condition: &WriteCondition,
    ) -> Result<(), StoreError> {
        if path.is_root() {
            self.check_condition(Some(tree), path, condition)?;
            *tree = Edit::Stored(value);
        } else {
            let (parent, name) = self.parent(tree, path, true)?.expect("parent created");
            self.check_condition(parent.get_mut(name), path, condition)?;
            parent.insert(name.to_owned(), Edit::Stored(value));
        }
        Ok(())
    }

    fn delete(&self, tree: &mut Edit, path: &ContentPath, ignore: bool) -> Result<(), StoreError> {
        if path.is_root() {
            return Err(conflict(path, "cannot delete the root path"));
        }
        if let Some((parent, name)) = self.parent(tree, path, false)? {
            if parent.remove(name).is_some() {
                return Ok(());
            }
        }
        if ignore {
            Ok(())
        } else {
            Err(self.missing(path))
        }
    }

    fn source(&mut self, tree: &mut Edit, path: &ContentPath) -> Result<Stored, StoreError> {
        let source = if path.is_root() {
            tree
        } else {
            self.parent(tree, path, false)?
                .and_then(|(parent, name)| parent.get_mut(name))
                .ok_or_else(|| self.missing(path))?
        };
        source.materialize(self.store, self.state)
    }

    fn apply(&mut self, tree: &mut Edit, change: &Change) -> Result<(), StoreError> {
        match change {
            Change::Set {
                path,
                cid,
                condition,
            } => {
                if !self.state.ready(cid) {
                    return Err(StoreError::NotFound(MissingTarget::Block(cid.clone())));
                }
                let (closure, tsize) = self.state.verify(&self.store.blocks_dir, cid, None)?;
                self.state.barrier(&closure);
                self.set(
                    tree,
                    path,
                    Stored {
                        cid: cid.clone(),
                        tsize,
                    },
                    condition,
                )
            }
            Change::Delete {
                path,
                ignore_missing,
            } => self.delete(tree, path, *ignore_missing),
            Change::Mkdir { path } => {
                let entry = if path.is_root() {
                    tree
                } else {
                    let (parent, name) = self.parent(tree, path, true)?.expect("parent created");
                    parent.entry(name.to_owned()).or_insert_with(Edit::empty)
                };
                if let Edit::Stored(node) = entry {
                    if !is_dir(self.store, &node.cid)? {
                        return Err(conflict(path, "directory path is already a file"));
                    }
                }
                Ok(())
            }
            Change::Copy {
                from,
                to,
                condition,
            }
            | Change::Move {
                from,
                to,
                condition,
            } => {
                let moving = matches!(change, Change::Move { .. });
                if moving
                    && from != to
                    && (from.is_root()
                        || to.is_root()
                        || descendant(from, to)
                        || descendant(to, from))
                {
                    return Err(conflict(to, "overlapping move paths"));
                }
                let source = self.source(tree, from)?;
                self.set(tree, to, source, condition)?;
                if moving && from != to {
                    self.delete(tree, from, false)?;
                }
                Ok(())
            }
        }
    }
}

fn descendant(parent: &ContentPath, child: &ContentPath) -> bool {
    child
        .as_str()
        .strip_prefix(parent.as_str())
        .is_some_and(|suffix| suffix.starts_with('/'))
}
