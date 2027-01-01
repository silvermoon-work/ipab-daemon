use ipab_core_types::Cid;
use rusqlite::{params, OptionalExtension};

use crate::{ContentStore, GcOptions, GcReport, StoreError};

#[derive(Clone, Copy)]
pub(crate) struct Cycle {
    pub(crate) epoch: u64,
    high: i64,
    cursor: i64,
}

impl ContentStore {
    /// Advance one shared generation, releasing the gate between candidates.
    pub fn run_gc(&self, opts: GcOptions) -> Result<GcReport, StoreError> {
        let epoch = {
            let mut state = self.inner.lock()?;
            if let Some(cycle) = state.cycle {
                cycle.epoch
            } else {
                let high =
                    state
                        .conn
                        .query_row("SELECT coalesce(max(seq),0) FROM blocks", [], |r| r.get(0))?;
                state.epoch = state
                    .epoch
                    .checked_add(1)
                    .ok_or_else(|| StoreError::StorageFailure("GC generation exhausted".into()))?;
                let epoch = state.epoch;
                state.cycle = Some(Cycle {
                    epoch,
                    high,
                    cursor: 0,
                });
                epoch
            }
        };
        #[cfg(test)]
        self.inner.faults.gc_started();
        let mut report = GcReport::default();
        let mut budget = opts.max_candidates.get();
        loop {
            let mut state = self.inner.lock()?;
            let Some(cycle) = state.cycle.filter(|cycle| cycle.epoch == epoch) else {
                report.cycle_complete = true;
                return Ok(report);
            };
            let next = state
                .conn
                .query_row(
                    "SELECT seq,cid FROM blocks WHERE seq>?1 AND seq<=?2 ORDER BY seq LIMIT 1",
                    params![cycle.cursor, cycle.high],
                    |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)),
                )
                .optional()?;
            let Some((seq, text)) = next else {
                state.cycle = None;
                report.cycle_complete = true;
                return Ok(report);
            };
            if budget == 0 || report.deleted == opts.max_deletions.get() {
                return Ok(report);
            }
            let cid = Cid::parse(&text)
                .map_err(|e| StoreError::StorageFailure(format!("invalid GC CID: {e}")))?;
            let now = self.inner.config.clock.now_monotonic_millis();
            if !state.live(&cid, now, epoch) {
                // Retire expired UTC rows before any block in their closures can
                // disappear after a wall-clock rollback. Charge retirement to
                // the batch and recheck this candidate after releasing the gate.
                let expired = state.expire_windows(now, budget)?;
                if expired != 0 {
                    budget -= expired;
                    continue;
                }
                if !state.blocks[&cid].deleting {
                    if let Err(e) = state
                        .conn
                        .execute("UPDATE blocks SET state=1 WHERE seq=?1", [seq])
                    {
                        state.failed = true;
                        return Err(e.into());
                    }
                    state.blocks.get_mut(&cid).unwrap().deleting = true;
                }
                #[cfg(test)]
                if self.inner.faults.take_unlink_failure() {
                    return Err(StoreError::StorageFailure("injected unlink failure".into()));
                }
                report.reclaimed_bytes += state.reclaim(&self.inner.blocks_dir, &cid)?;
                report.deleted += 1;
            }
            budget -= 1;
            report.examined += 1;
            state.cycle.as_mut().unwrap().cursor = seq;
        }
    }
}
