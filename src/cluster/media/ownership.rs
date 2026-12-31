//! Local ownership epoch tracking for media fencing.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::Mutex;

use crate::db::StreamOwner;

#[derive(Default)]
pub struct OwnershipTracker {
    /// stream_id -> (node_id, epoch)
    owners: Mutex<HashMap<String, (u64, u64)>>,
    /// Bumped while `owners` is held on every map change. Callers that read
    /// durable rows before locking the map pass the observed value to the
    /// guarded hydrate/sync methods so a concurrent local owner change cannot
    /// be overwritten by the stale snapshot.
    generation: AtomicU64,
    /// Monotonic epoch source for this node.
    next_epoch: AtomicU64,
}

impl OwnershipTracker {
    pub fn new() -> Self {
        Self {
            owners: Mutex::new(HashMap::new()),
            generation: AtomicU64::new(0),
            next_epoch: AtomicU64::new(1),
        }
    }

    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    fn bump_generation(&self) {
        self.generation.fetch_add(1, Ordering::Release);
    }

    pub fn next_epoch(&self) -> u64 {
        self.next_epoch.fetch_add(1, Ordering::Relaxed)
    }

    pub fn set(&self, stream_id: &str, node_id: u64, epoch: u64) {
        {
            let mut owners = self.owners.lock();
            owners.insert(stream_id.to_string(), (node_id, epoch));
            self.bump_generation();
        }
        self.next_epoch
            .fetch_max(epoch.saturating_add(1), Ordering::Relaxed);
    }

    pub fn clear(&self, stream_id: &str) {
        let mut owners = self.owners.lock();
        if owners.remove(stream_id).is_some() {
            self.bump_generation();
        }
    }

    /// Remove the entry only when it still records `epoch`; returns whether it
    /// was removed. The state machine reports success for a release whose epoch
    /// no longer matches (idempotent no-op), so a delayed or retried release of
    /// a superseded epoch must not clear a newer owner's entry.
    pub fn clear_if_epoch(&self, stream_id: &str, epoch: u64) -> bool {
        let mut g = self.owners.lock();
        if g.get(stream_id).map(|(_, e)| *e) == Some(epoch) {
            g.remove(stream_id);
            self.bump_generation();
            true
        } else {
            false
        }
    }

    pub fn clear_for_node(&self, node_id: u64) {
        let mut owners = self.owners.lock();
        let before = owners.len();
        owners.retain(|_, (nid, _)| *nid != node_id);
        if owners.len() != before {
            self.bump_generation();
        }
    }

    /// Stream ids the tracker currently attributes to `node_id`.
    pub fn streams_for_node(&self, node_id: u64) -> Vec<String> {
        self.owners
            .lock()
            .iter()
            .filter(|(_, (nid, _))| *nid == node_id)
            .map(|(sid, _)| sid.clone())
            .collect()
    }

    fn replace_rows(owners: &mut HashMap<String, (u64, u64)>, rows: &[StreamOwner]) -> u64 {
        owners.clear();
        let mut max_epoch = 0u64;
        for o in rows {
            owners.insert(o.stream_id.clone(), (o.owner_node_id, o.epoch));
            max_epoch = max_epoch.max(o.epoch);
        }
        max_epoch
    }

    /// Replace tracker contents from durable `stream_owners` rows (followers / restart).
    pub fn hydrate_from(&self, owners: &[StreamOwner]) {
        let max_epoch = {
            let mut g = self.owners.lock();
            let max_epoch = Self::replace_rows(&mut g, owners);
            self.bump_generation();
            max_epoch
        };
        self.next_epoch
            .fetch_max(max_epoch.saturating_add(1), Ordering::Relaxed);
    }

    /// [`Self::hydrate_from`] only while no local map change happened since
    /// `expected_generation` was read. Returns whether the rows were applied.
    pub fn hydrate_from_if_unchanged(
        &self,
        owners: &[StreamOwner],
        expected_generation: u64,
    ) -> bool {
        let max_epoch = {
            let mut g = self.owners.lock();
            if self.generation.load(Ordering::Acquire) != expected_generation {
                return false;
            }
            let max_epoch = Self::replace_rows(&mut g, owners);
            self.bump_generation();
            max_epoch
        };
        self.next_epoch
            .fetch_max(max_epoch.saturating_add(1), Ordering::Relaxed);
        true
    }

    /// Sync from DB list; returns (stream_id, previous (node, epoch)) for every
    /// entry whose owner changed, so the caller can unsubscribe from the
    /// actual previous owner — this map is already replaced with the new
    /// owners by the time this returns, so a lookup afterward would only
    /// ever see the new owner.
    /// Advances the local epoch counter past the highest observed epoch so a
    /// follower never reallocates a stale fencing token after release.
    ///
    /// Applies only while no local map change happened since
    /// `expected_generation` was read, so a snapshot taken before a concurrent
    /// `set` cannot regress the tracker to older owners or restore released
    /// rows. Returns `None` when the snapshot is stale.
    ///
    /// `applied` is the Raft index this node had applied when it read
    /// `owners`. Epochs are Raft indexes, so an entry with a higher epoch is
    /// newer than the rows: the leader has committed the acquisition of a
    /// publisher here, and this follower has yet to apply it. Such an entry
    /// stays, or the publisher would be disconnected right after its start.
    pub fn sync_from_if_unchanged(
        &self,
        owners: &[StreamOwner],
        expected_generation: u64,
        applied: u64,
    ) -> Option<Vec<(String, Option<(u64, u64)>)>> {
        let mut changed = Vec::new();
        let mut next = HashMap::with_capacity(owners.len());
        let mut max_epoch = 0u64;
        for o in owners {
            next.insert(o.stream_id.clone(), (o.owner_node_id, o.epoch));
            max_epoch = max_epoch.max(o.epoch);
        }
        let mut g = self.owners.lock();
        if self.generation.load(Ordering::Acquire) != expected_generation {
            return None;
        }
        for (sid, entry) in g.iter() {
            if entry.1 > applied && next.get(sid).is_none_or(|row| row.1 < entry.1) {
                next.insert(sid.clone(), *entry);
            }
        }
        for (sid, new) in &next {
            match g.get(sid) {
                Some(old) if old == new => {}
                old => changed.push((sid.clone(), old.copied())),
            }
        }
        for sid in g.keys() {
            if !next.contains_key(sid) {
                changed.push((sid.clone(), g.get(sid).copied()));
            }
        }
        *g = next;
        self.bump_generation();
        drop(g);
        self.next_epoch
            .fetch_max(max_epoch.saturating_add(1), Ordering::Relaxed);
        Some(changed)
    }

    /// Ensure local counter is past `epoch` (e.g. after Raft-assigned log index).
    pub fn advance_past(&self, epoch: u64) {
        self.next_epoch
            .fetch_max(epoch.saturating_add(1), Ordering::Relaxed);
    }

    pub fn get(&self, stream_id: &str) -> Option<(u64, u64)> {
        self.owners.lock().get(stream_id).copied()
    }

    pub fn epoch_of(&self, app: &str, stream: &str) -> Option<u64> {
        // Ownership is keyed by stream_id; app is unused but kept for call-site clarity.
        let _ = app;
        self.get(stream).map(|(_, e)| e)
    }

    /// Accept a media frame only when epoch matches a known owner epoch.
    /// Unknown ownership is denied so followers fence until Raft/SQLite catches up.
    pub fn accepts_epoch(&self, stream_id: &str, epoch: u64) -> bool {
        match self.owners.lock().get(stream_id) {
            Some((_, e)) => *e == epoch,
            None => false,
        }
    }

    /// Accept inbound media only from the recorded owner node at `epoch`.
    pub fn accepts_owner(&self, stream_id: &str, node_id: u64, epoch: u64) -> bool {
        match self.owners.lock().get(stream_id) {
            Some((n, e)) => *n == node_id && *e == epoch,
            None => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stale_snapshot_does_not_overwrite_a_newer_local_owner() {
        let t = OwnershipTracker::new();
        let snapshot = vec![StreamOwner {
            stream_id: "s".to_string(),
            owner_node_id: 1,
            epoch: 10,
            acquired_at: 1,
        }];
        // The health tick read `snapshot`, then this node committed and
        // recorded a newer acquisition before the tick applied its read.
        let generation = t.generation();
        t.set("s", 2, 11);
        assert!(
            t.sync_from_if_unchanged(&snapshot, generation, 10)
                .is_none(),
            "a snapshot older than the local set must be rejected"
        );
        assert_eq!(t.get("s"), Some((2, 11)));

        // A snapshot taken after that set still applies normally.
        let fresh = vec![StreamOwner {
            stream_id: "s".to_string(),
            owner_node_id: 3,
            epoch: 12,
            acquired_at: 2,
        }];
        let generation = t.generation();
        let changed = t.sync_from_if_unchanged(&fresh, generation, 12).unwrap();
        assert_eq!(changed, vec![("s".to_string(), Some((2, 11)))]);
        assert_eq!(t.get("s"), Some((3, 12)));
        let generation = t.generation();
        t.set("s", 4, 13);
        assert!(
            !t.hydrate_from_if_unchanged(&snapshot, generation),
            "a stale hydrate must not restore the old owner"
        );
        assert_eq!(t.get("s"), Some((4, 13)));
        // Only a guard matching the current generation applies the hydrate.
        let generation = t.generation();
        assert!(t.hydrate_from_if_unchanged(&snapshot, generation));
        assert_eq!(t.get("s"), Some((1, 10)));
    }

    #[test]
    fn an_acquisition_this_node_has_yet_to_apply_survives_the_sync() {
        let t = OwnershipTracker::new();
        let row = |node, epoch| StreamOwner {
            stream_id: "s".to_string(),
            owner_node_id: node,
            epoch,
            acquired_at: 1,
        };
        t.set("s", 2, 20);

        // Neither the missing row nor the previous owner's is newer.
        for rows in [vec![], vec![row(1, 10)]] {
            let changed = t.sync_from_if_unchanged(&rows, t.generation(), 19).unwrap();
            assert!(changed.is_empty());
            assert_eq!(t.get("s"), Some((2, 20)));
        }

        // Once index 20 is applied, the rows decide.
        let changed = t.sync_from_if_unchanged(&[], t.generation(), 20).unwrap();
        assert_eq!(changed, vec![("s".to_string(), Some((2, 20)))]);
        assert_eq!(t.get("s"), None);
    }

    #[test]
    fn clear_if_epoch_removes_only_the_matching_epoch() {
        let t = OwnershipTracker::new();

        // Matching epoch: removed and reported.
        t.set("s", 1, 7);
        assert!(t.clear_if_epoch("s", 7));
        assert!(t.get("s").is_none());

        // A delayed/retried release of a superseded epoch must not clear the
        // newer owner's entry, and reports that nothing was removed.
        t.set("s", 2, 9);
        assert!(!t.clear_if_epoch("s", 7));
        assert_eq!(t.get("s"), Some((2, 9)));

        // Unknown stream: nothing to remove.
        assert!(!t.clear_if_epoch("missing", 9));
    }
}
