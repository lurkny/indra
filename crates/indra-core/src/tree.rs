//! Tree construction: candidate tracking and parent selection.
//!
//! Watchers learn about possible parents from `Announce` messages on the
//! control gossip topic and keep them in a [`CandidateTable`]. Parent
//! selection ([`CandidateTable::select_parent`]) is a pure function over the
//! table, so unit tests need no networking.

use std::{
    collections::{HashMap, HashSet},
    time::{Duration, Instant},
};

use iroh_base::EndpointId;

/// Depth announced by nodes that have no parent. Parent selection never
/// picks these nodes: every selection limit is below this value.
pub const ORPHAN_DEPTH: u32 = u32::MAX;

/// A possible parent learned from an `Announce` message.
#[derive(Debug, Clone)]
pub struct Candidate {
    pub id: EndpointId,
    /// Free child slots: announced capacity minus current children.
    pub available: u32,
    /// Hop distance from the stream root.
    pub depth: u32,
    pub parent: Option<EndpointId>,
    pub last_seen: Instant,
}
impl Candidate {}

/// In-memory table of parent candidates, keyed by endpoint id.
#[derive(Debug, Default)]
pub struct CandidateTable {
    entries: HashMap<EndpointId, Candidate>,
}

impl CandidateTable {
    /// Inserts a candidate or refreshes it from a new `Announce`.
    pub fn upsert(
        &mut self,
        id: EndpointId,
        available: u32,
        depth: u32,
        parent: Option<EndpointId>,
        now: Instant,
    ) {
        self.entries.insert(
            id,
            Candidate {
                id,
                available,
                depth,
                parent,
                last_seen: now,
            },
        );
    }

    /// Removes a candidate. Call after a failed dial or a `ParentDown` hint.
    pub fn remove(&mut self, id: &EndpointId) -> bool {
        self.entries.remove(id).is_some()
    }

    /// Removes candidates not seen for `max_age`. Returns the expired ids.
    pub fn expire(&mut self, max_age: Duration, now: Instant) -> Vec<EndpointId> {
        let expired: Vec<EndpointId> = self
            .entries
            .values()
            .filter(|c| now.duration_since(c.last_seen) >= max_age)
            .map(|c| c.id)
            .collect();
        for id in &expired {
            self.entries.remove(id);
        }
        expired
    }

    #[must_use]
    pub fn get(&self, id: &EndpointId) -> Option<&Candidate> {
        self.entries.get(id)
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Picks the best parent for `self_id`.
    ///
    /// A candidate is eligible if all of these hold:
    /// - it is not ourselves and not in `exclude` (our children and
    ///   current/dead parent),
    /// - it has free capacity,
    /// - its depth is below `max_depth` (pass [`ORPHAN_DEPTH`] for no limit;
    ///   orphan candidates with depth [`ORPHAN_DEPTH`] are never eligible),
    /// - its announced ancestor chain does not contain us (no tree cycle).
    ///
    /// `preferred` (e.g. our grandparent when healing) wins if eligible.
    /// Otherwise the lowest-depth candidate wins. Ties break on higher
    /// available capacity, then on id, so the result is deterministic.
    #[must_use]
    pub fn select_parent(
        &self,
        self_id: &EndpointId,
        max_depth: u32,
        exclude: &HashSet<EndpointId>,
        preferred: Option<&EndpointId>,
    ) -> Option<EndpointId> {
        let eligible = |c: &Candidate| {
            &c.id != self_id
                && !exclude.contains(&c.id)
                && c.available > 0
                && c.depth < max_depth
                && !self.creates_cycle(c, self_id)
        };

        if let Some(preferred) = preferred.and_then(|id| self.entries.get(id))
            && eligible(preferred)
        {
            return Some(preferred.id);
        }

        self.entries
            .values()
            .filter(|c| eligible(c))
            .min_by(|a, b| {
                a.depth
                    .cmp(&b.depth)
                    .then(b.available.cmp(&a.available))
                    .then(a.id.cmp(&b.id))
            })
            .map(|c| c.id)
    }

    /// Returns true if making `candidate` our parent creates a cycle, i.e.
    /// its announced ancestor chain passes through us. Also rejects broken
    /// chains: a chain longer than the table must revisit a node
    /// (pigeonhole), so it loops. The hop bound avoids allocating a
    /// visited-set for each candidate.
    fn creates_cycle(&self, candidate: &Candidate, self_id: &EndpointId) -> bool {
        let mut current = candidate.parent;
        for _ in 0..=self.entries.len() {
            let Some(id) = current else {
                return false;
            };
            if &id == self_id {
                return true;
            }
            current = self.entries.get(&id).and_then(|c| c.parent);
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(byte: u8) -> EndpointId {
        iroh_base::SecretKey::from_bytes(&[byte; 32]).public()
    }

    const SELF: u8 = 0xFF;

    fn table_with(now: Instant, entries: &[(u8, u32, u32, Option<u8>)]) -> CandidateTable {
        let mut table = CandidateTable::default();
        for &(byte, available, depth, parent) in entries {
            table.upsert(id(byte), available, depth, parent.map(id), now);
        }
        table
    }

    #[test]
    fn lowest_depth_wins() {
        let now = Instant::now();
        let table = table_with(
            now,
            &[(1, 4, 2, Some(9)), (2, 4, 0, None), (3, 4, 1, Some(2))],
        );
        let selected = table.select_parent(&id(SELF), ORPHAN_DEPTH, &HashSet::new(), None);
        assert_eq!(selected, Some(id(2)));
    }

    #[test]
    fn ties_break_on_available_capacity_then_id() {
        let now = Instant::now();
        let table = table_with(
            now,
            &[(1, 2, 1, Some(9)), (2, 5, 1, Some(9)), (3, 5, 1, Some(9))],
        );
        // 2 and 3 tie on depth and capacity; lower id wins.
        let selected = table.select_parent(&id(SELF), ORPHAN_DEPTH, &HashSet::new(), None);
        assert_eq!(selected, Some(id(2)));
    }

    #[test]
    fn self_full_orphan_and_excluded_are_rejected() {
        let now = Instant::now();
        let table = table_with(
            now,
            &[
                (SELF, 4, 0, None),         // self
                (1, 0, 0, None),            // no available capacity
                (2, 4, ORPHAN_DEPTH, None), // orphan
                (3, 4, 0, None),            // excluded (e.g. our child)
                (4, 4, 1, Some(9)),         // only eligible candidate
            ],
        );
        let exclude = HashSet::from([id(3)]);
        let selected = table.select_parent(&id(SELF), ORPHAN_DEPTH, &exclude, None);
        assert_eq!(selected, Some(id(4)));
    }

    #[test]
    fn depth_limit_is_enforced() {
        let now = Instant::now();
        let table = table_with(now, &[(1, 4, 3, Some(9)), (2, 4, 1, Some(9))]);
        // Healing with our depth 3: candidates at depth >= 3 are skipped.
        let selected = table.select_parent(&id(SELF), 3, &HashSet::new(), None);
        assert_eq!(selected, Some(id(2)));
        // With a limit of 1 nothing qualifies.
        assert_eq!(
            table.select_parent(&id(SELF), 1, &HashSet::new(), None),
            None
        );
    }

    #[test]
    fn preferred_candidate_wins_when_eligible() {
        let now = Instant::now();
        let table = table_with(now, &[(1, 4, 0, None), (2, 4, 1, Some(1))]);
        // 1 has the better score, but we prefer 2 (e.g. our grandparent).
        let selected = table.select_parent(&id(SELF), ORPHAN_DEPTH, &HashSet::new(), Some(&id(2)));
        assert_eq!(selected, Some(id(2)));
        // An ineligible preferred candidate is ignored.
        let exclude = HashSet::from([id(2)]);
        let selected = table.select_parent(&id(SELF), ORPHAN_DEPTH, &exclude, Some(&id(2)));
        assert_eq!(selected, Some(id(1)));
    }

    #[test]
    fn cycles_are_rejected() {
        let now = Instant::now();
        // Candidate 1's ancestor chain: 1 -> 2 -> us. Selecting 1 would cycle.
        let table = table_with(
            now,
            &[(1, 4, 1, Some(2)), (2, 4, 2, Some(SELF)), (3, 4, 1, None)],
        );
        let selected = table.select_parent(&id(SELF), ORPHAN_DEPTH, &HashSet::new(), None);
        assert_eq!(selected, Some(id(3)));
    }

    #[test]
    fn expiry_removes_stale_candidates() {
        let now = Instant::now();
        let mut table = table_with(now, &[(1, 4, 0, None), (2, 4, 1, Some(1))]);
        let ttl = Duration::from_secs(15);

        assert!(table.expire(ttl, now + Duration::from_secs(10)).is_empty());
        table.upsert(id(1), 4, 0, None, now + Duration::from_secs(10));

        let expired = table.expire(ttl, now + Duration::from_secs(24));
        assert_eq!(expired, vec![id(2)]);
        assert_eq!(table.len(), 1);
        assert!(table.get(&id(1)).is_some());
    }
}
