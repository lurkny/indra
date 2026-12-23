//! Candidate tracking and parent selection for watchers.
//!
//! Watchers learn about possible parents from `Announce` messages on the
//! control gossip topic and keep them in a [`CandidateTable`]. Parent
//! selection ([`CandidateTable::select_parent`]) is a pure function over the
//! table, so unit tests need no networking.

use std::cmp::Reverse;
use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use iroh_base::EndpointId;

/// Depth of a disconnected watcher. The strict depth limit excludes it from selection.
pub const ORPHAN_DEPTH: u32 = u32::MAX;

// One upstream hop and one relay each cost three 10 ms latency buckets.
const HOP_COST: u64 = 3;

/// A possible parent learned from an `Announce` message.
#[derive(Debug, Clone)]
pub struct Candidate {
    /// Endpoint that sent the announcement.
    pub id: EndpointId,
    /// Free child slots reported in the latest announcement.
    pub available: u32,
    /// Hop distance from the stream root.
    pub depth: u32,
    /// Last reported parent, if any.
    pub parent: Option<EndpointId>,
    /// Time when the local watcher received the latest announcement.
    pub last_seen: Instant,
}

/// Local weights for ranking active paths. The watcher keeps these out of gossip.
#[derive(Debug, Default)]
pub struct PathMeasurements {
    costs: HashMap<EndpointId, u64>,
}

impl PathMeasurements {
    /// Use 10 ms RTT buckets so that ordinary jitter does not decide ties.
    /// A relay costs about one additional hop. Sent-byte loss is a local
    /// congestion signal. Ignore tiny samples and cap its influence at 10%.
    pub fn record(
        &mut self,
        peer: EndpointId,
        rtt: Duration,
        relayed: bool,
        sent_bytes: u64,
        lost_bytes: u64,
    ) {
        let latency = (rtt.as_millis().min(1000) as u64) / 10;
        let loss = if sent_bytes >= 32 * 1024 {
            ((u128::from(lost_bytes) * 100 / u128::from(sent_bytes)).min(10)) as u64
        } else {
            0
        };
        let relay_cost = if relayed { HOP_COST } else { 0 };
        self.costs.insert(peer, latency + relay_cost + 2 * loss);
    }

    /// Returns whether this watcher has a measurement for the peer.
    #[must_use]
    pub fn contains(&self, id: &EndpointId) -> bool {
        self.costs.contains_key(id)
    }

    /// Each upstream hop costs three RTT buckets. An unknown last hop
    /// gets a neutral estimate of five buckets. When all paths are unknown
    /// this preserves the original depth, free slots and endpoint ID order.
    fn score(&self, peer: &EndpointId, parent_depth: u32) -> u64 {
        HOP_COST * u64::from(parent_depth) + self.costs.get(peer).copied().unwrap_or(5)
    }

    /// An active watcher may move only closer to the root. If both paths
    /// are known, require an improvement of at least two buckets to switch.
    /// `watcher_depth` is the depth of the watcher itself, not its parent.
    #[must_use]
    pub fn prefers(
        &self,
        current_parent: EndpointId,
        watcher_depth: u32,
        candidate: &Candidate,
    ) -> bool {
        let parent_depth = watcher_depth.saturating_sub(1);
        if candidate.id == current_parent || candidate.depth >= parent_depth {
            return false;
        }
        if !self.contains(&current_parent) || !self.contains(&candidate.id) {
            return true;
        }
        self.score(&candidate.id, candidate.depth) + 2 <= self.score(&current_parent, parent_depth)
    }
}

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

    /// Removes candidates whose last announcement is at least `max_age` old.
    /// Returns their endpoint IDs in unspecified order.
    pub fn expire(&mut self, max_age: Duration, now: Instant) -> Vec<EndpointId> {
        self.entries
            .extract_if(|_, candidate| now.duration_since(candidate.last_seen) >= max_age)
            .map(|(id, _)| id)
            .collect()
    }

    /// Returns the latest announcement data for an endpoint, if present.
    #[must_use]
    pub fn get(&self, id: &EndpointId) -> Option<&Candidate> {
        self.entries.get(id)
    }

    /// Counts all candidates, including those with no free slots.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns whether the table has no candidates.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Picks the best parent for `self_id`.
    ///
    /// Candidates must have free capacity and a depth below `max_depth`.
    /// Use [`ORPHAN_DEPTH`] to accept any connected depth. The selection
    /// excludes `self_id`, the endpoints in `exclude`, and routes that
    /// [create a cycle](Self::creates_cycle).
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
        self.select_parent_with_paths(
            self_id,
            max_depth,
            exclude,
            preferred,
            &PathMeasurements::default(),
        )
    }

    /// Applies the eligibility and recovery preferences of [`Self::select_parent`],
    /// then ranks paths by local network conditions and depth. Ties preserve
    /// the original depth, capacity and endpoint ID order.
    #[must_use]
    pub fn select_parent_with_paths(
        &self,
        self_id: &EndpointId,
        max_depth: u32,
        exclude: &HashSet<EndpointId>,
        preferred: Option<&EndpointId>,
        paths: &PathMeasurements,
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
            .min_by_key(|c| {
                (
                    paths.score(&c.id, c.depth),
                    c.depth,
                    Reverse(c.available),
                    c.id,
                )
            })
            .map(|c| c.id)
    }

    /// Returns whether the candidate's ancestors include `self_id` or form a loop.
    #[must_use]
    pub fn creates_cycle(&self, candidate: &Candidate, self_id: &EndpointId) -> bool {
        // A longer chain must revisit a node. This bound avoids a visited set per candidate.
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
    use iroh_base::SecretKey;

    use super::*;

    fn id(byte: u8) -> EndpointId {
        SecretKey::from_bytes(&[byte; 32]).public()
    }

    const SELF: u8 = 0xff;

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
    fn faster_path_can_outweigh_an_extra_hop_but_not_eligibility() {
        let table = table_with(
            Instant::now(),
            &[
                (1, 5, 1, None),
                (2, 1, 2, None),
                (3, 9, 0, Some(SELF)), // cycle
                (4, 0, 0, None),       // full
                (5, 9, 0, None),       // excluded
            ],
        );
        let select = |paths: &PathMeasurements, max_depth, preferred| {
            table.select_parent_with_paths(
                &id(SELF),
                max_depth,
                &HashSet::from([id(5)]),
                preferred,
                paths,
            )
        };
        let mut paths = PathMeasurements::default();
        assert_eq!(select(&paths, ORPHAN_DEPTH, None), Some(id(1)));
        paths.record(id(1), Duration::from_millis(130), false, 0, 0);
        for n in 2..=5 {
            paths.record(id(n), Duration::from_millis(5), false, 0, 0);
        }
        assert_eq!(select(&paths, ORPHAN_DEPTH, None), Some(id(2)));
        assert_eq!(select(&paths, 2, None), Some(id(1)));
        // Recovery preference still applies to eligible grandparents.
        let preferred = id(1);
        assert_eq!(select(&paths, ORPHAN_DEPTH, Some(&preferred)), Some(id(1)));
    }

    #[test]
    fn relay_and_sustained_loss_break_ties_but_tiny_samples_do_not() {
        let table = table_with(Instant::now(), &[(1, 6, 1, None), (2, 1, 1, None)]);
        let select = |paths: &PathMeasurements| {
            table.select_parent_with_paths(&id(SELF), ORPHAN_DEPTH, &HashSet::new(), None, paths)
        };
        let mut paths = PathMeasurements::default();
        let rtt = Duration::from_millis(10);
        paths.record(id(2), Duration::from_millis(19), false, 0, 0);
        paths.record(id(1), rtt, false, 1000, 500);
        assert_eq!(select(&paths), Some(id(1)));
        paths.record(id(1), rtt, true, 0, 0);
        assert_eq!(select(&paths), Some(id(2)));
        paths.record(id(1), rtt, false, 100_000, 2000);
        assert_eq!(select(&paths), Some(id(2)));
    }

    #[test]
    fn switch_requires_a_shallower_route_and_a_clear_improvement() {
        let table = table_with(Instant::now(), &[(1, 5, 1, None), (2, 1, 2, None)]);
        let mut paths = PathMeasurements::default();
        let candidate = table.get(&id(1)).unwrap();
        assert!(!paths.prefers(id(2), 2, candidate));
        assert!(paths.prefers(id(2), 3, candidate));
        paths.record(id(2), Duration::from_millis(4), false, 0, 0);
        paths.record(id(1), Duration::from_millis(4), true, 0, 0);
        assert!(!paths.prefers(id(2), 3, candidate));
        paths.record(id(1), Duration::from_millis(25), false, 0, 0);
        assert!(!paths.prefers(id(2), 3, candidate));
        paths.record(id(1), Duration::from_millis(12), false, 0, 0);
        assert!(paths.prefers(id(2), 3, candidate));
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

        let expired = table.expire(ttl, now + ttl);
        assert_eq!(expired, vec![id(2)]);
        assert_eq!(table.len(), 1);
        assert!(table.get(&id(1)).is_some());
    }
}
