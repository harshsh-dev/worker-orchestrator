//! Dead letters without a store: the most recent ones, kept in memory.

use std::collections::{BTreeMap, HashMap};

use wo_core::{DeadLetter, TaskId};
use wo_store::{DeadLetterEntry, DeadLetterQuery};

/// Dead letters and replay lineage, oldest failure first, up to a limit.
pub struct MemoryDeadLetters {
    letters: BTreeMap<(u64, TaskId), DeadLetterEntry>,
    /// When each one failed, to find it by id.
    failed_at: HashMap<TaskId, u64>,
    /// Replay → the dead letter it was made from.
    replay_of: HashMap<TaskId, TaskId>,
    /// Most dead letters kept; the oldest go first.
    cap: usize,
}

impl MemoryDeadLetters {
    pub fn new(cap: usize) -> Self {
        Self {
            letters: BTreeMap::new(),
            failed_at: HashMap::new(),
            replay_of: HashMap::new(),
            cap,
        }
    }

    pub fn add(&mut self, letter: DeadLetter) {
        if self.failed_at.contains_key(&letter.id) {
            return;
        }
        let key = (letter.failed_at_ms, letter.id);
        self.failed_at.insert(letter.id, letter.failed_at_ms);
        let replay_of = self.replay_of.get(&letter.id).copied();
        self.letters.insert(
            key,
            DeadLetterEntry {
                letter,
                replays: Vec::new(),
                replay_of,
            },
        );
        self.trim(0);
    }

    /// Drops the oldest ones over the cap, and those that failed before `before_ms`.
    fn trim(&mut self, before_ms: u64) {
        loop {
            let over = self.letters.len() > self.cap;
            let Some(oldest) = self.letters.first_entry() else {
                return;
            };
            if !over && oldest.key().0 >= before_ms {
                return;
            }
            let e = oldest.remove();
            self.failed_at.remove(&e.letter.id);
            for r in &e.replays {
                self.replay_of.remove(r);
            }
        }
    }

    pub fn list(&self, q: &DeadLetterQuery) -> Vec<DeadLetterEntry> {
        let from = q
            .after
            .map_or(std::ops::Bound::Unbounded, std::ops::Bound::Excluded);
        self.letters
            .range((from, std::ops::Bound::Unbounded))
            .map(|(_, e)| e)
            .filter(|e| q.matches(e))
            .take(q.limit)
            .cloned()
            .collect()
    }

    pub fn get(&self, id: TaskId) -> Option<DeadLetterEntry> {
        let at = self.failed_at.get(&id)?;
        self.letters.get(&(*at, id)).cloned()
    }

    pub fn record_replay(&mut self, original: TaskId, replay: TaskId) {
        let letter = self
            .failed_at
            .get(&original)
            .and_then(|at| self.letters.get_mut(&(*at, original)));
        if let Some(e) = letter
            && !self.replay_of.contains_key(&replay)
        {
            e.replays.push(replay);
            self.replay_of.insert(replay, original);
        }
    }

    pub fn replay_of(&self, id: TaskId) -> Option<TaskId> {
        self.replay_of.get(&id).copied()
    }

    /// Drops those that failed before `before_ms`.
    pub fn purge(&mut self, before_ms: u64) {
        self.trim(before_ms);
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.letters.len()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use wo_core::SubmitRequest;

    fn letter(at: u64, error: &str) -> DeadLetter {
        DeadLetter {
            id: TaskId::new_v4(),
            queue: "q".into(),
            graph: false,
            error: Some(error.into()),
            attempts: 1,
            created_at_ms: at,
            failed_at_ms: at,
            request: SubmitRequest::default(),
        }
    }

    fn query() -> DeadLetterQuery {
        DeadLetterQuery {
            queue: "q".into(),
            limit: 100,
            ..DeadLetterQuery::default()
        }
    }

    #[test]
    fn keeps_the_newest_up_to_the_cap() {
        let mut m = MemoryDeadLetters::new(2);
        let (a, b, c) = (letter(1, "x"), letter(2, "x"), letter(3, "x"));
        let (a_id, c_id) = (a.id, c.id);
        m.add(a);
        let replay = TaskId::new_v4();
        m.record_replay(a_id, replay);
        assert_eq!(m.replay_of(replay), Some(a_id));
        m.add(b);
        m.add(c.clone());
        m.add(c); // a second time changes nothing
        assert_eq!(m.len(), 2);
        assert!(m.get(a_id).is_none());
        assert_eq!(m.replay_of(replay), None, "lineage goes with it");
        assert!(m.get(c_id).is_some());
    }

    #[test]
    fn lists_by_filter_and_page() {
        let mut m = MemoryDeadLetters::new(100);
        let letters: Vec<_> = (0..10)
            .map(|i| letter(i, if i % 2 == 0 { "Timeout" } else { "refused" }))
            .collect();
        for l in &letters {
            m.add(l.clone());
        }
        let ids = |v: Vec<DeadLetterEntry>| v.into_iter().map(|e| e.letter.id).collect::<Vec<_>>();
        let all = ids(m.list(&query()));
        assert_eq!(all, letters.iter().map(|l| l.id).collect::<Vec<_>>());
        let timeouts = m.list(&DeadLetterQuery {
            error: Some("timeout".into()),
            since_ms: Some(2),
            until_ms: Some(8),
            ..query()
        });
        assert_eq!(
            timeouts
                .iter()
                .map(|e| e.letter.failed_at_ms)
                .collect::<Vec<_>>(),
            [2, 4, 6]
        );
        let page = m.list(&DeadLetterQuery {
            limit: 3,
            after: Some((letters[4].failed_at_ms, letters[4].id)),
            ..query()
        });
        assert_eq!(ids(page), all[5..8]);
        assert!(
            m.list(&DeadLetterQuery {
                queue: "other".into(),
                ..query()
            })
            .is_empty()
        );

        m.record_replay(letters[0].id, TaskId::new_v4());
        m.record_replay(TaskId::new_v4(), TaskId::new_v4()); // no such letter
        let replayed = m.list(&DeadLetterQuery {
            replayed: Some(true),
            ..query()
        });
        assert_eq!(ids(replayed), [letters[0].id]);
        assert_eq!(
            m.list(&DeadLetterQuery {
                replayed: Some(false),
                ..query()
            })
            .len(),
            9
        );
    }

    #[test]
    fn a_failed_replay_knows_its_original_and_old_ones_are_purged() {
        let mut m = MemoryDeadLetters::new(100);
        let first = letter(1, "x");
        let first_id = first.id;
        m.add(first);
        let mut again = letter(5, "x");
        m.record_replay(first_id, again.id);
        m.record_replay(first_id, again.id); // once only
        again.created_at_ms = 4;
        let again_id = again.id;
        m.add(again);
        assert_eq!(m.get(again_id).unwrap().replay_of, Some(first_id));
        assert_eq!(m.get(first_id).unwrap().replays, [again_id]);
        m.purge(3);
        assert!(m.get(first_id).is_none());
        assert!(m.get(again_id).is_some());
    }
}
