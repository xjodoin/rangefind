//! Bounded traversal of the term dictionary as an implicit prefix tree.
//! Keep the edit rows for one path. Adjacent terms often share a prefix,
//! but correctness also holds for unsorted shards and shard boundaries.
const LIMIT: usize = 32; // Maximum Unicode scalar values in a typo token.

pub(super) struct Traversal {
    query: Vec<char>,
    path: [char; LIMIT],
    depth: usize,
    rejected: bool,
    rows: [[u8; LIMIT + 1]; LIMIT + 1],
    edits: u8,
}

impl Traversal {
    pub(super) fn new(query: &str, edits: u32) -> Self {
        let mut rows = [[0; LIMIT + 1]; LIMIT + 1];
        rows[0] = std::array::from_fn(|i| i as u8);
        Self {
            query: query.chars().collect(),
            path: ['\0'; LIMIT],
            depth: 0,
            rejected: false,
            rows,
            edits: edits as u8,
        }
    }

    // Use the same Unicode-scalar optimal-string-alignment recurrence as the
    // final scorer. Row minima cannot decrease. A transposition two rows back
    // costs one edit, and one intervening row raises the minimum by at most
    // one. Thus a failed prefix excludes every completion, including each
    // candidate + suffix that the correction code would otherwise try.
    pub(super) fn possible(&mut self, term: &str) -> bool {
        let mut depth = 0;
        let mut shared = true;
        for unit in term.chars() {
            if depth == LIMIT {
                return false;
            }
            if shared && depth < self.depth && self.path[depth] == unit {
                depth += 1;
                if depth == self.depth && self.rejected {
                    return false;
                }
                continue;
            }
            shared = false;
            self.path[depth] = unit;
            depth += 1;
            self.depth = depth;
            self.rejected = false;
            let (prior, rest) = self.rows.split_at_mut(depth);
            let prev = &prior[depth - 1];
            let current = &mut rest[0];
            current[0] = depth as u8;
            let mut best = current[0];
            for j in 1..=self.query.len() {
                let cost = u8::from(self.query[j - 1] != unit);
                let mut distance = (prev[j] + 1)
                    .min(current[j - 1] + 1)
                    .min(prev[j - 1] + cost);
                if depth > 1
                    && j > 1
                    && self.query[j - 2] == unit
                    && self.query[j - 1] == self.path[depth - 2]
                {
                    distance = distance.min(prior[depth - 2][j - 2] + 1);
                }
                current[j] = distance;
                best = best.min(distance);
            }
            if best > self.edits {
                self.rejected = true;
                return false;
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::typo::best_main_index_typo_distance;
    #[test]
    fn possible_includes_every_accepted_surface() {
        let mut terms = vec![
            "restaurant",
            "restuarant",
            "restau",
            "rest",
            "restaure",
            "restauration",
            "pharmacie",
            "pharmcaie",
            "pharmaci",
            "abc",
            "abcd",
            "xyz",
            "xyza",
            "xyzaa",
            "𐐀ab",
            "𐐀ac",
            "東京都",
            "東京",
            "京都",
            "école",
            "éocle",
            "enseign",
            "enseignement",
            "enseignements",
        ];
        terms.sort();
        for query in &terms {
            for budget in 1..=3 {
                let mut traversal = Traversal::new(query, budget);
                for term in terms.iter().chain(terms.iter().rev()) {
                    let distance = best_main_index_typo_distance(query, term, budget).distance;
                    assert!(
                        traversal.possible(term) || distance > budget,
                        "rejected {query} -> {term} with budget {budget}"
                    );
                }
            }
        }
    }
    #[test]
    fn rejects_whole_subtree_and_recovers_previous_prefix() {
        let mut traversal = Traversal::new("abcde", 1);
        assert!(!traversal.possible("abxy"));
        assert!(!traversal.possible("abxyz"));
        assert!(traversal.possible("ab"));
        assert!(traversal.possible("abdce"));
        assert!(!traversal.possible("zzzz"));
        assert!(traversal.possible("abcde"));
    }
}
