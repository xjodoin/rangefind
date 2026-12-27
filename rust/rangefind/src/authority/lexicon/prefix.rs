//! Bounded, acyclic RFLP v2 prefix transducer. A terminal emits a page
//! ordinal. Outputs are monotone, so a prefix selects one page interval.
//! Edge labels are UTF-8 byte slices, not necessarily character-aligned.
use super::{AuthorityLexiconSegmentEntry, Checksum, Pointer};
use crate::error::{Error, Result};
use crate::util::bytes::{hex, Reader};
use crate::util::jsstr::cmp16;
use std::rc::Rc;

#[derive(Debug, Default)]
struct Node {
    start: u16,
    end: u16,
    first: u16,
    limit: u16,
    after: u16,
    terminal: bool,
}

#[derive(Debug, Default)]
pub(super) struct Transducer {
    nodes: Vec<Node>,
    labels: Vec<u8>,
}

fn invalid() -> Error {
    Error::new("Malformed Rangefind autocomplete prefix transducer")
}

impl Transducer {
    pub(super) fn heap_bytes(&self) -> usize {
        self.nodes.capacity() * std::mem::size_of::<Node>() + self.labels.capacity()
    }

    fn node(
        &mut self,
        input: &mut Reader<'_>,
        path: &mut Vec<u8>,
        names: &mut Vec<String>,
        last: &mut String,
        terminals: &mut usize,
    ) -> Result<()> {
        let header = input.varint();
        let len = (header >> 2) as usize;
        let flag = header & 3;
        let depth = path.len();
        if self.nodes.len() >= 1024 || input.eof() || flag == 3 || len == 0 || len > 96usize.saturating_sub(depth) || depth >= 96 {
            return Err(invalid());
        }
        let label = input.take(len);
        if label.len() != len {
            return Err(invalid());
        }
        path.extend(label);
        let start = self.labels.len() as u16;
        self.labels.extend(label);
        let index = self.nodes.len();
        let first = if flag == 1 {
            names.len().checked_sub(1).ok_or_else(invalid)?
        } else {
            names.len()
        };
        self.nodes.push(Node {
            start,
            end: self.labels.len() as u16,
            first: first as u16,
            terminal: flag != 0,
            ..Node::default()
        });
        if flag != 0 {
            let name = std::str::from_utf8(path).map_err(|_| invalid())?;
            *terminals += 1;
            if *terminals > 512 || !name.starts_with("s|") || !cmp16(last, name).is_lt() {
                return Err(invalid());
            }
            last.clear();
            last.push_str(name);
            if flag == 2 {
                names.push(name.to_owned());
            }
        }
        let count = input.varint();
        if count > 256 || (flag == 0 && count < 2) {
            return Err(invalid());
        }
        let mut seen = [false; 256];
        for _ in 0..count {
            let edge = self.labels.len();
            self.node(input, path, names, last, terminals)?;
            if std::mem::replace(&mut seen[self.labels[edge] as usize], true) {
                return Err(invalid());
            }
        }
        // A page may span sibling branches. The first terminal in this
        // subtree can therefore reuse the preceding branch's pointer.
        if flag == 0 {
            self.nodes[index].first = self.nodes[index + 1].first;
        }
        self.nodes[index].after = self.nodes.len() as u16;
        self.nodes[index].limit = names.len() as u16;
        path.truncate(depth);
        Ok(())
    }

    pub(super) fn pages(&self, prefix: &str) -> std::ops::Range<usize> {
        let mut rest = prefix.as_bytes();
        let mut i = 0;
        let mut limit = self.nodes.len();
        let mut first = None;
        while i < limit {
            let node = &self.nodes[i];
            let label = &self.labels[node.start as usize..node.end as usize];
            if label.starts_with(rest) {
                return first.unwrap_or(node.first as usize)..node.limit as usize;
            }
            if let Some(suffix) = rest.strip_prefix(label) {
                if node.terminal {
                    first.get_or_insert(node.first as usize);
                }
                rest = suffix;
                limit = node.after as usize;
                i += 1;
            } else {
                i = node.after as usize;
            }
        }
        first.map_or(0..0, |index| index..index + 1)
    }

    pub(super) fn read<S: AsRef<str>>(
        bytes: &[u8],
        packs: &[S],
    ) -> Result<(Self, Vec<AuthorityLexiconSegmentEntry>)> {
        let mut input = Reader::at(bytes, 5);
        let count = input.varint();
        if !(1..=512).contains(&count) {
            return Err(invalid());
        }
        let mut tree = Self::default();
        let mut names = Vec::with_capacity(count as usize);
        tree.node(
            &mut input,
            &mut Vec::new(),
            &mut names,
            &mut String::new(),
            &mut 0,
        )?;
        if count != names.len() as u64 {
            return Err(invalid());
        }
        let mut entries = Vec::with_capacity(names.len());
        for shard in names {
            let max_rank = input.varint();
            let count = input.varint();
            let pack_index = usize::try_from(input.varint()).map_err(|_| invalid())?;
            let pack = packs
                .get(pack_index)
                .map(AsRef::as_ref)
                .filter(|s| !s.is_empty())
                .ok_or_else(invalid)?;
            let offset = input.varint();
            let length = input.varint();
            let logical = input.varint();
            let digest = input.take(32);
            if count == 0
                || length == 0
                || logical == 0
                || digest.len() != 32
                || offset.checked_add(length).is_none()
            {
                return Err(invalid());
            }
            let entry = Pointer {
                pack: Rc::from(pack),
                offset,
                length,
                logical_length: Some(logical),
                checksum: Some(Checksum {
                    algorithm: Rc::from("sha256"),
                    value: Rc::from(hex(digest)),
                }),
                checksum_row: None,
            };
            entries.push(AuthorityLexiconSegmentEntry {
                shard,
                count,
                max_rank,
                entry,
            });
        }
        if input.pos != bytes.len() {
            return Err(invalid());
        }
        Ok((tree, entries))
    }
}

#[cfg(test)]
mod tests {
    use super::super::SegmentLookup;

    fn sample() -> Vec<u8> {
        // s|a, s|b share page one. s|c starts the next page.
        let mut raw = b"RFLP\x02\x02\x08s|\x03\x06a\x00\x05b\x00\x06c\x00".to_vec();
        for offset in [0, 20] {
            raw.extend([7, 3, 0, offset, 20, 40]);
            raw.extend([0; 32]);
        }
        raw
    }

    #[test]
    fn compact_prefixes_select_only_their_shared_pages() {
        let segment = SegmentLookup::parse(&sample(), &["pack"]).unwrap();
        let offsets = |q: &str| {
            segment
                .matching(q)
                .map(|v| v.entry.offset)
                .collect::<Vec<_>>()
        };
        assert_eq!(offsets("s|"), [0, 20]);
        assert_eq!(offsets("s|b"), [0]);
        assert_eq!(offsets("s|cde"), [20]);
        assert!(offsets("s|missing").is_empty());
    }

    #[test]
    fn malformed_prefixes_fail_closed() {
        let mut raw = sample();
        for n in 0..raw.len() {
            assert!(SegmentLookup::parse(&raw[..n], &["pack"]).is_err());
        }
        assert!(SegmentLookup::parse(&raw, &[""]).is_err());
        raw[10] = 5;
        assert!(SegmentLookup::parse(&raw, &["pack"]).is_err());
        raw[10] = 6;
        raw[14] = b'a';
        assert!(SegmentLookup::parse(&raw, &["pack"]).is_err());
    }
}
