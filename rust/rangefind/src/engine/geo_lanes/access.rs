//! Optional sparse masks in geo-tree order. A missing, stale or malformed
//! object must leave the original column/bitmap plan completely intact.
use super::{DocFilterPlan, GeoPlan, GeoTreeRoot, IndexEngine};
use crate::engine::io::inflate_limited;
use crate::error::Error;
use crate::util::bytes::{hex, Bytes};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashSet};
use std::rc::Rc;

#[derive(Clone, Copy)]
struct Group {
    name: &'static str,
    magic: &'static [u8; 4],
    fields: [&'static str; 3],
}
const GROUPS: [Group; 3] = [
    Group {
        name: "access",
        magic: b"RFAX",
        fields: ["wheelchair", "toilets_wheelchair", "payment_contactless"],
    },
    Group {
        name: "service",
        magic: b"RFSV",
        fields: ["delivery", "takeaway", "drive_through"],
    },
    Group {
        name: "amenity",
        magic: b"RFAM",
        fields: ["internet_access", "outdoor_seating", "reservation"],
    },
];
const HEADER: usize = 20;
const STRIDE: usize = 12;
const MAX_ROWS: u64 = 262_144;

struct Access {
    group: Group,
    masks: [u16; 3],
    types: Option<Rc<HashSet<u32>>>,
    data: Bytes,
}

fn word(data: &[u8]) -> u32 {
    u32::from_le_bytes(data[..4].try_into().unwrap())
}

impl Access {
    pub(super) fn covers(&self, field: &str) -> bool {
        (field == "type" && self.types.is_some())
            || self
                .group
                .fields
                .iter()
                .position(|name| *name == field)
                .is_some_and(|i| self.masks[i] != 0)
    }

    pub(super) fn select(&self, root: &GeoTreeRoot) -> Option<BTreeMap<usize, Vec<usize>>> {
        let data = &self.data;
        if root.leaf_size == 0
            || word(&data[8..]) as u64 != root.total
            || word(&data[12..]) as u64 != root.leaf_size
        {
            return None;
        }
        let size = root.leaf_size as usize;
        let mut selected = BTreeMap::<usize, Vec<usize>>::new();
        let mut previous = None;
        for row in data[HEADER..].as_chunks::<STRIDE>().0 {
            let position = word(row) as usize;
            if position as u64 >= root.total || Some(position) <= previous || row[4..10] == [0; 6] {
                return None;
            }
            previous = Some(position);
            let kind = u16::from_le_bytes([row[10], row[11]]) as u32;
            if self
                .types
                .as_ref()
                .is_some_and(|types| !types.contains(&kind))
            {
                continue;
            }
            if self
                .masks
                .iter()
                .zip(row[4..10].as_chunks::<2>().0)
                .all(|(&mask, bits)| mask == 0 || mask & u16::from_le_bytes(*bits) != 0)
            {
                selected
                    .entry(position / size)
                    .or_default()
                    .push(position % size);
            }
        }
        Some(selected)
    }
}

pub(super) struct Selection(Vec<Access>);

impl Selection {
    pub(super) fn covers(&self, field: &str) -> bool {
        self.0.iter().any(|a| a.covers(field))
    }

    // Filters from distinct files must match the same point, even when
    // several different businesses occupy the same spatial leaf.
    pub(super) fn select(&self, root: &GeoTreeRoot) -> Option<BTreeMap<usize, Vec<usize>>> {
        let mut groups = self.0.iter();
        let mut selected = groups.next()?.select(root)?;
        for group in groups {
            let other = group.select(root)?;
            selected.retain(|index, ordinals| {
                let Some(allowed) = other.get(index) else {
                    return false;
                };
                ordinals.retain(|position| allowed.binary_search(position).is_ok());
                !ordinals.is_empty()
            });
        }
        Some(selected)
    }
}

impl IndexEngine {
    pub(super) async fn geo_access(
        &self,
        geo: &GeoPlan,
        plan: Option<&DocFilterPlan>,
    ) -> Option<Selection> {
        if geo.field != "location" || self.options.get("geoAccessIndex") == &Value::Bool(false) {
            return None;
        }
        let plan = plan?;
        let mut groups = GROUPS
            .iter()
            .copied()
            .filter(|group| {
                geo.meta.get(group.name).is_some()
                    && plan
                        .facets
                        .iter()
                        .any(|(field, _)| group.fields.contains(&field.as_str()))
            })
            .peekable();
        // Avoid any new allocations on ordinary searches.
        groups.peek()?;
        let loaded =
            crate::rt::join_all(groups.map(|group| self.load_detail_group(geo, plan, group))).await;
        // Missing groups keep their original predicates in the residual plan.
        let active: Vec<_> = loaded.into_iter().flatten().collect();
        (!active.is_empty()).then_some(Selection(active))
    }

    async fn load_detail_group(
        &self,
        geo: &GeoPlan,
        plan: &DocFilterPlan,
        group: Group,
    ) -> Option<Access> {
        let meta = geo.meta.get(group.name)?;
        if meta["format"] != format!("rf-{}-v1", group.name)
            || meta["root_hash"].as_str()? != geo.meta["directory"]["content_hash"].as_str()?
        {
            return None;
        }
        let mut types = None;
        let mut masks = [0u16; 3];
        for (field, codes) in &plan.facets {
            if field == "type" {
                if codes.is_empty() || codes.contains(&0) || types.replace(codes.clone()).is_some()
                {
                    return None;
                }
                continue;
            }
            let Some(i) = group.fields.iter().position(|name| *name == field) else {
                continue;
            };
            if masks[i] != 0 || codes.is_empty() || codes.iter().any(|&c| !(1..=16).contains(&c)) {
                return None;
            }
            for &code in codes.iter() {
                masks[i] |= 1 << (code - 1);
            }
        }
        if masks == [0; 3] {
            return None;
        }
        let rows = meta["rows"]
            .as_u64()
            .filter(|n| (1..=MAX_ROWS).contains(n))?;
        let length = HEADER as u64 + rows * STRIDE as u64;
        let file = meta["file"].as_str()?;
        let hash = meta["content_hash"].as_str()?;
        if meta["logical_bytes"].as_u64()? != length
            || hash.len() != 64
            || !hash.bytes().all(|b| b.is_ascii_hexdigit())
            || file != format!("geo/{}.{}.bin.gz", group.name, &hash[..24])
        {
            return None;
        }
        let bytes = meta["bytes"].as_u64()?;
        let state = self.geo_state();
        let data = state
            .access
            .get_or_load(file.to_owned(), async {
                let raw = self.io.fetch(&self.url(file)).await?;
                if raw.len() as u64 != bytes || hex(&Sha256::digest(&*raw)) != hash {
                    return Err(Error::new("Invalid geo access checksum"));
                }
                let data = inflate_limited(&raw, length)?;
                if data.len() as u64 != length
                    || &data[..4] != group.magic
                    || word(&data[4..]) != 1
                    || word(&data[16..]) as u64 != rows
                {
                    return Err(Error::new("Invalid geo access header"));
                }
                Ok(data)
            })
            .await
            .ok()?;
        Some(Access {
            group,
            masks,
            types,
            data,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geo::GeoBox;

    fn tree() -> GeoTreeRoot {
        GeoTreeRoot {
            field: "location".into(),
            format: "",
            page_format: "",
            total: 67,
            leaf_size: 32,
            leaf_count: 3,
            levels: 1,
            has_summaries: false,
            bbox: GeoBox::new(0, 0, 0, 0),
            pack_table: vec![],
            leaves: None,
            branches: None,
        }
    }

    fn fixture(rows: &[(u32, [u16; 4])]) -> Access {
        let mut data = b"RFAX".to_vec();
        for n in [1, 67, 32, rows.len() as u32] {
            data.extend(n.to_le_bytes());
        }
        for (position, fields) in rows {
            data.extend(position.to_le_bytes());
            for n in fields {
                data.extend(n.to_le_bytes());
            }
        }
        Access {
            group: GROUPS[0],
            masks: [5, 0, 1],
            types: Some(Rc::new(HashSet::from([7, 10]))),
            data: Bytes::new(data),
        }
    }

    #[test]
    fn groups_intersect_points_and_leave_other_fields_to_the_reader() {
        let row = [1, 0, 1, 7];
        let a = fixture(&[(1, row), (5, row), (32, row)]);
        let mut b = fixture(&[(2, row), (5, row), (33, row)]);
        b.group = GROUPS[1];
        let selected = Selection(vec![a, b]);
        assert!(selected.covers("wheelchair") && selected.covers("delivery"));
        assert!(!selected.covers("takeaway") && !selected.covers("internet_access"));
        assert_eq!(
            selected.select(&tree()).unwrap(),
            BTreeMap::from([(0, vec![5])])
        );
    }

    #[test]
    fn match_all_constraints_on_the_same_point_in_tree_order() {
        let mut access = fixture(&[
            (0, [1, 0, 0, 7]),
            (1, [0, 0, 1, 7]),
            (2, [2, 0, 1, 7]),
            (3, [1, 0, 1, 8]),
            (31, [4, 0, 1, 7]),
            (32, [3, 0, 1, 10]),
            (43, [1, 0, 1, 7]),
            (66, [1, 32768, 1, 7]),
        ]);
        assert_eq!(
            access.select(&tree()).unwrap(),
            BTreeMap::from([(0, vec![31]), (1, vec![0, 11]), (2, vec![2])])
        );
        access.masks[1] = 32768;
        assert_eq!(
            access.select(&tree()).unwrap(),
            BTreeMap::from([(2, vec![2])])
        );
        access.masks[1] = 2;
        assert!(access.select(&tree()).unwrap().is_empty());
    }

    #[test]
    fn reject_the_entire_selection_on_invalid_ordinals_or_tree_mismatch() {
        let row = (32, [1, 0, 1, 7]);
        for bad in [row, (30, row.1), (67, row.1), (33, [0, 0, 0, 7])] {
            assert!(fixture(&[row, bad]).select(&tree()).is_none());
        }
        let mut wrong = tree();
        wrong.leaf_size = 64;
        assert!(fixture(&[row]).select(&wrong).is_none());
    }
}
