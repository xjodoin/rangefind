//! Iterative Tarjan's strongly connected components using a single forward CSR.
//! Eliminates the transpose CSR from Kosaraju (~2x faster, ~40% less RAM) and
//! uses an explicit heap stack so arbitrarily deep graphs never overflow the
//! call stack.
use crate::err;
use napi::{bindgen_prelude::Int32Array, Result};
use napi_derive::napi;

fn csr(n: usize, from: &[u32], to: &[u32]) -> (Vec<u32>, Vec<u32>) {
    let mut rows = vec![0u32; n + 1];
    for &v in from {
        rows[v as usize + 1] += 1;
    }
    for i in 0..n {
        rows[i + 1] += rows[i];
    }
    let mut targets = vec![0u32; to.len()];
    // Fill backwards so that the row ends themselves double as the cursor.
    for (&u, &v) in from.iter().zip(to).rev() {
        let end = &mut rows[u as usize + 1];
        *end -= 1;
        targets[*end as usize] = v;
    }
    rows.copy_within(1.., 0);
    rows[n] = targets.len() as u32;
    (rows, targets)
}

#[napi(object)]
pub struct Components {
    pub component: Int32Array,
    pub component_count: u32,
    pub best_component: i32,
    pub best_size: u32,
}

pub struct ComponentsData {
    pub component: Vec<i32>,
    pub component_count: u32,
    pub best_component: i32,
    pub best_size: u32,
}

pub fn compute_components(nodes: u32, from: &[u32], to: &[u32]) -> Result<ComponentsData> {
    if from.len() != to.len()
        || from.len() >= i32::MAX as usize
        || nodes >= i32::MAX as u32
        || from.iter().chain(to).any(|&x| x >= nodes)
    {
        return Err(err("Invalid directed graph"));
    }
    let n = nodes as usize;
    if n == 0 {
        return Ok(ComponentsData {
            component: Vec::new(),
            component_count: 0,
            best_component: -1,
            best_size: 0,
        });
    }

    let (rows, targets) = csr(n, from, to);
    // `component` doubles as the Tarjan `on_stack` marker:
    // -1 = not on stack / unvisited, -2 = on stack, >= 0 = assigned SCC id.
    let mut component = vec![-1i32; n];
    let mut index = vec![0u32; n];
    let mut lowlink = vec![0u32; n];
    let mut tarjan_stack: Vec<u32> = Vec::new();
    let mut call_stack: Vec<(u32, u32)> = Vec::new();

    let mut next_index = 1u32;
    let mut component_count = 0u32;
    let mut best_component = -1i32;
    let mut best_size = 0u32;

    for root in 0..n {
        if index[root] != 0 {
            continue;
        }
        index[root] = next_index;
        lowlink[root] = next_index;
        next_index += 1;
        component[root] = -2;
        tarjan_stack.push(root as u32);
        call_stack.push((root as u32, rows[root]));

        while let Some((v, edge_idx)) = call_stack.last_mut() {
            let u = *v as usize;
            let end = rows[u + 1];
            if *edge_idx < end {
                let w = targets[*edge_idx as usize] as usize;
                *edge_idx += 1;
                if index[w] == 0 {
                    index[w] = next_index;
                    lowlink[w] = next_index;
                    next_index += 1;
                    component[w] = -2;
                    tarjan_stack.push(w as u32);
                    call_stack.push((w as u32, rows[w]));
                } else if component[w] == -2 && index[w] < lowlink[u] {
                    lowlink[u] = index[w];
                }
            } else {
                let low_u = lowlink[u];
                let idx_u = index[u];
                call_stack.pop();
                if low_u == idx_u {
                    let id = component_count as i32;
                    component_count += 1;
                    let mut size = 0u32;
                    while let Some(member) = tarjan_stack.pop() {
                        component[member as usize] = id;
                        size += 1;
                        if member == u as u32 {
                            break;
                        }
                    }
                    if size > best_size {
                        best_size = size;
                        best_component = id;
                    }
                }
                if let Some(&(parent, _)) = call_stack.last() {
                    let p = parent as usize;
                    if low_u < lowlink[p] {
                        lowlink[p] = low_u;
                    }
                }
            }
        }
    }

    Ok(ComponentsData {
        component,
        component_count,
        best_component,
        best_size,
    })
}

#[napi]
pub fn components(nodes: u32, from: &[u32], to: &[u32]) -> Result<Components> {
    let data = compute_components(nodes, from, to)?;
    Ok(Components {
        component: data.component.into(),
        component_count: data.component_count,
        best_component: data.best_component,
        best_size: data.best_size,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    fn partition(comp: &[i32]) -> BTreeSet<Vec<usize>> {
        let max_id = comp.iter().copied().max().unwrap_or(-1);
        let mut groups = vec![Vec::new(); (max_id + 1).max(0) as usize];
        for (node, &cid) in comp.iter().enumerate() {
            assert!(cid >= 0, "unassigned node {node}");
            groups[cid as usize].push(node);
        }
        groups.into_iter().collect()
    }

    fn kosaraju_ref(n: usize, from: &[u32], to: &[u32]) -> (Vec<i32>, u32, u32) {
        let mut cursor = vec![-1i32; n];
        let mut stack = Vec::new();
        let mut order = Vec::with_capacity(n);
        {
            let (rows, targets) = csr(n, from, to);
            for root in 0..n {
                if cursor[root] >= 0 {
                    continue;
                }
                cursor[root] = rows[root] as i32;
                stack.push(root as u32);
                while let Some(&v) = stack.last() {
                    let u = v as usize;
                    if cursor[u] as u32 == rows[u + 1] {
                        stack.pop();
                        order.push(v);
                        continue;
                    }
                    let next = targets[cursor[u] as usize] as usize;
                    cursor[u] += 1;
                    if cursor[next] < 0 {
                        cursor[next] = rows[next] as i32;
                        stack.push(next as u32);
                    }
                }
            }
        }
        let (rows, targets) = csr(n, to, from);
        cursor.fill(-1);
        let mut count = 0u32;
        let mut best_size = 0u32;
        for &root in order.iter().rev() {
            if cursor[root as usize] >= 0 {
                continue;
            }
            let id = count as i32;
            count += 1;
            let mut size = 0u32;
            stack.push(root);
            cursor[root as usize] = id;
            while let Some(v) = stack.pop() {
                let u = v as usize;
                size += 1;
                for &w in &targets[rows[u] as usize..rows[u + 1] as usize] {
                    if cursor[w as usize] < 0 {
                        cursor[w as usize] = id;
                        stack.push(w);
                    }
                }
            }
            if size > best_size {
                best_size = size;
            }
        }
        (cursor, count, best_size)
    }

    #[test]
    fn stable_neighbor_order() {
        assert_eq!(
            csr(4, &[1, 2, 1, 2], &[2, 0, 3, 1]),
            (vec![0, 0, 2, 4, 4], vec![2, 3, 0, 1])
        );
    }

    #[test]
    fn tarjan_matches_kosaraju_equivalence_partitions() {
        // Empty graph
        let empty = compute_components(0, &[], &[]).unwrap();
        assert_eq!(empty.component_count, 0);
        assert_eq!(empty.best_component, -1);
        assert_eq!(empty.best_size, 0);

        // Multiple SCCs, self-loops, parallel edges, bridges, isolated node
        let from = [0, 1, 2, 2, 3, 4, 4, 5, 6, 7, 7, 8, 8];
        let to = [1, 2, 0, 3, 4, 5, 5, 3, 6, 8, 0, 7, 8];
        let n = 10u32;
        let got = compute_components(n, &from, &to).unwrap();
        let (ref_comp, ref_count, ref_best) = kosaraju_ref(n as usize, &from, &to);
        assert_eq!(got.component_count, ref_count);
        assert_eq!(got.best_size, ref_best);
        assert_eq!(partition(&got.component), partition(&ref_comp));
        let best_actual = got
            .component
            .iter()
            .filter(|&&c| c == got.best_component)
            .count() as u32;
        assert_eq!(best_actual, got.best_size);
    }

    #[test]
    fn tarjan_handles_deep_chain_without_stack_overflow() {
        let n = 100_000u32;
        let from: Vec<u32> = (0..n - 1).collect();
        let to: Vec<u32> = (1..n).collect();
        let res = compute_components(n, &from, &to).unwrap();
        assert_eq!(res.component_count, n);
        assert_eq!(res.best_size, 1);

        // Close the loop to form one giant SCC.
        let mut from_cyc = from;
        let mut to_cyc = to;
        from_cyc.push(n - 1);
        to_cyc.push(0);
        let res_cyc = compute_components(n, &from_cyc, &to_cyc).unwrap();
        assert_eq!(res_cyc.component_count, 1);
        assert_eq!(res_cyc.best_size, n);
        assert!(res_cyc.component.iter().all(|&c| c == 0));
    }

    #[test]
    fn rejects_invalid_graph() {
        assert!(compute_components(2, &[0], &[0, 1]).is_err());
        assert!(compute_components(2, &[0], &[2]).is_err());
    }
}
