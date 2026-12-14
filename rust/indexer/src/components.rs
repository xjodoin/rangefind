//! Iterative Kosaraju in source order. Drop the forward CSR before building
//! its transpose and reuse the search stack and cursor column on pass two.
use crate::err;
use napi::{bindgen_prelude::Int32Array, Result};
use napi_derive::napi;

fn csr(n: usize, from: &[u32], to: &[u32]) -> (Vec<u32>, Vec<u32>) {
    let mut rows = vec![0; n + 1];
    for &v in from {
        rows[v as usize + 1] += 1
    }
    for i in 0..n {
        rows[i + 1] += rows[i]
    }
    let mut targets = vec![0; to.len()];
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

#[napi]
pub fn components(nodes: u32, from: &[u32], to: &[u32]) -> Result<Components> {
    if from.len() != to.len()
        || from.len() >= i32::MAX as usize
        || nodes >= i32::MAX as u32
        || from.iter().chain(to).any(|&x| x >= nodes)
    {
        return Err(err("Invalid directed graph"));
    }
    let n = nodes as usize;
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
    let mut component_count = 0;
    let mut best_component = -1;
    let mut best_size = 0;
    for &root in order.iter().rev() {
        if cursor[root as usize] >= 0 {
            continue;
        }
        let id = component_count as i32;
        component_count += 1;
        let mut size = 0;
        stack.push(root);
        cursor[root as usize] = id;
        while let Some(v) = stack.pop() {
            let u = v as usize;
            size += 1;
            for &w in &targets[rows[u] as usize..rows[u + 1] as usize] {
                if cursor[w as usize] < 0 {
                    cursor[w as usize] = id;
                    stack.push(w)
                }
            }
        }
        if size > best_size {
            best_size = size;
            best_component = id
        }
    }
    Ok(Components {
        component: cursor.into(),
        component_count,
        best_component,
        best_size,
    })
}

#[cfg(test)]
mod tests {
    #[test]
    fn stable_neighbor_order() {
        assert_eq!(
            super::csr(4, &[1, 2, 1, 2], &[2, 0, 3, 1]),
            (vec![0, 0, 2, 4, 4], vec![2, 3, 0, 1])
        );
    }
}
