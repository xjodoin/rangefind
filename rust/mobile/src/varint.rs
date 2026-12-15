pub fn var(input: &mut &[u8]) -> Option<u64> {
    let mut n = 0;
    for shift in (0..64).step_by(7) {
        let (&v, rest) = input.split_first()?;
        *input = rest;
        if shift == 63 && v > 1 {
            return None;
        }
        n |= u64::from(v & 127) << shift;
        if v < 128 {
            return Some(n);
        }
    }
    None
}
pub fn put(out: &mut Vec<u8>, mut n: u64) {
    while n >= 128 {
        out.push(n as u8 | 128);
        n >>= 7;
    }
    out.push(n as u8);
}
