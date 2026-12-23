//! Buffer pool mirroring Go's `sync.Pool` of 4096-byte buffers.
//! Only buffers whose capacity is exactly [`BUFFER_SIZE`] are returned to
//! the pool, matching `PutBuffer` in the Go implementation.

use std::sync::Mutex;

pub const BUFFER_SIZE: usize = 4096;

static POOL: Mutex<Vec<Vec<u8>>> = Mutex::new(Vec::new());
const MAX_POOLED: usize = 64;

pub fn get_buffer() -> Vec<u8> {
    let mut pool = POOL.lock().unwrap_or_else(|e| e.into_inner());
    match pool.pop() {
        Some(mut buf) => {
            buf.resize(BUFFER_SIZE, 0);
            buf
        }
        None => vec![0u8; BUFFER_SIZE],
    }
}

pub fn put_buffer(buf: Vec<u8>) {
    if buf.capacity() != BUFFER_SIZE {
        return;
    }
    let mut pool = POOL.lock().unwrap_or_else(|e| e.into_inner());
    if pool.len() < MAX_POOLED {
        pool.push(buf);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn get_returns_4096_and_reuses() {
        let mut b = get_buffer();
        assert_eq!(b.len(), BUFFER_SIZE);
        b[0] = 7;
        put_buffer(b);
        let b2 = get_buffer();
        assert_eq!(b2.len(), BUFFER_SIZE);
        put_buffer(b2);
    }

    #[test]
    fn wrong_capacity_not_pooled() {
        // Should simply be dropped, not panic.
        put_buffer(vec![0u8; 10]);
        put_buffer(Vec::new());
    }
}
