// Copyright (c) 2024-2026, Daily
// SPDX-License-Identifier: BSD-2-Clause

//! Process-wide unique identifiers for frames and processors.

use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_ID: AtomicU64 = AtomicU64::new(0);

/// Return an identifier that is unique within this process.
///
/// Identifiers increase monotonically, so a larger value was allocated later.
pub fn obj_id() -> u64 {
    NEXT_ID.fetch_add(1, Ordering::Relaxed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_are_unique_and_increasing() {
        let a = obj_id();
        let b = obj_id();
        assert!(b > a);
    }
}
