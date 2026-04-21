//! ==============================================================================
//! ZERO-COST HUGEPAGE BUMP ALLOCATOR (TLB Bypass)
//! ==============================================================================
//!
//! This module implements a custom memory arena backed directly by Linux 2MB 
//! physical HugePages. It entirely bypasses the standard glibc/jemalloc heap.
//!
//! # ARCHITECTURAL GUARANTEES:
//! 
//! * **TLB Miss Elimination:** By forcing the OS to allocate a contiguous 2MB 
//!   physical page, the CPU Translation Lookaside Buffer (TLB) only needs a 
//!   single entry to map the entire order book, eliminating costly page walks.
//! * **O(1) Bump Allocation:** Memory allocation during initialization is reduced 
//!   to a simple pointer addition. There is zero runtime allocation overhead.
//! * **Cache-Line Alignment:** Forces structural alignment to power-of-two 
//!   boundaries, preventing structs from straddling 64-byte L1 cache lines.
//! * **Safe Hot-Swapping:** Implements `Drop` with `munmap`, ensuring that when 
//!   the TCP Recovery core hot-swaps a fresh arena, the old physical memory is 
//!   cleanly returned to the OS kernel without leaking HugePages.
//! 
//! ==============================================================================

use libc::{mmap, munmap, MAP_ANONYMOUS, MAP_FAILED, MAP_HUGETLB, MAP_PRIVATE, PROT_READ, PROT_WRITE};
use std::ptr;

pub struct HugePageArena {
    st: *mut u8,
    off: usize,
    cap: usize,
}

impl HugePageArena {
    pub fn new_2mb() -> Self {
        let cap = 2 * 1024 * 1024; 
        unsafe {
            let p = mmap(
                ptr::null_mut(),
                cap,
                PROT_READ | PROT_WRITE,
                MAP_PRIVATE | MAP_ANONYMOUS | MAP_HUGETLB,
                -1,
                0,
            );

            if p == MAP_FAILED {
                panic!(
                    "CRITICAL: HugePages not allocated.\nRun: `sudo sysctl -w vm.nr_hugepages=128`"
                );
            }

            HugePageArena {
                st: p as *mut u8,
                off: 0,
                cap,
            }
        }
    }

    #[inline(always)]
    pub fn allocate_bytes(&mut self, sz: usize, al: usize) -> *mut u8 {
        let c_p = self.st as usize + self.off;
        let a_p = (c_p + al - 1) & !(al - 1);
        let pad = a_p - c_p;

        if self.off + pad + sz > self.cap {
            panic!("Arena OOM. Increase HugePage count.");
        }

        self.off += pad + sz;
        a_p as *mut u8
    }
}

impl Drop for HugePageArena {
    fn drop(&mut self) {
        unsafe {
            if !self.st.is_null() && self.st as *mut libc::c_void != MAP_FAILED {
                munmap(self.st as *mut libc::c_void, self.cap);
            }
        }
    }
}

unsafe impl Send for HugePageArena {}