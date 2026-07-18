//! Counting global allocator for the memory-per-book benchmark measurement
//! (§13 of `docs/ARCHITECTURE.md`). Compiled only behind the `memprof`
//! Cargo feature — a global allocator wrapper is process-wide overhead on
//! every allocation, so it must never be paid by a normal build or a
//! correctness test run.
//!
//! Wraps `std::alloc::System`, tracking live (currently-allocated) and peak
//! bytes across the whole process via atomics. `obre bench` installs this as
//! `#[global_alloc]` (only when built with `--features memprof`), runs a
//! representative workload, and divides the observed bytes by the engine's
//! `resting_order_count()` to report bytes-per-resting-order — the
//! architecture's specified measurement, cross-checked against the
//! analytical structural estimate (`resting_order_count * size_of::<OrderSlot>()`
//! as a lower bound; see `obre bench`'s output for the full breakdown).
//!
//! `alloc_zeroed`/`realloc` are not overridden: `GlobalAlloc`'s default
//! implementations for both route through `alloc`/`dealloc`, so every byte
//! is still counted without duplicating that logic here.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

static LIVE_BYTES: AtomicUsize = AtomicUsize::new(0);
static PEAK_BYTES: AtomicUsize = AtomicUsize::new(0);

/// Install as `#[global_alloc]` to enable tracking for the whole process.
pub struct CountingAllocator;

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = System.alloc(layout);
        if !ptr.is_null() {
            let live = LIVE_BYTES.fetch_add(layout.size(), Ordering::Relaxed) + layout.size();
            PEAK_BYTES.fetch_max(live, Ordering::Relaxed);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        System.dealloc(ptr, layout);
        LIVE_BYTES.fetch_sub(layout.size(), Ordering::Relaxed);
    }
}

/// Current live and all-time-peak byte counts since process start (or the
/// last `reset_peak`).
pub fn snapshot() -> (usize, usize) {
    (
        LIVE_BYTES.load(Ordering::Relaxed),
        PEAK_BYTES.load(Ordering::Relaxed),
    )
}

/// Reset the peak counter to the current live count, so a subsequent
/// measurement window reports peak-*during-that-window* rather than
/// peak-since-process-start (which would include CLI/arg-parsing/ingest
/// allocations ahead of the timed workload).
pub fn reset_peak() {
    PEAK_BYTES.store(LIVE_BYTES.load(Ordering::Relaxed), Ordering::Relaxed);
}
