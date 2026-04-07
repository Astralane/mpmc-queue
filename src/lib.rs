use std::cell::UnsafeCell;
use std::mem::MaybeUninit;
use std::sync::atomic::{AtomicUsize, Ordering};

// ---------------------------------------------------------------------------
// Trait
// ---------------------------------------------------------------------------

pub trait BoundedQueue<T: Send>: Send + Sync {
    fn new(capacity: usize) -> Self
    where
        Self: Sized;

    /// Push an item into the queue. Blocks if the queue is full.
    fn push(&self, item: T);

    /// Pop an item from the queue. Blocks if the queue is empty.
    fn pop(&self) -> T;

    /// Try to push without blocking. Returns Err(item) if full.
    fn try_push(&self, item: T) -> Result<(), T>;

    /// Try to pop without blocking. Returns None if empty.
    fn try_pop(&self) -> Option<T>;
}

// ---------------------------------------------------------------------------
// Cache-line padding to prevent false sharing between head and tail
// ---------------------------------------------------------------------------

const CACHE_LINE: usize = 128;

#[repr(C)]
struct CachePadded<T> {
    value: T,
    _pad: [u8; CACHE_LINE - std::mem::size_of::<AtomicUsize>()],
}

impl<T> CachePadded<T> {
    fn new(value: T) -> Self {
        // Safety: padding bytes are never read as meaningful data.
        // We zero them so MIRI / valgrind are happy.
        unsafe {
            let mut s = MaybeUninit::<Self>::uninit();
            std::ptr::addr_of_mut!((*s.as_mut_ptr()).value).write(value);
            std::ptr::write_bytes(
                std::ptr::addr_of_mut!((*s.as_mut_ptr())._pad) as *mut u8,
                0,
                CACHE_LINE - std::mem::size_of::<AtomicUsize>(),
            );
            s.assume_init()
        }
    }
}

// ---------------------------------------------------------------------------
// Per-slot state
// ---------------------------------------------------------------------------

struct Slot<T> {
    /// Sequence counter coordinating access to this slot.
    /// For a slot at buffer index `i`:
    ///   - sequence == tail  means "writable by the next producer whose tail CAS lands here"
    ///   - sequence == tail+1 means "readable by the next consumer whose head CAS lands here"
    sequence: AtomicUsize,
    /// The stored value. Only accessed after the CAS on `tail`/`head` grants
    /// exclusive ownership of this slot to exactly one thread.
    value: UnsafeCell<MaybeUninit<T>>,
}

// ---------------------------------------------------------------------------
// MpmcQueue — Vyukov-style bounded MPMC queue
// ---------------------------------------------------------------------------

/// A lock-free bounded MPMC queue based on Dmitry Vyukov's algorithm.
///
/// The capacity is rounded up to the next power of two so that index masking
/// can replace the modulo operation.
pub struct MpmcQueue<T> {
    buffer: Box<[Slot<T>]>,
    mask: usize, // capacity - 1
    head: CachePadded<AtomicUsize>,
    tail: CachePadded<AtomicUsize>,
}

// Safety: The queue synchronises all access to the inner UnsafeCell<T> values
// through atomic CAS operations on `head` and `tail`. A slot's value is only
// written after a producer wins the CAS on `tail` (granting exclusive write
// access), and only read after a consumer wins the CAS on `head` (granting
// exclusive read access). No two threads ever access the same slot's value
// concurrently.
unsafe impl<T: Send> Send for MpmcQueue<T> {}
unsafe impl<T: Send> Sync for MpmcQueue<T> {}

impl<T: Send> BoundedQueue<T> for MpmcQueue<T> {
    fn new(capacity: usize) -> Self {
        assert!(capacity > 0, "capacity must be > 0");
        // Minimum capacity of 2: with capacity=1 the Vyukov sequence protocol
        // breaks because the "readable" and "next-writable" sequence numbers
        // for the same slot become identical.
        let capacity = capacity.next_power_of_two().max(2);
        let mask = capacity - 1;

        let buffer: Vec<Slot<T>> = (0..capacity)
            .map(|i| Slot {
                sequence: AtomicUsize::new(i),
                value: UnsafeCell::new(MaybeUninit::uninit()),
            })
            .collect();

        MpmcQueue {
            buffer: buffer.into_boxed_slice(),
            mask,
            head: CachePadded::new(AtomicUsize::new(0)),
            tail: CachePadded::new(AtomicUsize::new(0)),
        }
    }

    fn push(&self, mut item: T) {
        let mut spin = 0u32;
        loop {
            match self.try_push(item) {
                Ok(()) => return,
                Err(returned) => {
                    item = returned;
                    backoff(&mut spin);
                }
            }
        }
    }

    fn pop(&self) -> T {
        let mut spin = 0u32;
        loop {
            if let Some(val) = self.try_pop() {
                return val;
            }
            backoff(&mut spin);
        }
    }

    fn try_push(&self, item: T) -> Result<(), T> {
        let mut tail = self.tail.value.load(Ordering::Relaxed);
        loop {
            let slot = &self.buffer[tail & self.mask];
            let seq = slot.sequence.load(Ordering::Acquire);
            let diff = seq as isize - tail as isize;

            if diff == 0 {
                // Slot is available for writing — try to claim it.
                match self.tail.value.compare_exchange_weak(
                    tail,
                    tail.wrapping_add(1),
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => {
                        // Safety: we won the CAS on `tail`, so we have
                        // exclusive write access to this slot. No other
                        // producer can target this slot until we advance
                        // the sequence, and no consumer will read it until
                        // the sequence equals tail + 1.
                        unsafe {
                            (*slot.value.get()).write(item);
                        }
                        slot.sequence
                            .store(tail.wrapping_add(1), Ordering::Release);
                        return Ok(());
                    }
                    Err(actual) => tail = actual,
                }
            } else if diff < 0 {
                // Queue is full.
                return Err(item);
            } else {
                // Another producer advanced tail past us — reload.
                tail = self.tail.value.load(Ordering::Relaxed);
            }
        }
    }

    fn try_pop(&self) -> Option<T> {
        let mut head = self.head.value.load(Ordering::Relaxed);
        loop {
            let slot = &self.buffer[head & self.mask];
            let seq = slot.sequence.load(Ordering::Acquire);
            let diff = seq as isize - head.wrapping_add(1) as isize;

            if diff == 0 {
                // Slot has data — try to claim it.
                match self.head.value.compare_exchange_weak(
                    head,
                    head.wrapping_add(1),
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => {
                        // Safety: we won the CAS on `head`, granting
                        // exclusive read access. The producer already
                        // finished writing (the sequence was advanced to
                        // tail+1), and no other consumer can target this
                        // slot until we advance the sequence.
                        let val = unsafe { (*slot.value.get()).assume_init_read() };
                        // Advance sequence by capacity so this slot becomes
                        // writable again in the next "lap".
                        slot.sequence
                            .store(head.wrapping_add(self.mask.wrapping_add(1)), Ordering::Release);
                        return Some(val);
                    }
                    Err(actual) => head = actual,
                }
            } else if diff < 0 {
                // Queue is empty.
                return None;
            } else {
                // Another consumer advanced head past us — reload.
                head = self.head.value.load(Ordering::Relaxed);
            }
        }
    }
}

impl<T> Drop for MpmcQueue<T> {
    fn drop(&mut self) {
        // Drain remaining items so their destructors run.
        let head = *self.head.value.get_mut();
        let tail = *self.tail.value.get_mut();
        for i in head..tail {
            let slot = &self.buffer[i & self.mask];
            // Safety: all items between head and tail have been fully written
            // by producers and not yet consumed. We have &mut self so no
            // concurrent access is possible.
            unsafe {
                (*slot.value.get()).assume_init_drop();
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Back-off helper
// ---------------------------------------------------------------------------

#[inline]
fn backoff(spin: &mut u32) {
    if *spin < 6 {
        for _ in 0..(1 << *spin) {
            std::hint::spin_loop();
        }
        *spin += 1;
    } else {
        std::thread::yield_now();
    }
}

// ===========================================================================
// Tests
// ===========================================================================

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use std::sync::{Arc, Barrier};
    use std::thread;
    use std::time::Duration;

    #[test]
    fn single_thread_push_pop() {
        let q = MpmcQueue::<u64>::new(4);
        q.push(1);
        q.push(2);
        q.push(3);
        assert_eq!(q.pop(), 1);
        assert_eq!(q.pop(), 2);
        assert_eq!(q.pop(), 3);
    }

    #[test]
    fn try_push_full() {
        let q = MpmcQueue::<u64>::new(2);
        assert!(q.try_push(1).is_ok());
        assert!(q.try_push(2).is_ok());
        assert_eq!(q.try_push(3), Err(3));
    }

    #[test]
    fn try_pop_empty() {
        let q = MpmcQueue::<u64>::new(4);
        assert_eq!(q.try_pop(), None);
    }

    #[test]
    fn fifo_order() {
        let q = MpmcQueue::<u64>::new(64);
        for i in 0..50 {
            q.push(i);
        }
        for i in 0..50 {
            assert_eq!(q.pop(), i);
        }
    }

    #[test]
    fn wraps_around() {
        let q = MpmcQueue::<u64>::new(4);
        for round in 0..10u64 {
            let base = round * 4;
            for i in 0..4 {
                q.push(base + i);
            }
            for i in 0..4 {
                assert_eq!(q.pop(), base + i);
            }
        }
    }

    #[test]
    fn concurrent_no_data_loss() {
        const THREADS: usize = 8;
        const OPS_PER_THREAD: usize = 10_000;

        let q = Arc::new(MpmcQueue::<usize>::new(256));
        let barrier = Arc::new(Barrier::new(THREADS * 2));

        let mut producers = Vec::new();
        for t in 0..THREADS {
            let q = Arc::clone(&q);
            let b = Arc::clone(&barrier);
            producers.push(thread::spawn(move || {
                b.wait();
                let start = t * OPS_PER_THREAD;
                for i in start..start + OPS_PER_THREAD {
                    q.push(i);
                }
            }));
        }

        let consumers: Vec<_> = (0..THREADS)
            .map(|_| {
                let q = Arc::clone(&q);
                let b = Arc::clone(&barrier);
                thread::spawn(move || {
                    b.wait();
                    let mut local = Vec::with_capacity(OPS_PER_THREAD);
                    for _ in 0..OPS_PER_THREAD {
                        local.push(q.pop());
                    }
                    local
                })
            })
            .collect();

        for p in producers {
            p.join().unwrap();
        }

        let mut all: Vec<usize> = Vec::new();
        for c in consumers {
            all.extend(c.join().unwrap());
        }

        all.sort();
        let expected: Vec<usize> = (0..THREADS * OPS_PER_THREAD).collect();
        assert_eq!(all, expected, "some values were lost or duplicated");
    }

    #[test]
    fn stress_tiny_capacity() {
        const THREADS: usize = 16;
        const OPS: usize = 5_000;

        let q = Arc::new(MpmcQueue::<usize>::new(2));
        let barrier = Arc::new(Barrier::new(THREADS * 2));

        let mut handles = Vec::new();
        for t in 0..THREADS {
            let q = Arc::clone(&q);
            let b = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                b.wait();
                for i in 0..OPS {
                    q.push(t * OPS + i);
                }
            }));
        }

        let consumers: Vec<_> = (0..THREADS)
            .map(|_| {
                let q = Arc::clone(&q);
                let b = Arc::clone(&barrier);
                thread::spawn(move || {
                    b.wait();
                    let mut local = Vec::with_capacity(OPS);
                    for _ in 0..OPS {
                        local.push(q.pop());
                    }
                    local
                })
            })
            .collect();

        for h in handles {
            h.join().unwrap();
        }

        let mut all = HashSet::new();
        for c in consumers {
            for v in c.join().unwrap() {
                assert!(all.insert(v), "duplicate value: {v}");
            }
        }
        assert_eq!(all.len(), THREADS * OPS);
    }

    #[test]
    fn push_blocks_when_full_then_completes() {
        // Fill the queue, then spawn a producer that must wait.
        let q = Arc::new(MpmcQueue::<u64>::new(2));
        q.push(1);
        q.push(2);
        // Queue is now full (capacity = 2).

        let q2 = Arc::clone(&q);
        let producer = thread::spawn(move || {
            q2.push(99); // spins until consumer pops
        });

        // Let producer spin a bit, then free a slot.
        thread::sleep(Duration::from_millis(10));
        assert_eq!(q.pop(), 1);
        producer.join().unwrap();
        // The remaining items: 2 (original) and 99 (newly pushed).
        let a = q.pop();
        let b = q.pop();
        assert!(
            (a == 2 && b == 99) || (a == 99 && b == 2),
            "unexpected values: {a}, {b}"
        );
    }

    #[test]
    fn pop_blocks_when_empty_then_completes() {
        let q = Arc::new(MpmcQueue::<u64>::new(4));
        let q2 = Arc::clone(&q);

        let consumer = thread::spawn(move || q2.pop());

        thread::sleep(Duration::from_millis(10));
        q.push(7);
        let val = consumer.join().unwrap();
        assert_eq!(val, 7);
    }

    #[test]
    fn drop_cleans_up_remaining_items() {
        static DROP_COUNT: AtomicUsize = AtomicUsize::new(0);

        #[derive(Debug)]
        struct Droppable(u32);
        impl Drop for Droppable {
            fn drop(&mut self) {
                DROP_COUNT.fetch_add(1, Ordering::Relaxed);
            }
        }

        DROP_COUNT.store(0, Ordering::Relaxed);
        {
            let q = MpmcQueue::<Droppable>::new(8);
            q.push(Droppable(1));
            q.push(Droppable(2));
            q.push(Droppable(3));
        }
        assert_eq!(DROP_COUNT.load(Ordering::Relaxed), 3);
    }

    #[test]
    fn capacity_rounds_to_power_of_two() {
        let q = MpmcQueue::<u64>::new(3);
        // Internal capacity is 4 (next power of two).
        assert!(q.try_push(1).is_ok());
        assert!(q.try_push(2).is_ok());
        assert!(q.try_push(3).is_ok());
        assert!(q.try_push(4).is_ok());
        assert!(q.try_push(5).is_err());
    }

    #[test]
    fn asymmetric_many_producers_few_consumers() {
        const PRODUCERS: usize = 8;
        const CONSUMERS: usize = 2;
        const OPS: usize = 10_000;
        let total = PRODUCERS * OPS;
        let per_consumer = total / CONSUMERS;

        let q = Arc::new(MpmcQueue::<usize>::new(64));
        let barrier = Arc::new(Barrier::new(PRODUCERS + CONSUMERS));

        let mut handles = Vec::new();
        for t in 0..PRODUCERS {
            let q = Arc::clone(&q);
            let b = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                b.wait();
                for i in 0..OPS {
                    q.push(t * OPS + i);
                }
            }));
        }

        let consumers: Vec<_> = (0..CONSUMERS)
            .map(|_| {
                let q = Arc::clone(&q);
                let b = Arc::clone(&barrier);
                thread::spawn(move || {
                    b.wait();
                    let mut local = Vec::with_capacity(per_consumer);
                    for _ in 0..per_consumer {
                        local.push(q.pop());
                    }
                    local
                })
            })
            .collect();

        for h in handles {
            h.join().unwrap();
        }

        let mut all = HashSet::new();
        for c in consumers {
            for v in c.join().unwrap() {
                assert!(all.insert(v), "duplicate value: {v}");
            }
        }
        assert_eq!(all.len(), total);
    }
}
