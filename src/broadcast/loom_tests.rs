//! Small models of broadcast protocols.
//! Cursor assertions check cell protection without tracking payload accesses.

use super::*;
use crate::sync::atomic::AtomicUsize;
use loom::thread;

const CAPACITY: usize = 1;

fn broadcast() -> Broadcast<usize> {
    broadcast_with_slots(1)
}

fn broadcast_with_slots(consumer_slots: usize) -> Broadcast<usize> {
    let config = BroadcastConfig {
        capacity: CAPACITY,
        producer_slots: 1,
        consumer_slots,
    };
    let layout = QueueLayout::new::<usize>(&config).unwrap();
    let region = Region::alloc(NonZeroUsize::new(layout.total).unwrap()).unwrap();
    // SAFETY: fresh heap allocation, initialized once with this queue layout.
    let queue = unsafe { SharedQueue::create_in_region::<usize>(&region, &config, 0) }.unwrap();
    Broadcast::from_queue(queue)
}

// Tests the publication-based double-sample join handshake. A racing consumer
// must either start past earlier publications or install a limit that prevents
// the producer from overwriting its unread cell, including while a guard is held.
#[test]
fn joining_consumer_protects_unread_cell() {
    loom::model(|| {
        let broadcast = broadcast();
        let mut producer = broadcast.producer().unwrap();
        let writer = thread::spawn(move || {
            // The first write establishes a frontier while the consumer joins.
            assert!(producer.try_write(0).is_ok());
            // Capacity one: a second write would reuse the same physical cell.
            let _ = producer.try_write(1);
        });

        // Join while the producer can publish either value.
        let mut consumer = broadcast.consumer().unwrap();
        let next = consumer.core.next_for_lane(0);
        // If data is available, hold the guard until writing finishes.
        // Do not dereference the payload: cursor checks detect an overwrite
        // without introducing a data race if the protocol is broken.
        let guard = consumer.try_reserve_read();
        writer.join().unwrap();

        // Joining must either skip earlier publications or constrain the writer.
        // Completing the writer makes this sample observe its final cursor.
        let lane = broadcast.shared_queue.producer_lanes().next().unwrap();
        let published = lane.published();
        assert!(published >= next, "publication precedes the join position");
        assert!(
            published - next <= CAPACITY,
            "producer overwrote an unread cell"
        );

        // Only dropping the guard may release the cell through consumer progress.
        drop(guard);
    });
}

// Tests the release/acquire producer ownership handover. A replacement that
// acquires a released lane must observe the previous owner's publication
// cursor and respect a racing consumer's join limit. Ownership
// transfer must preserve the ordering required by the join handshake.
#[test]
fn replacement_producer_respects_joining_consumer() {
    model_producer_handoff(false);
}

#[test]
fn replacement_producer_respects_restarting_consumer() {
    model_producer_handoff(true);
}

fn model_producer_handoff(interrupted_join: bool) {
    loom::model(move || {
        let broadcast = broadcast();
        // Simulate death immediately after claiming the index, before
        // installing any limit that might mask a missed handshake.
        let interrupted =
            interrupted_join.then(|| broadcast.shared_queue.acquire_consumer_index().unwrap());
        let mut producer = broadcast.producer().unwrap();
        let writer = thread::spawn(move || {
            assert!(producer.try_write(0).is_ok());
            // Release ownership after completing publication.
            drop(producer);
        });

        let replacement_broadcast = broadcast.clone();
        let replacement = thread::spawn(move || {
            // Failure means the old owner is live. Successful acquisition must
            // observe its completed write before checking the consumer's limit.
            if let Ok(mut replacement) = replacement_broadcast.producer() {
                assert_eq!(replacement.lane.published(), 1);
                // Refuse this write if the joining consumer pins the only cell.
                if replacement.try_write(1).is_ok() {
                    assert_eq!(replacement.lane.published(), 2);
                }
            }
        });

        let mut consumer = if let Some(index) = interrupted {
            // SAFETY: the abandoned JOINING slot has no live owner or rival.
            unsafe { broadcast.recover_consumer(index) }.unwrap()
        } else {
            broadcast.consumer().unwrap()
        };
        let next = consumer.core.next_for_lane(0);
        let guard = consumer.try_reserve_read();
        writer.join().unwrap();
        replacement.join().unwrap();

        // Neither owner may advance past the cell protected by the consumer.
        let lane = broadcast.shared_queue.producer_lanes().next().unwrap();
        let published = lane.published();
        assert!(published >= next, "publication precedes the join position");
        assert!(
            published - next <= CAPACITY,
            "replacement overwrote an unread cell"
        );
        drop(guard);
    });
}

// Leave a fully joined slot behind without constructing a live handle.
fn abandoned_consumer(broadcast: &Broadcast<usize>) -> usize {
    let queue = &broadcast.shared_queue;
    let index = queue.acquire_consumer_index().unwrap();
    for lane in queue.producer_lanes() {
        ConsumerCore::join_lane(&lane, index);
    }
    queue.activate_consumer_index(index);
    index
}

#[test]
fn resume_pins_unread_cell_across_other_consumer_join_and_drop() {
    loom::model(|| {
        let broadcast = broadcast_with_slots(2);
        let index = abandoned_consumer(&broadcast);
        let mut producer = broadcast.producer().unwrap();
        producer.try_write(0).unwrap();
        drop(producer);

        let other = broadcast.clone();
        let worker = thread::spawn(move || {
            // The scan must skip the abandoned ACTIVE slot. Joining at 1
            // leaves only the recovering consumer protecting sequence 0.
            let consumer = other.consumer().unwrap();
            assert_ne!(consumer.index(), index);
            assert_eq!(consumer.core.next_for_lane(0), 1);
            drop(consumer);
            let mut replacement = other.producer().unwrap();
            assert!(replacement.try_write(1).is_err());
        });

        // SAFETY: no live owner and the other join cannot claim this slot.
        let mut resumed = unsafe { broadcast.recover_consumer(index) }.unwrap();
        worker.join().unwrap();
        assert_eq!(resumed.try_read(), Some(0));
        assert!(broadcast.producer().unwrap().try_write(1).is_ok());
    });
}

#[test]
fn force_release_publishes_free_after_clearing_limits() {
    loom::model(|| {
        let broadcast = broadcast();
        let index = abandoned_consumer(&broadcast);
        let other = broadcast.clone();
        let cleanup = thread::spawn(move || {
            // SAFETY: the owner is dead. The only join can acquire this
            // ACTIVE slot only once force_release publishes FREE.
            unsafe { other.force_release(index) }.unwrap();
        });
        let joined = broadcast.consumer();
        cleanup.join().unwrap();
        // A scan before FREE can fail. Either way the new limit must survive.
        let consumer = joined.unwrap_or_else(|_| broadcast.consumer().unwrap());
        assert_eq!(consumer.index(), index);
        let mut producer = broadcast.producer().unwrap();
        producer.try_write(0).unwrap();
        assert!(producer.try_write(1).is_err());
    });
}

// Tests the waiter registration and broadcast wake-counter protocol. Publication
// racing with registration, the condition recheck, or compare-and-sleep must
// either be observed before sleeping or wake the consumer; no wake may be lost.
#[test]
fn publication_wakes_waiter() {
    loom::model(|| {
        let parked = Arc::new(Parked::default());
        let published = Arc::new(AtomicUsize::new(0));
        let wake_word = Arc::new(AtomicUsize::new(0));
        let consumer = {
            let parked = parked.clone();
            let published = published.clone();
            let wake_word = wake_word.clone();
            thread::spawn(move || {
                parked
                    .wait_for(&wake_word, 0, Duration::MAX, || {
                        (published.load(Ordering::Acquire) == 1).then_some(())
                    })
                    .unwrap();
            })
        };

        published.store(1, Ordering::Release);
        parked.wake(&wake_word);
        consumer.join().unwrap();
    });
}

// A publisher that finds the flag already cleared by another skips the wake;
// the waiter must rearm when it parks again and still see both publications.
#[test]
fn publication_after_a_cleared_flag_wakes_waiter() {
    let mut model = loom::model::Builder::new();
    model.preemption_bound = Some(2);
    model.check(|| {
        let parked = Arc::new(Parked::default());
        let lanes = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
        let wake_word = Arc::new(AtomicUsize::new(0));
        let publishers: Vec<_> = (0..2)
            .map(|lane| {
                let (parked, lanes, wake_word) = (parked.clone(), lanes.clone(), wake_word.clone());
                thread::spawn(move || {
                    lanes[lane].store(1, Ordering::Release);
                    parked.wake(&wake_word);
                })
            })
            .collect();

        parked
            .wait_for(&wake_word, 0, Duration::MAX, || {
                lanes
                    .iter()
                    .all(|lane| lane.load(Ordering::Acquire) == 1)
                    .then_some(())
            })
            .unwrap();
        for publisher in publishers {
            publisher.join().unwrap();
        }
    });
}

// Two consumers share the flag: a publish must wake both.
#[test]
fn every_sleeping_consumer_is_woken() {
    let mut model = loom::model::Builder::new();
    model.preemption_bound = Some(2);
    model.check(|| {
        let parked = Arc::new(Parked::default());
        let published = Arc::new(AtomicUsize::new(0));
        let wake_word = Arc::new(AtomicUsize::new(0));
        let consumers: Vec<_> = (0..2)
            .map(|_| {
                let (parked, published, wake_word) =
                    (parked.clone(), published.clone(), wake_word.clone());
                thread::spawn(move || {
                    parked
                        .wait_for(&wake_word, 0, Duration::MAX, || {
                            (published.load(Ordering::Acquire) == 1).then_some(())
                        })
                        .unwrap();
                })
            })
            .collect();

        published.store(1, Ordering::Release);
        parked.wake(&wake_word);
        for consumer in consumers {
            consumer.join().unwrap();
        }
    });
}
