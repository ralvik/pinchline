// `BodyBuf` is private to the crate, so `tests/` cannot reach it, and the proptest and the table
// here need to drive it directly. Its bound on capacity is what makes the per-request memory limit
// real: what the reservation holds must follow that capacity, never the length and never the sum of
// the capacities it went through.

use super::{BodyBuf, Error, GROWTH_PIECE};
use crate::config::ByteLimit;
use crate::state::{BodyBudget, BodyReservation};
use crate::test_support::TestResult;
use proptest::prelude::*;
use std::pin::{Pin, pin};
use std::task::{Context, Poll, Waker};
use tokio::sync::Semaphore;

const MIB: usize = 1024 * 1024;

/// A budget that never limits the test, and an empty reservation on it.
fn roomy() -> (BodyBudget, BodyReservation) {
    budgeted(1 << 40)
}

fn budgeted(limit: u64) -> (BodyBudget, BodyReservation) {
    let budget = BodyBudget::new(ByteLimit::new(limit));
    let reservation = budget
        .try_reserve(0)
        .expect("zero bytes always fit in a budget");
    (budget, reservation)
}

/// Permits that never run out, for the tests that are not about them.
fn permits() -> Semaphore {
    Semaphore::new(1 << 10)
}

/// Polls `future` to completion by hand; the waker does nothing, so every `Pending` is re-polled.
fn block<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    let mut cx = Context::from_waker(Waker::noop());
    loop {
        if let Poll::Ready(out) = future.as_mut().poll(&mut cx) {
            return out;
        }
    }
}

/// Polls `future` by hand until it is ready, like [`block`], and counts the `Pending` polls.
///
/// Panics with `stalled` at the 10,000th `Pending`, so a future that never completes fails the
/// test instead of hanging it.
fn poll_until_ready<F: Future>(mut future: Pin<&mut F>, stalled: &str) -> (F::Output, usize) {
    let mut cx = Context::from_waker(Waker::noop());
    let mut pendings = 0;
    loop {
        if let Poll::Ready(out) = future.as_mut().poll(&mut cx) {
            return (out, pendings);
        }
        pendings += 1;
        assert!(pendings < 10_000, "{stalled}");
    }
}

fn push(buf: &mut BodyBuf, reservation: &mut BodyReservation, data: &[u8]) -> TestResult {
    block(buf.push(data, reservation, &permits()))
        .map_err(|error| format!("push refused below the limit: {error:?}"))?;
    Ok(())
}

fn capacity_of(buf: &BodyBuf) -> u64 {
    u64::try_from(buf.capacity()).expect("a capacity fits in u64")
}

// The doubling step would give 16 MiB after 8 MiB; the capacity must stop at the limit.
#[test]
fn capacity_stays_within_the_limit_after_doubling() -> TestResult {
    let limit = 10 * MIB;
    let mut buf = BodyBuf::new(limit as u64);
    let (_budget, mut reservation) = roomy();

    push(&mut buf, &mut reservation, &vec![1; 8 * MIB])?;
    assert!(buf.capacity() <= limit, "capacity {}", buf.capacity());
    push(&mut buf, &mut reservation, &[2])?;
    assert!(buf.capacity() <= limit, "capacity {}", buf.capacity());
    assert_eq!(buf.len(), 8 * MIB + 1);
    Ok(())
}

// When the rounding up to a power of two does not fit the budget, the fallback must not leave the
// buffer at the exact size: every later one-byte push would then reallocate and copy the whole
// body, O(n^2). Either of two fixes passes: grant what is left of the budget, or refuse without a
// fallback. So the test pins the cost and the accounting, not the choice.
#[test]
fn growth_under_a_tight_budget_reallocates_logarithmically() -> TestResult {
    const BASE: usize = 1 << 16;
    // Free room after the last doubling: one byte, half a doubling, nearly a doubling.
    for margin in [1, BASE / 2, BASE - 1] {
        // The budget alone ends the run, or the body limit coincides with it.
        for limit_is_budget in [false, true] {
            let budget_limit = BASE + margin;
            let (budget, mut reservation) = budgeted(budget_limit as u64);
            let limit = if limit_is_budget {
                budget_limit
            } else {
                budget_limit * 4
            };
            let mut buf = BodyBuf::new(limit as u64);
            let mut pushed = Vec::new();
            let mut reallocations = 0_u32;
            let mut ended = None;
            for n in 0..=limit {
                let byte = u8::try_from(n % 251)?;
                let before = buf.capacity();
                match block(buf.push(&[byte], &mut reservation, &permits())) {
                    Ok(()) => pushed.push(byte),
                    Err(error) => {
                        ended = Some(error);
                        break;
                    }
                }
                reallocations += u32::from(buf.capacity() != before);
                assert_eq!(
                    reservation.held(),
                    capacity_of(&buf),
                    "margin {margin}: the reservation follows the capacity at {} bytes",
                    buf.len()
                );
                assert!(
                    budget.used() <= budget.limit().get(),
                    "margin {margin}: over budget"
                );
            }
            assert!(
                matches!(ended, Some(Error::BudgetExhausted | Error::TooLarge)),
                "margin {margin}: the run must end in a refusal, got {ended:?}"
            );
            let allowed = 2 * pushed.len().ilog2() + 4;
            assert!(
                reallocations <= allowed,
                "margin {margin}, limit is budget {limit_is_budget}: {reallocations} \
                 reallocations for {} bytes, at most {allowed}",
                pushed.len()
            );
            assert_eq!(
                buf.freeze(),
                pushed,
                "the content is exactly what was pushed"
            );
        }
    }
    Ok(())
}

#[test]
fn capacity_stays_within_the_limit_for_growing_pushes() -> TestResult {
    let limit = 5000_usize;
    let mut buf = BodyBuf::new(limit as u64);
    let (_budget, mut reservation) = roomy();
    let mut sent = Vec::new();
    for size in 1..=100_usize {
        let data = vec![u8::try_from(size)?; size];
        if sent.len() + size > limit {
            break;
        }
        push(&mut buf, &mut reservation, &data)?;
        sent.extend_from_slice(&data);
        assert!(
            buf.capacity() <= limit,
            "capacity {} after {} bytes",
            buf.capacity(),
            buf.len()
        );
        assert_eq!(buf.len(), sent.len());
    }
    assert!(
        sent.len() > limit / 2,
        "the sequence must get near the limit"
    );
    assert_eq!(buf.freeze(), sent, "the content is exactly what was pushed");
    Ok(())
}

#[test]
fn push_over_the_limit_fails_and_leaves_the_buffer_unchanged() -> TestResult {
    let mut buf = BodyBuf::new(100);
    let (budget, mut reservation) = roomy();
    push(&mut buf, &mut reservation, &[7; 97])?;
    let (len, capacity) = (buf.len(), buf.capacity());
    let (held, used) = (reservation.held(), budget.used());

    assert_eq!(
        block(buf.push(&[9; 4], &mut reservation, &permits())),
        Err(Error::TooLarge)
    );

    assert_eq!(buf.len(), len);
    assert_eq!(buf.capacity(), capacity);
    assert_eq!(reservation.held(), held, "a refused push reserves nothing");
    assert_eq!(budget.used(), used);
    assert_eq!(buf.freeze(), vec![7_u8; 97], "no byte of the refused push");
    Ok(())
}

#[test]
fn push_exactly_at_the_limit_is_accepted() -> TestResult {
    let mut buf = BodyBuf::new(100);
    let (_budget, mut reservation) = roomy();
    push(&mut buf, &mut reservation, &[1; 60])?;
    push(&mut buf, &mut reservation, &[2; 40])?;
    assert_eq!(buf.len(), 100);
    assert!(buf.capacity() <= 100);
    push(&mut buf, &mut reservation, &[])?;
    assert_eq!(
        block(buf.push(&[3], &mut reservation, &permits())),
        Err(Error::TooLarge),
        "one byte over"
    );
    assert_eq!(buf.len(), 100);
    Ok(())
}

#[test]
fn a_single_push_of_the_limit_is_accepted() -> TestResult {
    let mut buf = BodyBuf::new(100);
    let (_budget, mut reservation) = roomy();
    push(&mut buf, &mut reservation, &[5; 100])?;
    assert_eq!(buf.freeze().len(), 100);
    Ok(())
}

// The reservation tracks what is allocated, which is more than what has arrived.
#[test]
fn the_reservation_holds_the_capacity_not_the_length() -> TestResult {
    let mut buf = BodyBuf::new(10_000);
    let (_budget, mut reservation) = roomy();

    for _ in 0..200 {
        push(&mut buf, &mut reservation, &[0xab; 7])?;
        assert_eq!(
            reservation.held(),
            capacity_of(&buf),
            "held must equal the capacity at length {}",
            buf.len()
        );
    }
    assert!(
        reservation.held() > u64::try_from(buf.len())?,
        "the sequence must leave spare capacity, or this test proves nothing"
    );
    Ok(())
}

// Growing from 60 to 120 bytes of capacity charges 60 more, not 120 on top of the 60 held.
#[test]
fn growth_reserves_only_the_increment() -> TestResult {
    let mut buf = BodyBuf::new(10_000);
    let (budget, mut reservation) = roomy();
    push(&mut buf, &mut reservation, &[1; 60])?;
    let before = capacity_of(&buf);
    assert_eq!(reservation.held(), before);

    push(&mut buf, &mut reservation, &[2; 60])?;
    let after = capacity_of(&buf);

    assert!(after > before, "the second push must have grown the buffer");
    assert_eq!(reservation.held(), after);
    assert_eq!(
        budget.used(),
        after,
        "the budget is charged the new capacity once, not old plus new"
    );
    Ok(())
}

#[test]
fn a_push_the_budget_cannot_cover_is_refused_and_changes_nothing() -> TestResult {
    let mut buf = BodyBuf::new(1000);
    let (budget, mut reservation) = budgeted(100);
    push(&mut buf, &mut reservation, &[3; 60])?;
    let (len, capacity) = (buf.len(), buf.capacity());
    let (held, used) = (reservation.held(), budget.used());

    // 60 + 60 bytes need a capacity of at least 120: the increment of 60 does not fit in 100.
    assert_eq!(
        block(buf.push(&[4; 60], &mut reservation, &permits())),
        Err(Error::BudgetExhausted)
    );

    assert_eq!(buf.len(), len, "no byte of the refused push");
    assert_eq!(buf.capacity(), capacity, "no new allocation");
    assert_eq!(reservation.held(), held);
    assert_eq!(budget.used(), used);
    assert_eq!(buf.freeze(), vec![3_u8; 60]);
    Ok(())
}

#[test]
fn a_push_the_budget_cannot_cover_is_refused_on_an_empty_buffer() {
    let mut buf = BodyBuf::new(1000);
    let (budget, mut reservation) = budgeted(10);

    assert_eq!(
        block(buf.push(&[1; 11], &mut reservation, &permits())),
        Err(Error::BudgetExhausted)
    );

    assert_eq!(buf.len(), 0);
    assert_eq!(buf.capacity(), 0);
    assert_eq!(reservation.held(), 0);
    assert_eq!(budget.used(), 0);
}

// A refusal leaves the buffer usable: what fits in the existing capacity is accepted, and the
// charge still follows the capacity.
#[test]
fn a_refusal_does_not_poison_the_buffer() -> TestResult {
    let mut buf = BodyBuf::new(1000);
    let (_budget, mut reservation) = budgeted(100);
    push(&mut buf, &mut reservation, &[1; 60])?;
    let capacity = buf.capacity();
    assert_eq!(capacity, 64, "60 bytes round up to 64");
    assert_eq!(
        block(buf.push(&[2; 60], &mut reservation, &permits())),
        Err(Error::BudgetExhausted)
    );

    push(&mut buf, &mut reservation, &[3; 4])?;

    assert_eq!(buf.len(), 64);
    assert_eq!(buf.capacity(), capacity, "no growth was needed");
    assert_eq!(reservation.held(), capacity_of(&buf));
    let mut expected = vec![1_u8; 60];
    expected.extend_from_slice(&[3; 4]);
    assert_eq!(buf.freeze(), expected);
    Ok(())
}

// The free space left by the other request is 32 bytes, a power of two: a growth step is
// charged whole, so what is free decides which steps are accepted.
#[test]
fn the_budget_counts_the_reservations_of_other_requests() -> TestResult {
    let mut buf = BodyBuf::new(1000);
    let budget = BodyBudget::new(ByteLimit::new(100));
    let mut reservation = budget.try_reserve(0).expect("zero fits");
    let other = budget.try_reserve(68).expect("68 fits");

    assert_eq!(
        block(buf.push(&[1; 40], &mut reservation, &permits())),
        Err(Error::BudgetExhausted),
        "32 bytes are left for a capacity of 64"
    );
    push(&mut buf, &mut reservation, &[1; 30])?;
    assert_eq!(buf.capacity(), 32);
    assert_eq!(budget.used(), 100);
    drop(other);
    Ok(())
}

// A body as large as the whole budget can still be buffered: the doubling step would ask for
// more than the limit, and the old capacity is charged as well as the new one only if the
// reservation adds the whole new capacity instead of the increment.
#[test]
fn a_budget_as_large_as_the_body_limit_fills_completely() -> TestResult {
    let mut buf = BodyBuf::new(100);
    let (budget, mut reservation) = budgeted(100);

    push(&mut buf, &mut reservation, &[1; 30])?;
    push(&mut buf, &mut reservation, &[2; 30])?;
    push(&mut buf, &mut reservation, &[3; 40])?;

    assert_eq!(buf.len(), 100);
    assert!(buf.capacity() <= 100);
    assert_eq!(reservation.held(), capacity_of(&buf));
    assert!(budget.used() <= budget.limit().get());
    Ok(())
}

#[test]
fn a_ten_mib_budget_buffers_a_ten_mib_body() -> TestResult {
    let limit = 10 * MIB;
    let mut buf = BodyBuf::new(limit as u64);
    let (budget, mut reservation) = budgeted(limit as u64);

    for _ in 0..10 {
        push(&mut buf, &mut reservation, &vec![9; MIB])?;
        assert_eq!(reservation.held(), capacity_of(&buf));
        assert!(budget.used() <= budget.limit().get());
    }

    assert_eq!(buf.len(), limit);
    assert_eq!(buf.freeze().len(), limit);
    Ok(())
}

// The old allocation is freed right after the copy, so what is held is the new capacity and
// nothing of the old one stays charged, through any number of regrowths and after freezing.
#[test]
fn freeing_the_old_capacity_after_the_copy_keeps_held_equal_to_capacity() -> TestResult {
    let mut buf = BodyBuf::new(100_000);
    let (budget, mut reservation) = roomy();
    let mut regrowths = 0;
    let mut previous = buf.capacity();

    for round in 0..400_u32 {
        push(&mut buf, &mut reservation, &[u8::try_from(round % 251)?; 5])?;
        if buf.capacity() != previous {
            regrowths += 1;
            previous = buf.capacity();
        }
        assert_eq!(reservation.held(), capacity_of(&buf), "round {round}");
        assert_eq!(budget.used(), capacity_of(&buf), "round {round}");
    }
    assert!(regrowths >= 3, "the buffer must have regrown several times");

    let capacity = capacity_of(&buf);
    let bytes = buf.freeze();
    assert_eq!(bytes.len(), 2000);
    assert_eq!(
        reservation.held(),
        capacity,
        "freezing changes neither the allocation nor the charge"
    );
    assert_eq!(budget.used(), capacity);
    Ok(())
}

// There is no exact-size step. 40 bytes leave a capacity of 64 and 36 bytes of budget free: 70
// bytes would fit exactly (an increment of 6), but the step to 128 needs 64.
#[test]
fn a_growth_step_the_budget_cannot_cover_is_refused_even_when_the_exact_size_would_fit()
-> TestResult {
    let mut buf = BodyBuf::new(1000);
    let (budget, mut reservation) = budgeted(100);
    push(&mut buf, &mut reservation, &[5; 40])?;
    let (len, capacity) = (buf.len(), buf.capacity());
    let (held, used) = (reservation.held(), budget.used());
    assert!(
        budget.limit().get() - used >= u64::try_from(len + 30 - capacity)?,
        "precondition: the exact size would fit"
    );

    assert_eq!(
        block(buf.push(&[6; 30], &mut reservation, &permits())),
        Err(Error::BudgetExhausted)
    );

    assert_eq!(buf.len(), len);
    assert_eq!(buf.capacity(), capacity);
    assert_eq!(reservation.held(), held);
    assert_eq!(budget.used(), used);
    // What fits in the capacity already held is still accepted.
    push(&mut buf, &mut reservation, &[7; 24])?;
    assert_eq!(buf.len(), 64);
    assert_eq!(buf.capacity(), capacity);
    assert_eq!(reservation.held(), held);
    let mut expected = vec![5_u8; 40];
    expected.extend_from_slice(&[7; 24]);
    assert_eq!(buf.freeze(), expected);
    Ok(())
}

// Same rule from an empty buffer: 70 bytes would fit a budget of 100, the 128 they round to
// does not.
#[test]
fn a_first_push_whose_rounded_size_exceeds_the_budget_is_refused_even_if_it_fits_exactly() {
    let mut buf = BodyBuf::new(1000);
    let (budget, mut reservation) = budgeted(100);

    assert_eq!(
        block(buf.push(&[1; 70], &mut reservation, &permits())),
        Err(Error::BudgetExhausted)
    );

    assert_eq!(buf.len(), 0);
    assert_eq!(buf.capacity(), 0);
    assert_eq!(reservation.held(), 0);
    assert_eq!(budget.used(), 0);
}

// One byte at a time, the capacity changes at most log2(limit) + 1 times whatever the budget
// leaves free; a budget that cannot cover the next step refuses the push and the capacity
// stays put, instead of creeping up by a byte (a copy of the whole body per later byte).
#[test]
fn a_body_pushed_a_byte_at_a_time_changes_capacity_at_most_log2_of_the_limit_plus_one_times()
-> TestResult {
    const BASE: usize = 1 << 12;
    for margin in [0, 1, BASE / 2, BASE - 1] {
        for limit_is_budget in [true, false] {
            let budget_limit = BASE + margin;
            let (budget, mut reservation) = budgeted(budget_limit as u64);
            let limit = if limit_is_budget {
                budget_limit
            } else {
                budget_limit * 4
            };
            let mut buf = BodyBuf::new(limit as u64);
            let mut changes = 0_u32;
            let mut ended = None;
            for n in 0..=limit {
                let before = buf.capacity();
                if let Err(error) =
                    block(buf.push(&[u8::try_from(n % 251)?], &mut reservation, &permits()))
                {
                    assert_eq!(buf.capacity(), before, "a refusal does not allocate");
                    ended = Some(error);
                    break;
                }
                changes += u32::from(buf.capacity() != before);
                assert_eq!(reservation.held(), capacity_of(&buf));
                assert!(budget.used() <= budget.limit().get());
            }
            let allowed = limit.next_power_of_two().ilog2() + 1;
            let context = format!("margin {margin}, limit is budget {limit_is_budget}");
            assert!(
                changes <= allowed,
                "{context}: {changes} capacity changes, at most {allowed}"
            );
            if limit_is_budget {
                assert_eq!(ended, Some(Error::TooLarge), "{context}");
                assert_eq!(buf.len(), limit, "{context}: the whole budget is usable");
            } else {
                assert_eq!(ended, Some(Error::BudgetExhausted), "{context}");
                assert_eq!(
                    buf.len(),
                    BASE,
                    "{context}: the buffer stops at its last power of two"
                );
            }
        }
    }
    Ok(())
}

// The limit is not a power of two, so the last step is the clamp: the final capacity is the
// limit itself and a request alone fills a budget as large as the limit.
#[test]
fn a_budget_equal_to_a_limit_that_is_not_a_power_of_two_fills_completely() -> TestResult {
    for (limit, chunk) in [(100_000_usize, 999_usize), (10 * MIB, 4097)] {
        let mut buf = BodyBuf::new(limit as u64);
        let (budget, mut reservation) = budgeted(limit as u64);
        let mut sent = 0;
        while sent < limit {
            let size = chunk.min(limit - sent);
            push(&mut buf, &mut reservation, &vec![1; size])?;
            sent += size;
            assert_eq!(reservation.held(), capacity_of(&buf), "limit {limit}");
        }
        assert_eq!(buf.len(), limit);
        assert_eq!(
            buf.capacity(),
            limit,
            "the clamp makes the limit the capacity"
        );
        assert_eq!(budget.used(), limit as u64);
    }
    Ok(())
}

// The capacity is `min(next_power_of_two(needed), limit)` with one increment reserved, or the push
// is refused with nothing changed. The model below is that sentence.
proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    #[test]
    fn capacity_is_a_power_of_two_or_the_limit_and_the_reservation_equals_it(
        limit in 1_usize..=4096,
        budget_limit in 0_u64..=8192,
        lengths in proptest::collection::vec(0_usize..=300, 0..60),
    ) {
        let mut buf = BodyBuf::new(limit as u64);
        let (budget, mut reservation) = budgeted(budget_limit);
        let mut accepted = Vec::new();
        for (round, length) in lengths.into_iter().enumerate() {
            let data = vec![u8::try_from(round % 251).expect("below 251"); length];
            let (len, capacity) = (buf.len(), buf.capacity());
            let needed = len + length;
            let expected = if needed > limit {
                Err(Error::TooLarge)
            } else if needed <= capacity {
                Ok(())
            } else {
                let target = needed.next_power_of_two().min(limit);
                if budget.used() + (target - capacity) as u64 <= budget.limit().get() {
                    Ok(())
                } else {
                    Err(Error::BudgetExhausted)
                }
            };

            let result = block(buf.push(&data, &mut reservation, &permits()));

            prop_assert_eq!(result, expected, "round {}", round);
            if result.is_ok() {
                accepted.extend_from_slice(&data);
            } else {
                prop_assert_eq!(buf.len(), len);
                prop_assert_eq!(buf.capacity(), capacity);
            }
            let now = buf.capacity();
            prop_assert!(
                now == 0 || now.is_power_of_two() || now == limit,
                "capacity {now} for limit {limit}"
            );
            prop_assert_eq!(reservation.held(), capacity_of(&buf));
            prop_assert!(budget.used() <= budget.limit().get());
        }
        prop_assert_eq!(buf.freeze(), accepted);
    }
}

#[test]
fn dropping_the_reservation_returns_the_whole_capacity() -> TestResult {
    let mut buf = BodyBuf::new(10_000);
    let (budget, mut reservation) = roomy();
    push(&mut buf, &mut reservation, &[1; 1234])?;
    assert!(budget.used() > 0);

    drop(reservation);

    assert_eq!(budget.used(), 0);
    Ok(())
}

// Growth copies must not hold a worker for long. The volume a growth copies is the length already
// received; up to GROWTH_PIECE it runs in one poll with no permit, beyond it the copy takes a body
// permit, goes piece by piece and yields between pieces. The futures are polled by hand with a
// waker that does nothing: no sleeping, no paused clock.

fn pattern(len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| u8::try_from(i % 251).expect("a remainder below 251 fits in u8"))
        .collect()
}

/// A buffer of `limit`, filled with the first `len` bytes of the pattern, whose capacity is
/// then `len` when that is a power of two.
fn filled(len: usize, limit: usize, reservation: &mut BodyReservation) -> BodyBuf {
    let mut buf = BodyBuf::new(limit as u64);
    block(buf.push(&pattern(len), reservation, &permits())).expect("the fill fits");
    buf
}

#[test]
fn a_growth_that_copies_more_than_one_piece_yields_between_pieces() {
    const PIECES: usize = 4;
    let (_budget, mut reservation) = roomy();
    let mut buf = filled(PIECES * GROWTH_PIECE, 16 * MIB, &mut reservation);
    assert_eq!(buf.capacity(), PIECES * GROWTH_PIECE, "precondition: full");
    let permits = Semaphore::new(1);

    let (outcome, pendings) = poll_until_ready(
        pin!(buf.push(&[1], &mut reservation, &permits)),
        "the push never completes",
    );

    assert_eq!(outcome, Ok(()));
    assert!(
        pendings >= PIECES - 1,
        "{pendings} Pending for a copy of {PIECES} pieces, at least {} expected",
        PIECES - 1
    );
    assert_eq!(buf.len(), PIECES * GROWTH_PIECE + 1);
}

// The piece size and the places that yield are pinned by literals: a different GROWTH_PIECE
// or a yield after the last piece changes the count.
#[test]
fn a_four_mebibyte_growth_yields_exactly_three_times() {
    let (_budget, mut reservation) = roomy();
    let mut buf = filled(4 * 1_048_576, 16 * 1_048_576, &mut reservation);
    assert_eq!(buf.capacity(), 4 * 1_048_576, "precondition: full");
    let permits = Semaphore::new(1);

    let (outcome, pendings) = poll_until_ready(
        pin!(buf.push(&[1], &mut reservation, &permits)),
        "the push never completes",
    );

    assert_eq!(outcome, Ok(()));
    assert_eq!(pendings, 3, "one yield between each pair of four pieces");
    assert_eq!(buf.len(), 4 * 1_048_576 + 1);
}

#[test]
fn a_growth_that_copies_at_most_one_piece_finishes_at_the_first_poll_even_with_no_permits() {
    let (_budget, mut reservation) = roomy();
    let mut buf = filled(GROWTH_PIECE, 16 * MIB, &mut reservation);
    assert_eq!(buf.capacity(), GROWTH_PIECE, "precondition: full");
    let no_permits = Semaphore::new(0);
    let mut cx = Context::from_waker(Waker::noop());

    let poll = pin!(buf.push(&[1], &mut reservation, &no_permits)).poll(&mut cx);

    assert_eq!(poll, Poll::Ready(Ok(())));
    assert_eq!(buf.len(), GROWTH_PIECE + 1);
    assert_eq!(buf.capacity(), 2 * GROWTH_PIECE);
    assert_eq!(no_permits.available_permits(), 0, "no permit was taken");
}

#[test]
fn a_long_copy_waits_for_a_permit_and_gives_it_back() {
    let (_budget, mut reservation) = roomy();
    let mut buf = filled(4 * MIB, 16 * MIB, &mut reservation);
    let permits = Semaphore::new(0);
    let mut cx = Context::from_waker(Waker::noop());

    let outcome = {
        let mut fut = pin!(buf.push(&[1], &mut reservation, &permits));
        for round in 0..100 {
            assert!(
                fut.as_mut().poll(&mut cx).is_pending(),
                "poll {round}: finished without a permit"
            );
        }
        permits.add_permits(1);
        poll_until_ready(fut, "never completes after the permit arrived").0
    };

    assert_eq!(outcome, Ok(()));
    assert_eq!(permits.available_permits(), 1, "the permit is given back");
    let mut expected = pattern(4 * MIB);
    expected.push(1);
    assert_eq!(&*buf.buf, &*expected, "content");
}

#[test]
fn a_refused_growth_never_waits_for_a_permit() {
    // 4 MiB fit the budget exactly once; the doubling to 8 MiB needs 4 MiB more, 1 MiB is left.
    let (budget, mut reservation) = budgeted(5 * MIB as u64);
    let mut buf = filled(4 * MIB, 16 * MIB, &mut reservation);
    let held = reservation.held();
    let no_permits = Semaphore::new(0);
    let mut cx = Context::from_waker(Waker::noop());

    let poll = pin!(buf.push(&[1], &mut reservation, &no_permits)).poll(&mut cx);

    assert_eq!(poll, Poll::Ready(Err(Error::BudgetExhausted)));
    assert_eq!(buf.len(), 4 * MIB, "length");
    assert_eq!(buf.capacity(), 4 * MIB, "capacity");
    assert_eq!(reservation.held(), held, "reservation");
    assert_eq!(budget.used(), held, "budget");
    assert_eq!(&*buf.buf, &*pattern(4 * MIB), "content");
}

#[test]
fn a_future_dropped_in_the_middle_of_a_long_copy_releases_everything() {
    let (budget, mut reservation) = budgeted((8 * MIB) as u64);
    let mut buf = filled(4 * MIB, 16 * MIB, &mut reservation);
    let permits = Semaphore::new(1);
    let mut cx = Context::from_waker(Waker::noop());

    let available_mid_copy = {
        let mut fut = pin!(buf.push(&[1], &mut reservation, &permits));
        let mut pendings = 0;
        while pendings == 0 {
            assert!(
                fut.as_mut().poll(&mut cx).is_pending(),
                "a copy of four pieces cannot finish before its first yield"
            );
            pendings += 1;
        }
        // The future is dropped at the end of this block, in the middle of the copy.
        permits.available_permits()
    };

    assert_eq!(
        available_mid_copy, 0,
        "the permit is held for the whole copy"
    );

    assert_eq!(permits.available_permits(), 1, "the permit is back");
    assert_eq!(buf.len(), 4 * MIB, "length is the one before the push");
    assert_eq!(buf.capacity(), 4 * MIB, "capacity is unchanged");
    assert_eq!(
        reservation.held(),
        capacity_of(&buf),
        "pending growth rolled back"
    );
    assert_eq!(
        budget.used(),
        capacity_of(&buf),
        "budget matches the surviving buffer"
    );
    assert_eq!(&*buf.buf, &*pattern(4 * MIB), "never half copied");
    drop(reservation);
    assert_eq!(budget.used(), 0, "the reservation is released");
}

#[test]
fn a_future_dropped_while_waiting_for_a_permit_releases_everything() {
    // Exact 8 MiB budget: a double-charge (4 + 4 + 4 MiB) would make the retry fail.
    let (budget, mut reservation) = budgeted((8 * MIB) as u64);
    let mut buf = filled(4 * MIB, 16 * MIB, &mut reservation);
    let permits = Semaphore::new(0);
    let mut cx = Context::from_waker(Waker::noop());

    let waited = {
        let mut fut = pin!(buf.push(&[1], &mut reservation, &permits));
        // The future is dropped at the end of this block, while it waits for the permit.
        fut.as_mut().poll(&mut cx).is_pending()
    };
    assert!(waited, "a copy without a permit must wait");

    assert_eq!(permits.available_permits(), 0, "no permit appeared");
    assert_eq!(buf.len(), 4 * MIB, "length is the one before the push");
    assert_eq!(buf.capacity(), 4 * MIB, "capacity is unchanged");
    assert_eq!(
        reservation.held(),
        capacity_of(&buf),
        "pending growth rolled back"
    );
    assert_eq!(
        budget.used(),
        capacity_of(&buf),
        "budget matches the surviving buffer"
    );
    assert_eq!(&*buf.buf, &*pattern(4 * MIB), "never half copied");

    permits.add_permits(1);
    let (outcome, _) = poll_until_ready(
        pin!(buf.push(&[1], &mut reservation, &permits)),
        "the retry never completes",
    );
    assert_eq!(outcome, Ok(()));
    assert_eq!(permits.available_permits(), 1, "the permit is given back");
    assert_eq!(buf.capacity(), 8 * MIB, "capacity after retry");
    assert_eq!(
        reservation.held(),
        capacity_of(&buf),
        "reservation equals capacity after retry"
    );
    assert_eq!(
        budget.used(),
        (8 * MIB) as u64,
        "no double-charge after retry"
    );
    let mut expected = pattern(4 * MIB);
    expected.push(1);
    assert_eq!(&*buf.buf, &*expected, "content after the retry");
    drop(reservation);
    assert_eq!(budget.used(), 0, "the reservation is released");
}

// Whole pieces, a last piece shorter than the others, and a limit that is not a power of two
// (the target is then the limit itself): every byte stays where it was.
#[test]
fn a_long_copy_keeps_every_byte_in_place() -> TestResult {
    // (bytes before the growth, bytes of the push that forces it, limit)
    let cases = [
        (MIB + MIB / 2 + 37, MIB / 2 - 32, 3 * MIB + 999),
        (3 * MIB + 12_345, MIB, 5 * MIB + 7),
        (2 * MIB + 1, 2 * MIB, 6 * MIB + 1),
        (4 * MIB, 1, 4 * MIB + 1),
    ];
    for (before, push_len, limit) in cases {
        let (_budget, mut reservation) = roomy();
        let all = pattern(before + push_len);
        let mut buf = BodyBuf::new(limit as u64);
        push(&mut buf, &mut reservation, &all[..before])?;
        assert!(
            before + push_len > buf.capacity(),
            "case {before}: no growth"
        );
        push(&mut buf, &mut reservation, &all[before..])?;
        assert!(buf.capacity() <= limit, "case {before}: over the limit");
        assert_eq!(reservation.held(), capacity_of(&buf), "case {before}: held");
        assert_eq!(buf.freeze(), all, "case {before}: content");
    }
    Ok(())
}

// Formatting the buffer must never expose prompt bytes.
#[test]
fn body_buf_debug_omits_payload_bytes() -> TestResult {
    let secret = b"TOP-SECRET-PROMPT-SENTINEL";
    let (_budget, mut reservation) = roomy();
    let mut buf = BodyBuf::new(1024);
    push(&mut buf, &mut reservation, secret)?;

    let debug = format!("{buf:?}");
    assert!(
        !debug.contains("TOP-SECRET-PROMPT-SENTINEL"),
        "BodyBuf Debug leaked payload: {debug}"
    );
    assert!(debug.contains(&format!("len: {}", secret.len())), "{debug}");
    Ok(())
}
