//! The online shop's prices: each set on sale gets a launch price on its first day on sale, and a
//! new price every few days after, a step up or down from the one before, for as long as it stays
//! on the shelf. The rows are made one day after another, so `lego_online_prices` is written in
//! the order of its days: nothing sorts it, and no row is kept past the month it falls in.
//!
//! Before the first day, each set is put on the list of its first day. Then the days are walked in
//! order. On each day the sets launched that day write their first price, and the sets whose next
//! price falls on that day write it; each then waits in the bucket of the day of its next price,
//! in a ring of buckets as long as the longest gap, or leaves the shelf when its time is over.

use std::sync::Arc;

use crate::calendar;
use crate::rng::{Purpose, Rng};
use crate::world::{World, FIRST_PURCHASE_YEAR, TODAY};

/// Days from one price of a set to its next, drawn evenly from this range: 7 on average.
pub const GAP_DAYS: (i64, i64) = (1, 13);
/// Days a set stays on the shelf after its first day on sale, drawn evenly from this range. No set
/// gets a new price after `TODAY`.
pub const SHELF_DAYS: (i64, i64) = (365, 1095);
/// A launch price in whole currency units, drawn evenly from this range, less one cent.
const LAUNCH_UNITS: (i64, i64) = (5, 400);
/// A new price's step from the one before, in percent of it, drawn evenly from this range.
const STEP_PERCENT: (i64, i64) = (1, 10);
/// No price goes below this, in cents: a step down that would is taken up instead.
const LOWEST_CENTS: i64 = 99;

/// One row of `lego_online_prices`: a set's price from the day `priced_on` (days since
/// 1970-01-01), in cents.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PriceOut {
    pub set_num: Arc<str>,
    pub priced_on: i64,
    pub price_cents: i32,
}

/// One calendar month of rows, in day order: what one batch writes.
#[derive(Clone, Debug)]
pub struct Month {
    /// The month as `YYYY-MM`.
    pub label: String,
    pub year: i64,
    pub rows: Vec<PriceOut>,
}

/// A set on the shelf, waiting for its next price.
struct OnShelf {
    set_num: Arc<str>,
    draws: Rng,
    price: i64,
    next: i64,
    last: i64,
}

/// The walk over the days, from the first set's first day on sale to `TODAY`.
pub struct Series {
    /// The day the lists of first days start from.
    origin: i64,
    /// The next day to walk.
    day: i64,
    today: i64,
    /// Per day from `origin`, the sets whose first day on sale it is.
    launches: Vec<Vec<u32>>,
    /// Per day, modulo the ring's length, the sets whose next price falls on it.
    ring: Vec<Vec<OnShelf>>,
}

impl Series {
    /// The series of the sets on sale among the real sets and the first `sets_written` synthesized
    /// ones, the sets the run writes.
    pub fn new(world: &World, sets_written: u64) -> Series {
        let origin = calendar::days_from_civil(FIRST_PURCHASE_YEAR, 1, 1);
        let today = calendar::days_from_civil(TODAY.0, TODAY.1, TODAY.2);
        let written = world.real.cat.sets.len() as u64 + sets_written;
        let mut launches: Vec<Vec<u32>> = vec![Vec::new(); (today - origin + 1) as usize];
        for &set in world.buyable.iter().filter(|&&s| s < written) {
            let first = world
                .timeline_of(set)
                .expect("a set on sale has a timeline")
                .lo;
            let set = u32::try_from(set).expect("a set index fits in 32 bits");
            launches[(first - origin) as usize].push(set);
        }
        let day = origin
            + launches
                .iter()
                .position(|l| !l.is_empty())
                .unwrap_or(launches.len()) as i64;
        Series {
            origin,
            day,
            today,
            launches,
            ring: (0..GAP_DAYS.1).map(|_| Vec::new()).collect(),
        }
    }

    fn slot(&self, day: i64) -> usize {
        day.rem_euclid(self.ring.len() as i64) as usize
    }

    /// Puts a set in the bucket of its next price, unless that falls past its last day.
    fn shelve(&mut self, s: OnShelf) {
        if s.next <= s.last {
            let slot = self.slot(s.next);
            self.ring[slot].push(s);
        }
    }

    /// The rows of the next month that has any, or `None` once every day to `TODAY` is walked.
    pub fn next_month(&mut self, world: &World) -> Option<Month> {
        let seed = world.synthesis.seed;
        while self.day <= self.today {
            let (year, month, _) = calendar::civil_from_days(self.day);
            let mut rows = Vec::new();
            while self.day <= self.today && calendar::civil_from_days(self.day).1 == month {
                let day = self.day;
                let slot = self.slot(day);
                let due = std::mem::take(&mut self.ring[slot]);
                let launched = std::mem::take(&mut self.launches[(day - self.origin) as usize]);
                for set in launched {
                    let mut draws = Rng::stream(seed, Purpose::Price, u64::from(set));
                    let price = draws.range_i64(LAUNCH_UNITS.0, LAUNCH_UNITS.1) * 100 - 1;
                    let last = (day + draws.range_i64(SHELF_DAYS.0, SHELF_DAYS.1)).min(self.today);
                    let set_num: Arc<str> = world.set_named(u64::from(set)).0.into();
                    rows.push(row(&set_num, day, price));
                    let next = day + draws.range_i64(GAP_DAYS.0, GAP_DAYS.1);
                    self.shelve(OnShelf {
                        set_num,
                        draws,
                        price,
                        next,
                        last,
                    });
                }
                for mut s in due {
                    debug_assert_eq!(s.next, day, "a set waits in the bucket of its next day");
                    let percent = s.draws.range_i64(STEP_PERCENT.0, STEP_PERCENT.1);
                    let step = (s.price * percent / 100).max(1);
                    let up = s.draws.below(2) == 0;
                    s.price = if up || s.price - step < LOWEST_CENTS {
                        s.price + step
                    } else {
                        s.price - step
                    };
                    rows.push(row(&s.set_num, day, s.price));
                    s.next = day + s.draws.range_i64(GAP_DAYS.0, GAP_DAYS.1);
                    self.shelve(s);
                }
                self.day += 1;
            }
            if !rows.is_empty() {
                return Some(Month {
                    label: format!("{year:04}-{month:02}"),
                    year,
                    rows,
                });
            }
        }
        None
    }
}

fn row(set_num: &Arc<str>, day: i64, cents: i64) -> PriceOut {
    PriceOut {
        set_num: set_num.clone(),
        priced_on: day,
        price_cents: i32::try_from(cents).expect("a price fits in an integer"),
    }
}
