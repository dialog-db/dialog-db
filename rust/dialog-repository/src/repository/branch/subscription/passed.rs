//! What a subscription read before, and fetches still.
//!
//! A poll fetches the leaves that changed inside its cover all at once, as
//! it compares the trees, and an evaluation after it finds them there. The
//! cover of a whole evaluation is what that one read. A window that comes
//! back to where it was would so find what a peer changed there in the
//! meantime missing, and fetch it a level later, while one that walks on has
//! no use for what it left. So the comparison fetches beside the cover:
//!
//! - everywhere the window was, until it has gone on to a few new places in
//!   a row, and again once it comes back to one that was not fetched;
//! - else where it was last, which one that swings comes back to.
//!
//! These are fetched and no more: a change there is none of the read's.

use std::sync::Arc;

use super::Ranges;

/// How many ranges are remembered before all but the last are forgotten. A
/// window over a list reads a few of its own for each entity it shows, so
/// this is some thousands of entities.
const REMEMBERED: usize = 4_096;

/// How many new places in a row make a window one that goes on.
const ONWARD: usize = 4;

/// Where a subscription read before its last evaluation.
pub(super) struct Passed {
    /// Everywhere it read.
    seen: Arc<Ranges>,
    /// The part of that to fetch beside the cover.
    watched: Arc<Ranges>,
    /// Whether it goes on, and has no use for more than the last place.
    goes_on: bool,
    /// How many evaluations in a row read where none had.
    onward: usize,
    /// How many of those make it one that goes on.
    patience: usize,
}

impl Default for Passed {
    fn default() -> Self {
        Self {
            seen: Arc::default(),
            watched: Arc::default(),
            goes_on: false,
            onward: 0,
            patience: ONWARD,
        }
    }
}

impl Passed {
    /// What to fetch beside the cover.
    pub(super) fn watched(&self) -> Arc<Ranges> {
        self.watched.clone()
    }

    /// An evaluation read `read` where the cover before it was `left`.
    pub(super) fn moved(&mut self, left: &Arc<Ranges>, read: &Ranges) {
        // The same place again: what it left is what it left before.
        if read.contains_all(left) {
            return;
        }
        if self.seen.len() > REMEMBERED {
            self.seen = Arc::default();
        }
        Arc::make_mut(&mut self.seen).merge(left);
        if self.seen.contains_all(read) {
            self.onward = 0;
            // It came back to where nothing was fetched. Each such time
            // doubles how far it has to go on, so that one that comes back
            // every so often misses a few times and not each time.
            if !left.contains_all(read) && !self.watched.contains_all(read) {
                self.goes_on = false;
                self.patience = self.patience.saturating_mul(2);
            }
        } else {
            self.onward += 1;
            self.goes_on |= self.onward >= self.patience;
        }
        self.watched = match self.goes_on {
            true => left.clone(),
            false => self.seen.clone(),
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dialog_corpus::Key;
    use std::collections::BTreeSet;

    /// The place of a window at `at`.
    fn place(at: u8) -> Arc<Ranges> {
        let mut ranges = Ranges::new();
        let key = |last: u8| Key::from(vec![7, at, last]);
        ranges.insert(key(0)..=key(9));
        Arc::new(ranges)
    }

    /// How many moves of a window over `places` came to one that was seen
    /// before and not fetched, and how many places are watched at the end.
    fn follow(places: impl IntoIterator<Item = u8>) -> (usize, usize) {
        let mut passed = Passed::default();
        let mut left: Option<Arc<Ranges>> = None;
        let mut seen = BTreeSet::new();
        let mut missed = 0;
        for at in places {
            let read = place(at);
            if let Some(left) = &left {
                let fetched = left.contains_all(&read) || passed.watched().contains_all(&read);
                missed += usize::from(seen.contains(&at) && !fetched);
                passed.moved(left, &read);
            }
            seen.insert(at);
            left = Some(read);
        }
        (missed, passed.watched().len())
    }

    /// A window that swings, or goes round a few places, finds each fetched.
    #[dialog_common::test]
    fn it_watches_every_place_of_a_window_that_comes_back() {
        for round in 2..=4 {
            let (missed, watched) = follow((0..40).map(|at| at % round));
            assert_eq!((missed, watched), (0, usize::from(round)), "round {round}");
        }
        // Two places it comes back to, and a new one after them.
        let strays = (0..60).map(|at| if at % 3 == 2 { 100 + at } else { at % 3 });
        assert_eq!(follow(strays).0, 0);
    }

    /// A window that walks on watches the place it left and no other.
    #[dialog_common::test]
    fn it_watches_one_place_of_a_window_that_goes_on() {
        assert_eq!(follow(0..100), (0, 1));
    }

    /// One that comes back after a long way misses once for that way, and
    /// one that does it time and again a few times in all.
    #[dialog_common::test]
    fn it_misses_a_few_times_however_long_the_round() {
        assert_eq!(follow((0..200).map(|at| at % 10)).0, 1);
        let there_and_back = (0..240u8).map(|at| {
            let at = at % 40;
            if at < 20 { at } else { 40 - at }
        });
        assert!(follow(there_and_back).0 <= 2);
    }

    /// Only so many ranges are remembered.
    #[dialog_common::test]
    fn it_forgets_what_was_read_long_ago() {
        let mut passed = Passed::default();
        let wide = |at: u8| {
            let mut ranges = Ranges::new();
            for one in 0..200u8 {
                let key = |last: u8| Key::from(vec![7, at, one, last]);
                ranges.insert(key(0)..=key(9));
            }
            Arc::new(ranges)
        };
        for at in 0..100 {
            passed.moved(&wide(at), &wide(at + 1));
            assert!(passed.seen.len() <= REMEMBERED + 200);
        }
    }
}
