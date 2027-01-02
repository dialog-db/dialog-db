//! What a subscription read before, and fetches still.
//!
//! A poll fetches the leaves that changed inside its cover all at once, as
//! it compares the trees, and an evaluation after it finds them there. The
//! cover of a whole evaluation is what that one read. What a peer changed
//! where the read was before would so be missing once it comes back there,
//! and be fetched a level later: a window that swings, or one that walks on
//! over rows whose links lead anywhere. So the comparison fetches beside the
//! cover what changed everywhere the read was.
//!
//! That is fetched and no more: a change there is none of the read's.

use std::sync::Arc;

use super::Ranges;

/// How many ranges are remembered before all but the last read's are
/// forgotten. A window over a list reads a few of its own for each entity it
/// shows, so this is some ten thousands of entities.
const REMEMBERED: usize = 65_536;

/// Where a subscription read before its last evaluation, without a gap in
/// time: each poll since a place was read has fetched what changed there.
/// Elsewhere neither tree is held, and to compare them there is to fetch both.
#[derive(Default)]
pub(super) struct Passed {
    watched: Arc<Ranges>,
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
        if self.watched.len() > REMEMBERED {
            self.watched = left.clone();
        } else {
            Arc::make_mut(&mut self.watched).merge(left);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dialog_corpus::Key;

    /// The place of a window at `at`, of as many ranges as `wide` says.
    fn place(at: u16, wide: u16) -> Arc<Ranges> {
        let mut ranges = Ranges::new();
        for one in 0..wide {
            let key = |last: u8| {
                let ([a, b], [c, d]) = (at.to_be_bytes(), one.to_be_bytes());
                Key::from(vec![7, a, b, c, d, last])
            };
            ranges.insert(key(0)..=key(9));
        }
        Arc::new(ranges)
    }

    /// Wherever a window goes, and however far, what it comes back to was
    /// fetched all along.
    #[dialog_common::test]
    fn it_watches_everywhere_a_window_was() {
        let there_and_back = (0..100).chain((0..100).rev());
        let round = (0..200).map(|at| at % 7);
        let places: Vec<u16> = there_and_back.chain(round).chain([500, 3]).collect();
        let mut passed = Passed::default();
        for (nth, step) in places.windows(2).enumerate() {
            let read = place(step[1], 1);
            passed.moved(&place(step[0], 1), &read);
            // What it reads now is its cover, and is fetched for that.
            for at in places[..=nth].iter().filter(|at| **at != step[1]) {
                let left = place(*at, 1);
                assert!(passed.watched().contains_all(&left), "{at} at {nth}");
            }
        }
    }

    /// Only so many ranges are remembered, and the last place always.
    #[dialog_common::test]
    fn it_forgets_what_was_read_long_ago() {
        let mut passed = Passed::default();
        let mut forgot = false;
        for at in 0..40 {
            let left = place(at, 2_000);
            passed.moved(&left, &place(at + 1, 2_000));
            let watched = passed.watched();
            assert!(watched.len() <= REMEMBERED + 2_000);
            assert!(watched.contains_all(&left), "{at}");
            forgot |= !watched.contains_all(&place(0, 2_000));
        }
        assert!(forgot);
    }
}
