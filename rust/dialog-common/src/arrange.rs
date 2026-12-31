//! Sorting and collecting that compile small.
//!
//! `slice::sort` is compiled again for every type it sorts and every way it
//! compares, about 5 KB each time, and collecting into a `BTreeMap` or a
//! `BTreeSet` brings a sort with it. A browser downloads each of those.
//!
//! [`Arrange`] sorts the positions of the elements, in one copy of the sort
//! for all of them, and then swaps the elements to their places. [`Gather`]
//! inserts one element after another. Both answer what the ordinary way
//! answers, and take longer on many elements: what sorts rows, or runs for
//! each commit or query, keeps `sort` and `collect`.

use core::cmp::Ordering;

/// Where each of `len` elements belongs in the order `compare` puts their
/// positions in. Equal elements stay in the order they are in.
#[inline(never)]
fn places(len: usize, compare: &mut dyn FnMut(usize, usize) -> Ordering) -> Vec<usize> {
    let mut order: Vec<usize> = (0..len).collect();
    order.sort_by(|a, b| compare(*a, *b));
    let mut places = vec![0; len];
    for (to, from) in order.into_iter().enumerate() {
        places[from] = to;
    }
    places
}

/// Bring each element to its place by swapping two at a time.
#[inline(never)]
fn settle(mut places: Vec<usize>, swap: &mut dyn FnMut(usize, usize)) {
    for at in 0..places.len() {
        while places[at] != at {
            let to = places[at];
            swap(at, to);
            places.swap(at, to);
        }
    }
}

/// Stable sorting for a slice that is short or rarely sorted: see the
/// [module](self) for when to use it.
pub trait Arrange<T> {
    /// What `sort` does.
    fn arrange(&mut self)
    where
        T: Ord;

    /// What `sort_by` does.
    fn arrange_by<F: FnMut(&T, &T) -> Ordering>(&mut self, compare: F);

    /// What `sort_by_key` does.
    fn arrange_by_key<K: Ord, F: FnMut(&T) -> K>(&mut self, key: F);
}

impl<T> Arrange<T> for [T] {
    fn arrange(&mut self)
    where
        T: Ord,
    {
        self.arrange_by(T::cmp)
    }

    fn arrange_by<F: FnMut(&T, &T) -> Ordering>(&mut self, mut compare: F) {
        if self.len() < 2 {
            return;
        }
        let places = places(self.len(), &mut |a, b| compare(&self[a], &self[b]));
        settle(places, &mut |a, b| self.swap(a, b));
    }

    fn arrange_by_key<K: Ord, F: FnMut(&T) -> K>(&mut self, mut key: F) {
        self.arrange_by(|a, b| key(a).cmp(&key(b)))
    }
}

/// Collecting into a map or a set that is small or rarely made: see the
/// [module](self) for when to use it.
pub trait Gather: Iterator + Sized {
    /// What `collect` does for a collection that starts empty. Of two
    /// entries with one key the later one stays, as with `collect`.
    fn gather<B: Default + Extend<Self::Item>>(self) -> B {
        let mut gathered = B::default();
        gathered.extend(self);
        gathered
    }
}

impl<I: Iterator> Gather for I {}

#[cfg(test)]
mod tests {
    use super::{Arrange as _, Gather as _};
    use std::collections::{BTreeMap, BTreeSet};

    /// Lists of every length up to 40 and one of 1,000, with many equal keys,
    /// each element with the place it began at.
    fn lists() -> impl Iterator<Item = Vec<(u32, usize)>> {
        let mut seed = 0x2545_f491_u32;
        let mut next = move || {
            seed ^= seed << 13;
            seed ^= seed >> 17;
            seed ^= seed << 5;
            seed
        };
        (0..40).chain([1_000]).flat_map(move |len| {
            [2, 7, u32::MAX].map(|keys| (0..len).map(|at| (next() % keys, at)).collect())
        })
    }

    #[dialog_macros::test]
    fn it_sorts_as_slices_sort() {
        for list in lists() {
            let (mut plain, mut small) = (list.clone(), list.clone());
            plain.sort_by_key(|(key, _)| *key);
            small.arrange_by_key(|(key, _)| *key);
            assert_eq!(small, plain, "by key");

            let (mut plain, mut small) = (list.clone(), list.clone());
            plain.sort_by(|a, b| b.0.cmp(&a.0));
            small.arrange_by(|a, b| b.0.cmp(&a.0));
            assert_eq!(small, plain, "by comparing");

            let (mut plain, mut small) = (list.clone(), list);
            plain.sort();
            small.arrange();
            assert_eq!(small, plain);
        }
    }

    #[dialog_macros::test]
    fn it_gathers_what_collect_collects() {
        for list in lists() {
            let plain: BTreeMap<u32, usize> = list.iter().copied().collect();
            let small: BTreeMap<u32, usize> = list.iter().copied().gather();
            assert_eq!(small, plain);
            let plain: BTreeSet<u32> = list.iter().map(|(key, _)| *key).collect();
            let small: BTreeSet<u32> = list.iter().map(|(key, _)| *key).gather();
            assert_eq!(small, plain);
        }
    }
}
