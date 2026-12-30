//! What a run writes over a value of a person's, where another device wrote
//! one apart: the text of a notebook's cell, the page a space opens on.
//!
//! A run says in 0.6's words what stood there, and that is no edit of
//! anybody's. What someone wrote meanwhile on another device stands beside it
//! after a sync, and the store reads the one that was written after more
//! commits: the run's, often. So a run leaves on each value it writes how old
//! the one is that it was made of, and the later one by that age stands.

use std::collections::{BTreeMap, BTreeSet};

use dialog_corpus::{Entity, Fact, Relation, Selector, Value};
use dialog_notation::live::Reader;
use dialog_repository::Branch;
use futures_util::{StreamExt as _, TryStreamExt as _, stream};
use sha2::{Digest as _, Sha256};

use crate::names::HOME;
use crate::store::{READS, ReadError};

/// The relation of a block's text.
pub(crate) const SOURCE: &str = "xyz.tonk.notebook.block/source";

/// The relation of a route's page.
pub(crate) const ROUTED: &str = "xyz.tonk.route/concept";

/// Where a value stands: its relation and its entity.
pub(crate) type Place = (String, Entity);

/// What a person wrote last in one place.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Latest {
    pub is: Value,
    /// The causal depth of the commit that a person wrote it in.
    pub age: u64,
    /// Whether another one, that a run wrote, is read in its place.
    pub hidden: bool,
    /// Whether none else stands there.
    pub alone: bool,
}

pub(crate) fn place(fact: &Fact) -> Place {
    (fact.the.to_string(), fact.of.clone())
}

/// What a run says of a value it writes: its age, which one it is, and the
/// relation it is of.
pub(crate) fn aged(the: &str, is: &Value, age: u64) -> String {
    format!("{age} {} {the}", sum(is))
}

fn sum(is: &Value) -> String {
    let sum = Sha256::digest(is.to_bytes());
    sum[..16].iter().map(|byte| format!("{byte:02x}")).collect()
}

/// What a person wrote last in each block of `branch`, in `places`, for the
/// page the space opens on and that of each route, and wherever a run wrote a value and has `said` so.
pub(crate) async fn latest<E: Reader>(
    branch: &Branch,
    said: impl Iterator<Item = (&Entity, &str)>,
    places: impl Iterator<Item = Place>,
    env: &E,
) -> Result<BTreeMap<Place, Latest>, ReadError> {
    let home = format!("id:{HOME}").parse()?;
    let mut places: BTreeSet<Place> = places.collect();
    places.insert(("db.name/referent".into(), home));
    // A peer may have written any of them. One that says no age says nothing.
    let mut ages: BTreeMap<(Place, &str), u64> = BTreeMap::new();
    for (of, said) in said {
        let mut words = said.splitn(3, ' ');
        if let (Some(age), Some(sum), Some(the)) = (words.next(), words.next(), words.next())
            && let Ok(age) = age.parse()
            && the.parse::<Relation>().is_ok()
        {
            let place = (the.to_string(), of.clone());
            places.insert(place.clone());
            let held = ages.entry((place, sum)).or_insert(age);
            *held = age.max(*held);
        }
    }
    // The blocks are read in one scan, and the routes.
    const WHOLE: [&str; 2] = [SOURCE, ROUTED];
    let mut reads = Vec::new();
    for the in WHOLE {
        reads.push(Selector::new().the(the.parse()?));
    }
    let single = |(the, _): &Place| !WHOLE.contains(&the.as_str());
    for (the, of) in places.into_iter().filter(single) {
        reads.push(Selector::new().the(the.parse()?).of(of));
    }
    let read = async |facts| -> Result<Vec<_>, ReadError> {
        let facts = branch.claims().select(facts).perform(env).await?;
        Ok(facts.try_collect().await?)
    };
    let reads: Vec<_> = reads.into_iter().map(read).collect();
    let found: Vec<Vec<_>> = stream::iter(reads).buffered(READS).try_collect().await?;
    let mut held: BTreeMap<Place, Vec<_>> = BTreeMap::new();
    for row in found.into_iter().flatten() {
        // One that does not parse is passed over by every read.
        let Ok(fact) = row.to_owned() else {
            continue;
        };
        let read = row.standing();
        let place = place(&fact);
        let sum = sum(&fact.is);
        let written = read.map_or(0, |(edition, _)| edition.value());
        let age = ages.get(&(place.clone(), sum.as_str())).copied();
        let found = (age.unwrap_or(written), read, sum, fact.is);
        held.entry(place).or_default().push(found);
    }
    let settled = held.into_iter().filter_map(|(place, found)| {
        let alone = found.len() == 1;
        let read = found.iter().max_by_key(|(_, read, ..)| *read)?.0;
        let latest = found
            .into_iter()
            .max_by(|a, b| (a.0, a.1, &a.2).cmp(&(b.0, b.1, &b.2)));
        let (age, _, _, is) = latest?;
        let latest = Latest {
            is,
            age,
            hidden: age > read,
            alone,
        };
        Some((place, latest))
    });
    Ok(settled.collect())
}
