//! The texts of a space's notebooks, where a run on one device and a person
//! on another wrote one apart.
//!
//! A run writes a converted cell over the text a person wrote, and that is no
//! edit of anybody's. What someone wrote meanwhile on another device stands
//! beside it after a sync, and the store reads the one that was written after
//! more commits: the run's, often. So a run leaves on each text it writes how
//! old the text is that it was made of, and the later one by that age stands.

use std::collections::BTreeMap;

use dialog_corpus::{Entity, Selector, Value};
use dialog_notation::live::Reader;
use dialog_repository::Branch;
use futures_util::TryStreamExt as _;
use sha2::{Digest as _, Sha256};

use crate::store::ReadError;

/// The relation of a block's text.
pub(crate) const SOURCE: &str = "xyz.tonk.notebook.block/source";

/// What a person wrote last in a block.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Text {
    pub source: String,
    /// The causal depth of the commit that a person wrote it in.
    pub age: u64,
    /// Whether another one, that a run wrote, is read in its place.
    pub hidden: bool,
}

/// What a run says of a text it writes: its age, and which text it is.
pub(crate) fn aged(source: &str, age: u64) -> String {
    let sum = Sha256::digest(source.as_bytes());
    let sum: String = sum[..16].iter().map(|byte| format!("{byte:02x}")).collect();
    format!("{age} {sum}")
}

/// The text of each block of `branch`, where runs have said `said` of those
/// they wrote.
pub(crate) async fn texts<E: Reader>(
    branch: &Branch,
    said: impl Iterator<Item = (&Entity, &str)>,
    env: &E,
) -> Result<BTreeMap<Entity, Text>, ReadError> {
    // A peer may have written any of them. One that says no age says nothing.
    let mut ages: BTreeMap<(&Entity, &str), u64> = BTreeMap::new();
    for (of, said) in said {
        if let Some((age, sum)) = said.split_once(' ')
            && let Ok(age) = age.parse()
        {
            let held = ages.entry((of, sum)).or_insert(age);
            *held = age.max(*held);
        }
    }
    let blocks = Selector::new().the(SOURCE.parse()?);
    let blocks = branch.claims().select(blocks).perform(env).await?;
    let mut blocks = Box::pin(blocks);
    let mut held: BTreeMap<Entity, Vec<_>> = BTreeMap::new();
    while let Some(block) = blocks.try_next().await? {
        let read = block.standing();
        // One that does not parse is passed over by every read.
        let Ok(fact) = block.to_owned() else {
            continue;
        };
        let Value::String(source) = fact.is else {
            continue;
        };
        let named = aged(&source, 0);
        let sum = named.split_once(' ').map_or("", |(_, sum)| sum);
        let written = read.map_or(0, |(edition, _)| edition.value());
        let age = ages.get(&(&fact.of, sum)).copied().unwrap_or(written);
        held.entry(fact.of).or_default().push((age, read, source));
    }
    let settled = held.into_iter().filter_map(|(of, mut texts)| {
        let read = texts.iter().max_by_key(|(_, read, _)| *read)?.0;
        texts.sort();
        let (age, _, source) = texts.pop()?;
        let hidden = age > read;
        Some((
            of,
            Text {
                source,
                age,
                hidden,
            },
        ))
    });
    Ok(settled.collect())
}
