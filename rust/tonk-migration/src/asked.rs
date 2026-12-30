//! What this device has asked of a branch, so that it is not asked again.
//!
//! To say that a space holds nothing to convert takes a read of every
//! definition in it. That answer is kept on the device, with the tree it was
//! given for. Asked of a later tree, only what differs between the two is
//! looked at, and only where a definition of 0.5, or what names one, can lie:
//! two trees that agree there share their nodes, and none of them is read.

use std::collections::BTreeSet;

use dialog_corpus::tree::selector_range;
use dialog_corpus::{Entity, Fact, Index, Key, Selector, Symbol, Value, named_cell};
use dialog_notation::live::Reader;
use dialog_repository::{Branch, Cell, MigrateEnv, RepositoryMemoryExt as _, Revision};
use dialog_search_tree::{Change, KeyRanges, Manifest, Prefetch};
use futures_util::TryStreamExt as _;
use futures_util::future::try_join_all;
use serde::{Deserialize, Serialize};

use crate::migrate::DOMAIN;
use crate::names::hashed;
use crate::store::{DOMAINS, INDEXES, ReadError, SOURCE, defining, is_of_0_5, opens};

/// Who asked: another release may answer otherwise of the same space, so every
/// device asks once more. The number after its version counts up where
/// [`standing`](crate::standing) does within one.
const BY: &str = concat!(env!("CARGO_PKG_VERSION"), " 1");

/// The cell of the branch that holds the answer. It stays on the device.
const CELL: &str = "tonk-migration";

/// That a space held nothing to convert.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Asked {
    by: String,
    /// The root of the tree it was asked of.
    tree: [u8; 32],
    /// The addresses of 0.5 that a fact is not to name any more.
    named: BTreeSet<String>,
}

fn cell(branch: &Branch) -> Cell<Asked> {
    branch.subject().branch(branch.name()).cell(CELL)
}

/// Whether `branch` held nothing to convert when it was asked last, and
/// nothing has come to it since that could be. `false` says nothing: the
/// space has to be read.
pub(crate) async fn still<E: MigrateEnv + Reader>(
    branch: &Branch,
    head: &Revision,
    env: &E,
) -> Result<bool, ReadError> {
    let cell = cell(branch);
    cell.resolve().perform(env).await?;
    let Some(asked) = cell.content().filter(|asked| asked.by == BY) else {
        return Ok(false);
    };
    let tree = *head.tree.hash();
    if asked.tree == tree {
        return Ok(true);
    }
    if Box::pin(brought(branch, &asked, tree, env)).await? {
        return Ok(false);
    }
    // Where another tab was first, its answer is as good.
    let _ = cell.publish(Asked { tree, ..asked }).perform(env).await;
    Ok(true)
}

/// Keep that `branch` holds nothing to convert at `head`, where no fact is to
/// name one of the addresses `named`.
pub(crate) async fn keep<E: MigrateEnv + Reader>(
    branch: &Branch,
    head: &Revision,
    named: BTreeSet<String>,
    env: &E,
) {
    let cell = cell(branch);
    let asked = Asked {
        by: BY.into(),
        tree: *head.tree.hash(),
        named,
    };
    // Not kept, it is asked again.
    if cell.resolve().perform(env).await.is_ok() {
        let _ = cell.publish(asked).perform(env).await;
    }
}

/// Whether the tree at `now` differs from the one `asked` is of in anything
/// that could be to convert.
async fn brought<E: MigrateEnv + Reader>(
    branch: &Branch,
    asked: &Asked,
    now: [u8; 32],
    env: &E,
) -> Result<bool, ReadError> {
    let index = |tree| Index::at(branch.subject(), <[u8; 32]>::into(tree));
    let (then, now) = (index(asked.tree), index(now));
    let manifest = now.manifest(env).await?;
    let mut scope = KeyRanges::new();
    for range in ranges(&asked.named, &manifest)? {
        scope.insert(range);
    }
    let scope: Vec<_> = scope
        .iter()
        .map(|(from, to)| from.clone()..=to.clone())
        .collect();
    let mut rules = BTreeSet::new();
    {
        let changes = then.differentiate_within_with(&now, &scope, env, env, Prefetch::Eager);
        let mut changes = Box::pin(changes);
        while let Some(change) = changes.try_next().await? {
            let (Change::Add(entry) | Change::Remove(entry)) = change;
            // One that does not parse is passed over by every read.
            let Some((of, the)) = named_cell(&entry.key) else {
                continue;
            };
            let name = the.name().to_string();
            match the.domain().to_string().as_str() {
                "dialog.rule" if name == SOURCE || INDEXES.contains(&name.as_str()) => {
                    rules.insert(of);
                }
                "dialog.rule" => {}
                "dialog.concept" if name != "transient" => {}
                domain if within(domain) => return Ok(true),
                // It names a definition, or is said of one.
                _ => {
                    let fact = Fact {
                        the,
                        of,
                        is: Value::Boolean(true),
                    };
                    if !defining(&fact) || opens(&fact) {
                        return Ok(true);
                    }
                }
            }
        }
    }
    // A rule of 0.6 is what a person writes there every day.
    let old = rules.into_iter().map(|rule| is_of_0_5(branch, rule, env));
    Ok(try_join_all(old).await?.contains(&true))
}

/// Whether `domain` is one of those a space is read from.
fn within(domain: &str) -> bool {
    let mut domains = domains();
    domains.any(|of| {
        let rest = domain.strip_prefix(of);
        rest.is_some_and(|rest| rest.is_empty() || rest.starts_with('.'))
    })
}

/// Where a definition of 0.5 has its facts, and a run its own.
///
/// The cells of a notebook are not among them: see
/// [`standing`](crate::standing).
fn domains() -> impl Iterator<Item = &'static str> {
    let read = DOMAINS.into_iter();
    read.filter(|domain| *domain != "xyz.tonk.notebook.block")
        .chain([DOMAIN])
}

/// Where in a tree that could lie.
fn ranges(
    named: &BTreeSet<String>,
    manifest: &Manifest,
) -> Result<Vec<std::ops::RangeInclusive<Key>>, ReadError> {
    let mut ranges = Vec::new();
    for domain in domains() {
        let domain: Symbol = domain.parse()?;
        let facts = Selector::new().with_domain(&domain);
        ranges.push(selector_range(&facts, manifest));
    }
    for address in named {
        let entity: Entity = address.parse()?;
        if hashed(address) {
            let said = Selector::new().of(entity.clone());
            ranges.push(selector_range(&said, manifest));
        }
        let names = Selector::new().is(Value::Entity(entity));
        ranges.push(selector_range(&names, manifest));
    }
    Ok(ranges)
}
