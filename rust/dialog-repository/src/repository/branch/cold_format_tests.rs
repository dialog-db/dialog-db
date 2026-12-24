//! A replica that holds none of the trees reads two branches together, one of
//! them in the storage format up to v0.2.0, in the round trips it takes
//! where both are in one format, but for the first page of a long list of
//! numbers, which takes one more.

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, Entity, Fact, Instruction, Relation, Value};
use dialog_credentials::Credential;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
use dialog_query::attribute::Relation as Named;
use dialog_query::query::PremiseQuery;
use dialog_query::types::Any;
use dialog_query::{AttributeQuery, Premise, Proposition, Term};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use futures_util::{StreamExt as _, TryStreamExt as _};

use crate::helpers::{Counting, Order, connect};
use crate::{Download, RepositoryExt as _, SiteAddress};

/// The value at `at` of a list of `kind`: only numbers stand in another order
/// in the older format, and `mixed` has two types of them by turns.
fn value(kind: &str, at: usize) -> Result<Value> {
    Ok(match kind {
        "links" => Value::Entity(format!("item:{at:08}").parse()?),
        "naturals" => Value::UnsignedInt(at as u128),
        "mixed" if at % 20 == 0 => Value::UnsignedInt(at as u128),
        "mixed" => Value::Float(at as f64 + 0.5),
        _ => Value::String(format!("{at:08}")),
    })
}

fn facts(kind: &str, at: impl Iterator<Item = usize>) -> Result<Changes> {
    at.map(|at| {
        Ok(Instruction::Assert(
            Fact {
                the: "doc/list".parse()?,
                of: "doc:1".parse()?,
                is: value(kind, at)?,
            },
            Cardinality::Many,
        ))
    })
    .collect::<Result<Vec<_>>>()
    .map(|facts| facts.into_iter().collect())
}

/// What one read took: its rows, its round trips and the blocks it fetched.
type Read = (usize, usize, usize);

/// The older format keeps the numbers of a cell in another order, so a read
/// beside a branch in the newer one holds them until it has them all, to
/// compare the copies of a claim (#1282). A read of one value has them all
/// in any case. A first page of a list has not, where the newer branch comes
/// first and the list is longer than a leaf: it waits once more.
#[dialog_common::test]
async fn it_reads_across_two_formats_in_the_trips_of_one() -> Result<()> {
    for kind in ["links", "text", "naturals", "mixed"] {
        for size in [1, 1_000, 10_000] {
            let alike = reads(kind, size, false).await?;
            let differ = reads(kind, size, true).await?;
            for (alike, differ) in alike.into_iter().zip(differ) {
                let ((cardinality, new_first), alike) = alike;
                let (_, differ) = differ;
                let numbers = matches!(kind, "naturals" | "mixed");
                let page = cardinality == Cardinality::Many && new_first && size >= 1_000;
                let more = usize::from(numbers && page);
                let case = format!("{size} {kind}, {cardinality:?}, new first {new_first}");
                assert_eq!(differ.0, alike.0, "{case}: rows");
                assert!(
                    differ.1 <= alike.1 + more,
                    "{case}: {differ:?} rows, trips and blocks, and {alike:?} in one format"
                );
                // A read of the whole list takes the leaves the format makes of
                // it, which are not as many in each.
                if more == 0 && cardinality == Cardinality::Many {
                    assert!(
                        differ.2 <= alike.2 + 4,
                        "{case}: {differ:?} rows, trips and blocks, and {alike:?} in one format"
                    );
                }
            }
        }
    }
    Ok(())
}

/// What a cold replica takes to read a list of `size` values of `kind` in one
/// branch beside two in another, by the read's cardinality and by whether the
/// short branch comes first. The long one is in the older format where the
/// formats are `mixed`.
async fn reads(kind: &str, size: usize, mixed: bool) -> Result<Vec<((Cardinality, bool), Read)>> {
    let mut read = Vec::new();
    let seed = Seed::new(1282);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("cold-format"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("cold-format"));
    let site = FileSystem::open(&location).await?;
    repository
        .did()
        .credential()
        .key("self")
        .save(Credential::Signer(repository.credential().clone()))
        .perform(&site)
        .await?;
    let address = SiteAddress::Fs(FsAddress::new(location));
    let remote = connect("origin", address.clone(), repository.did(), &operator).await?;
    for (name, held) in [
        ("old", facts(kind, (0..size).map(|at| at * 10))?),
        ("new", facts(kind, [5, 5_000].into_iter())?),
    ] {
        let upstream = repository.branch(name).open().perform(&operator).await?;
        let served = remote.branch(name).open().perform(&operator).await?;
        upstream.set_upstream(served).perform(&operator).await?;
        let commit = upstream.transaction().integrate(held).commit();
        commit.publish().perform(&operator).await?;
        if mixed && name == "old" {
            let rewritten = upstream.rekey_storage(0).perform(&operator).await?;
            assert!(rewritten.is_some());
        }
        upstream.push().perform(&operator).await?.context("push")?;
    }
    for cardinality in [Cardinality::One, Cardinality::Many] {
        for new_first in [true, false] {
            let (session, peer) = test_session_with_peer().await;
            peer.access()
                .save(
                    repository
                        .access()
                        .claim(&repository)
                        .delegate(peer.did())
                        .perform(&operator)
                        .await?,
                )
                .perform(&session)
                .await?;
            let replica = peer
                .space(unique_name("replica"))
                .open()
                .perform(&session)
                .await?;
            let origin = connect("origin", address.clone(), repository.did(), &session).await?;
            let env = Counting::new(session.clone());
            let mut branches = Vec::new();
            for name in ["old", "new"] {
                let branch = replica.branch(name).open().perform(&session).await?;
                let tracked = origin.branch(name).open().perform(&session).await?;
                branch.set_upstream(tracked).perform(&session).await?;
                branch
                    .pull(Download::MinimalRanges)
                    .perform(&env)
                    .await?
                    .context("the replica adopts the head")?;
                branches.push(branch);
            }
            if new_first {
                branches.reverse();
            }
            let relation: Relation = "doc/list".parse()?;
            let doc: Entity = "doc:1".parse()?;
            let list = AttributeQuery::new(
                Term::<Named>::from(Named::from(relation)),
                Term::from(doc),
                Term::<Any>::var("value"),
                Term::blank(),
                Some(cardinality),
            );
            let query =
                PremiseQuery::new(vec![Premise::Assert(Proposition::from(list))], ["value"])?;
            env.reset();
            let source = branches[0].query().join(&branches[1]);
            let rows = source.select(query).perform(&env).take(20);
            let (found, rounds) = env
                .rounds(Order::Together, rows.try_collect::<Vec<_>>())
                .await;
            let took = (found?.len(), rounds.len(), rounds.iter().sum());
            read.push(((cardinality, new_first), took));
        }
    }
    Ok(read)
}
