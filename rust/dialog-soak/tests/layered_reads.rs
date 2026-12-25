//! What a read of a stack costs a replica that holds none of its layers but
//! what opening the stack read: the round trips it waits for one after
//! another, and the requests it makes.
//!
//! A read naming no layer merges the rows of every layer, and needs the first
//! row of each before it answers any. The layers are asked for them together,
//! so the round trips do not follow how many layers there are. No scenario of
//! the Replication gate reads a stack, so this test is what holds the count.
//!
//! Native only, as the whole harness is: requests are served in lockstep
//! under tokio's paused clock, so the counts repeat from run to run. One
//! test, since the count is of the process.
#![cfg(not(target_arch = "wasm32"))]

use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{
    Cardinality, Changes, Entity, FetchBudget, Speculation, Statement as _, Update as _, Value,
};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, unique_name};
use dialog_peer::{Peer, Session};
use dialog_query::attribute::{Keyed, Relation};
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::types::Any;
use dialog_query::{AttributeQuery, DeductiveRule, Premise, Proposition, Term};
use dialog_remote_fs::{FsAddress, simulation};
use dialog_repository::{
    Branch, CommitError, ConnectedReplica, Download, LayerDeclaration, LayerType, Repository,
    RepositoryExt as _, SiteAddress, contact,
};
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use dialog_varsig::{Did, Principal as _};
use futures_util::StreamExt as _;
use serde_json::json;

/// The documents each layer holds a body, a kind and a tag of.
const DOCUMENTS: usize = 600;

type Operator = Peer<VolatileSpace, Session>;

/// A read of the documents.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Read {
    /// The kind of one document, which every layer holds.
    Entity,
    /// The document of one kind.
    Value,
    /// One entry of one document's tags.
    Entry,
    /// Every kind.
    Relation,
    /// The first kind of all of them, and no more.
    First,
    /// The kind of one document, `:in _`.
    AnyLayer,
    /// The kind of one document in each layer, `:in ?layer`.
    EachLayer,
    /// The kind of one document in the primary, `:in memory:`.
    Primary,
    /// The kind of one document in the last layer.
    LastLayer,
    /// The greatest key of one document's tags.
    Key,
    /// The first poll of a live query of every kind.
    Poll,
    /// The labels of one document, which a rule stored in each layer derives
    /// from its kinds.
    Derived,
    /// The kinds and the tag of every document.
    Join,
    /// Every entry of one document in the collection `doc`: its kinds, its
    /// body and its labels.
    Entries,
}

const READS: [Read; 13] = [
    Read::Entity,
    Read::Value,
    Read::Entry,
    Read::Relation,
    Read::First,
    Read::AnyLayer,
    Read::EachLayer,
    Read::Primary,
    Read::LastLayer,
    Read::Key,
    Read::Poll,
    Read::Derived,
    Read::Join,
];

/// The layer `at` of a stack: the primary, then the durable ones.
fn layer(at: usize) -> Result<Entity> {
    match at {
        0 => Ok("memory:".parse()?),
        at => Ok(format!("memory:layer-{at}").parse()?),
    }
}

/// The replica of `subject` served at `address`, as `operator` reaches it
/// through a contact, the peer `vault`.
async fn connect(
    address: SiteAddress,
    vault: &Did,
    subject: Did,
    operator: &Operator,
) -> Result<ConnectedReplica> {
    contact(vault)
        .add_address(address)
        .name("origin")
        .perform(operator)
        .await?;
    Ok(contact("origin")
        .connect()
        .repository(subject)
        .open()
        .perform(operator)
        .await?)
}

struct Site {
    address: SiteAddress,
    vault: Did,
    repository: Repository<dialog_credentials::SignerCredential>,
    operator: Operator,
}

/// A served repository whose stack is of `layers` layers, the primary among
/// them, each holding every document, of a kind the layer has alone.
///
/// With `others`, the rule that derives the labels is in the primary alone,
/// and each layer holds that many rules of other relations: the leaves a
/// lookup of one relation's rules reads are then not the ones its
/// collection's are in.
async fn site(layers: usize, others: usize) -> Result<Site> {
    let seed = Seed::new(1_600 + (100 * others + layers) as u64);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("layered-reads"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("layered-reads"));
    let files = FileSystem::open(&location).await?;
    repository
        .did()
        .credential()
        .key("self")
        .save(dialog_credentials::Credential::Signer(
            repository.credential().clone(),
        ))
        .perform(&files)
        .await?;
    let address = SiteAddress::Fs(FsAddress::new(location));
    let vault = seed.signer("vault").await?.did();
    let remote = connect(address.clone(), &vault, repository.did(), &operator).await?;
    let upstream: Branch = repository.branch("main").open().perform(&operator).await?;
    let served = remote.branch("main").open().perform(&operator).await?;
    upstream.set_upstream(served).perform(&operator).await?;

    let mut own = Changes::new();
    for at in 1..layers {
        LayerDeclaration::new(layer(at)?, LayerType::Branch).assert(&mut own);
    }
    write(&mut own, 0)?;
    rule("doc/label")?.assert(&mut own);
    for other in 0..others {
        rule(&format!("other.at-0/r{other}"))?.assert(&mut own);
    }
    upstream
        .transact(async |transaction| Ok::<_, CommitError>(transaction.integrate(own.clone())))
        .perform(&operator)
        .await?;
    upstream.refresh(&operator).await?;
    let stack = upstream.stack().perform(&operator).await?;
    if layers > 1 {
        let mut changes = Changes::new();
        for at in 1..layers {
            write(&mut changes, at)?;
            if others == 0 {
                rule("doc/label")?.at(layer(at)?).assert(&mut changes);
            }
            for other in 0..others {
                rule(&format!("other.at-{at}/r{other}"))?
                    .at(layer(at)?)
                    .assert(&mut changes);
            }
        }
        stack.assert(changes).perform(&operator).await?;
    }
    stack
        .sync(Download::MinimalRanges)
        .perform(&operator)
        .await?;
    Ok(Site {
        address,
        vault,
        repository,
        operator,
    })
}

/// Every document, into the layer `at`.
fn write(changes: &mut Changes, at: usize) -> Result<()> {
    for document in 0..DOCUMENTS {
        for (the, is) in [
            ("doc/body", format!("{at} {document:0>200}")),
            ("doc/kind", format!("kind {document} of {at}")),
            ("doc.tag/first", format!("{document}")),
            ("doc.tag/second", format!("{document}")),
        ] {
            changes.associate_in(
                layer(at)?,
                the.parse()?,
                format!("doc:{document}").parse()?,
                Value::String(is),
                Cardinality::Many,
            );
        }
    }
    Ok(())
}

/// `the` of a document is each kind of it.
fn rule(the: &str) -> Result<DeductiveRule> {
    let rule: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": {
            "with": { "label": { "the": the, "as": "text:", "cardinality": "many" } }
        },
        "when": [{
            "assert": {
                "with": { "kind": { "the": "doc/kind", "as": "text:", "cardinality": "many" } }
            },
            "where": {
                "this": { "?": { "name": "this" } },
                "kind": { "?": { "name": "label" } }
            }
        }]
    }))?;
    Ok(rule.compile()?)
}

/// The query `read` makes of a stack of `layers` layers.
fn query(read: Read, layers: usize) -> Result<PremiseQuery> {
    if read == Read::Entries {
        let entries: Proposition = serde_json::from_value(json!({
            "assert": { "with": { "v": {
                "the": { "domain": "doc", "keyed": "dictionary" },
                "as": "text:",
                "cardinality": "many"
            } } },
            "where": {
                "this": { "entity:": "doc:7" },
                "v": { "?": { "name": "v" } },
                "v/key": { "?": { "name": "k" } }
            }
        }))?;
        return Ok(PremiseQuery::new(
            vec![Premise::Assert(entries)],
            ["v", "k"],
        )?);
    }
    let one = || -> Result<Term<Entity>> { Ok(Term::from("doc:7".parse::<Entity>()?)) };
    let any = || Term::<Any>::from(&Term::<String>::var("is"));
    let (the, of, is) = match read {
        Read::Value => (
            "doc/kind",
            Term::var("of"),
            Term::Constant(Value::String(format!("kind 7 of {}", layers - 1))),
        ),
        Read::Entry => ("doc.tag/first", one()?, any()),
        Read::Derived => ("doc/label", one()?, any()),
        Read::Relation | Read::First | Read::Poll | Read::Join => {
            ("doc/kind", Term::var("of"), any())
        }
        _ => ("doc/kind", one()?, any()),
    };
    let reading = |the: &str, of, is| -> Result<AttributeQuery> {
        let the = Relation::from(the.parse::<dialog_corpus::Relation>()?);
        let many = Some(Cardinality::Many);
        Ok(AttributeQuery::new(
            Term::from(the),
            of,
            is,
            Term::blank(),
            many,
        ))
    };
    let query = reading(the, of, is)?;
    let query = match read {
        Read::AnyLayer => query.with_layer(Term::blank()),
        Read::EachLayer => query.with_layer(Term::var("layer")),
        Read::Primary => query.with_layer(Term::Constant(Value::Entity(layer(0)?))),
        Read::LastLayer => query.with_layer(Term::Constant(Value::Entity(layer(layers - 1)?))),
        _ => query,
    };
    let selected: &[&str] = match read {
        Read::Value => &["of"],
        Read::EachLayer => &["is", "layer"],
        Read::Relation | Read::First | Read::Poll => &["of", "is"],
        Read::Join => &["of", "is", "tag"],
        _ => &["is"],
    };
    let mut premises = vec![Premise::Assert(Proposition::from(query))];
    if read == Read::Join {
        let tag = Term::<Any>::from(&Term::<String>::var("tag"));
        let tag = reading("doc.tag/first", Term::var("of"), tag)?;
        premises.push(Premise::Assert(Proposition::from(tag)));
    }
    Ok(PremiseQuery::new(premises, selected.iter().copied())?)
}

/// What a read costs.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Cost {
    trips: u64,
    requests: u64,
    blocks: u64,
}

/// What `read` costs a replica that pulled the head of `site` and opened its
/// stack, reading ahead or not.
async fn cost(site: &Site, layers: usize, read: Read, ahead: bool) -> Result<Cost> {
    let joiner = Seed::new(9_000);
    let _entropy: entropy::Seeded = joiner.entropy();
    let (session, peer) = joiner.session_with_peer().await;
    if !ahead {
        let queue = Provider::<Speculation>::execute(&session, ()).await;
        queue.set_budget(FetchBudget::ZERO);
    }
    peer.access()
        .save(
            site.repository
                .access()
                .claim(&site.repository)
                .delegate(peer.did())
                .perform(&site.operator)
                .await?,
        )
        .perform(&session)
        .await?;
    let replica = peer
        .space(joiner.name("replica"))
        .open()
        .perform(&session)
        .await?;
    let origin = connect(
        site.address.clone(),
        &site.vault,
        site.repository.did(),
        &session,
    )
    .await?;
    let branch = replica.branch("main").open().perform(&session).await?;
    let tracked = origin.branch("main").open().perform(&session).await?;
    branch.set_upstream(tracked).perform(&session).await?;
    branch
        .pull(Download::MinimalRanges)
        .perform(&session)
        .await?
        .context("the replica adopts the head")?;
    let stack = branch.stack().perform(&session).await?;
    anyhow::ensure!(stack.set_aside().is_empty(), "every layer is read");
    anyhow::ensure!(stack.layers().len() >= layers, "{:?}", stack.layers());

    simulation::lockstep(true);
    simulation::reset_tally();
    let (chain, tally, gets) = (
        simulation::longest_chain(),
        simulation::tally(),
        simulation::get_ledger(),
    );
    let (rows, expected) = match read {
        Read::First => {
            let view = stack.query();
            let mut rows = Box::pin(view.select(query(read, layers)?).perform(&session));
            let first: PremiseRow = rows.next().await.context("a first row")??;
            (usize::from(first.get("is").is_some()), 1)
        }
        Read::Key => {
            let domain = "doc.tag".parse()?;
            let keys = stack
                .query()
                .keys("doc:7".parse()?, domain, Keyed::Dictionary, None, 1)
                .perform(&session)
                .await?;
            anyhow::ensure!(keys.keys == ["second"], "{:?}", keys.keys);
            (keys.keys.len(), 1)
        }
        Read::Poll => {
            let mut live = stack.subscription(query(read, layers)?);
            let delta = live.poll(&session).await?.context("a first answer")?;
            (delta.asserted.len(), layers * DOCUMENTS)
        }
        read => {
            let rows: Vec<PremiseRow> = stack
                .query()
                .select(query(read, layers)?)
                .perform(&session)
                .try_vec()
                .await?;
            let expected = match read {
                Read::Relation | Read::Join => layers * DOCUMENTS,
                Read::Entity | Read::AnyLayer | Read::EachLayer | Read::Derived => layers,
                Read::Entries => 3 * layers,
                _ => 1,
            };
            (rows.len(), expected)
        }
    };
    let cost = Cost {
        trips: simulation::longest_chain() - chain,
        requests: simulation::tally().since(&tally).total().0,
        blocks: simulation::get_ledger().since(&gets).unique_blocks(),
    };
    simulation::lockstep(false);
    anyhow::ensure!(rows == expected, "{read:?}: {rows} rows, not {expected}");
    Ok(cost)
}

/// The most round trips and requests a cold `read` over `layers` layers
/// takes.
///
/// A read naming no layer asks each once whether a rule derives the relation
/// and once for its rows; one naming a layer asks that one alone for rows. The
/// requests are what they were when the layers were asked in turn, and the
/// round trips were as many as the requests, or nearly.
///
/// What reads a whole relation meets the next leaf of each layer where the
/// merge reaches it, one layer after another.
fn most(read: Read, layers: u64) -> (u64, u64) {
    let several = layers > 1;
    match read {
        Read::Key => (1, layers),
        Read::Primary | Read::LastLayer => (2 + u64::from(several), layers + 1),
        Read::Relation | Read::Poll | Read::Join => match layers {
            1 => (2, 2),
            2 => (3, 4),
            3 => (4, 8),
            _ => (7, 22),
        },
        _ => (2 + u64::from(several), 2 * layers),
    }
}

/// The layers of a stack, the other rules each holds, and the round trips and
/// requests a read takes of it, not reading ahead and reading ahead.
type Others = (usize, usize, [(u64, u64); 2]);

/// The layers of a stack, the rules of other relations each holds, and the
/// most round trips and requests a cold read of what a rule derives takes of
/// it, reading what it asks for alone and reading ahead. Asked in turn it took
/// as many requests, and 33 where it takes 25.
const OTHERS: [Others; 4] = [
    (1, 60, [(3, 3), (3, 4)]),
    (2, 10, [(3, 4), (3, 4)]),
    (8, 10, [(3, 14), (4, 16)]),
    (8, 60, [(4, 18), (5, 25)]),
];

/// As [`OTHERS`], of the entries of a collection, one of them derived: a trip
/// for the names of the relations rules derive into it and for the entries
/// stored, and one for the rules, whose names the first brings. Reading ahead
/// takes one more from three layers on.
const ENTRIES: [Others; 4] = [
    (1, 10, [(1, 2), (1, 2)]),
    (1, 60, [(2, 3), (2, 4)]),
    (3, 60, [(2, 8), (3, 14)]),
    (10, 60, [(2, 21), (3, 29)]),
];

/// The round trips of a cold read do not follow how many layers the stack
/// has, and it asks for no more than it did when it asked them in turn.
#[tokio::test(start_paused = true)]
async fn it_reads_its_layers_together() -> Result<()> {
    let mut over = Vec::new();
    for layers in [1, 2, 3, 8] {
        let site = site(layers, 0).await?;
        for read in READS {
            let (trips, requests) = most(read, layers as u64);
            for ahead in [false, true] {
                let cost = cost(&site, layers, read, ahead)
                    .await
                    .with_context(|| format!("{read:?} of {layers}"))?;
                let case = format!("{layers} layers, {read:?}, ahead {ahead}: {cost:?}");
                println!("{case}");
                if cost.trips > trips || cost.requests > requests || cost.blocks > requests {
                    over.push(format!("{case}, at most {trips} and {requests}"));
                }
            }
        }
    }
    // The names of the relations rules derive into a collection are read
    // together, not a leaf after another, and the entries stored beside them.
    for (layers, others, most) in ENTRIES {
        let site = site(layers, others).await?;
        for (ahead, (trips, requests)) in [false, true].into_iter().zip(most) {
            let cost = cost(&site, layers, Read::Entries, ahead).await?;
            let case =
                format!("{layers} layers of {others} others, entries, ahead {ahead}: {cost:?}");
            println!("{case}");
            if cost.trips > trips || cost.requests > requests {
                over.push(format!("{case}, at most {trips} and {requests}"));
            }
        }
    }
    // A lookup of a relation's rules that is found is not dropped while its
    // collection's is on its way to every layer: what that one fetches is
    // read next, and would be fetched again.
    for (layers, others, most) in OTHERS {
        let site = site(layers, others).await?;
        for (ahead, (trips, requests)) in [false, true].into_iter().zip(most) {
            let cost = cost(&site, layers, Read::Derived, ahead).await?;
            let case = format!("{layers} layers of {others} other rules, ahead {ahead}: {cost:?}");
            println!("{case}");
            if cost.trips > trips || cost.requests > requests {
                over.push(format!("{case}, at most {trips} and {requests}"));
            }
        }
    }
    assert!(over.is_empty(), "{over:#?}");
    Ok(())
}
