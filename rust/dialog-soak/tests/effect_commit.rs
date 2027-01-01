//! What a commit costs a replica that holds none of the tree but its
//! root, where effects are stored: the round trips it waits for one after
//! another, and the blocks it fetches.
//!
//! An effect fires on the relation in its head alone
//! (dialog-db/dialog-db#1339). Where that relation is derived, a commit
//! reads it as it stood before the commit too, where the commit can have
//! moved it, and that read may put no round trip behind another. No scenario of the Replication gate commits
//! where an effect is stored, so this test is what holds the count.
//!
//! Native only, as the whole harness is: requests are served in lockstep
//! under tokio's paused clock, so the counts repeat from run to run, but
//! for the commit installing an effect, which takes 33 to 37 round trips.
//! One test, since the count is of the process.
#![cfg(not(target_arch = "wasm32"))]
#![allow(deprecated)]

use std::ops::Range;

use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{
    Cardinality, Changes, Entity, Fact, FetchBudget, Instruction, Speculation, Update as _, Value,
};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, unique_name};
use dialog_peer::{Peer, Session};
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::rule::canonical::{Label, Trigger};
use dialog_query::{DeductiveRule, InductiveRule};
use dialog_remote_fs::FsAddress;
use dialog_remote_fs::simulation;
use dialog_repository::{
    Branch, ConnectedReplica, Download, LayerDeclaration, LayerType, Repository,
    RepositoryExt as _, SiteAddress, Transient, contact,
};
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use dialog_varsig::{Did, Principal as _};
use serde_json::json;

/// The documents upstream holds, each with a body.
const DOCUMENTS: usize = 1_500;

/// The round trips opening a stack takes, whatever number of layers it has.
const OPENED: u64 = 4;

/// The two documents a replica commits a kind of after a pull that changed
/// [`PULLED`]. Their facts lie beside its facts in the tree, so the blocks
/// that read them came with it.
const BESIDE: [usize; 2] = [7, 6];

/// The same, their facts apart from what the pull changed.
const APART: [usize; 2] = [300, 400];

/// The document a pull into the durable layers changes.
const PULLED: usize = 8;

/// The round trips a commit takes after a pull that moved every layer, where
/// its write triggers a derived head, whatever number of layers there is.
const SETTLED: u64 = 2;

/// The same where the write only marks the documents the pull changed: what
/// the pull brought is read ahead for.
const FORESEEN: u64 = 2;

type Operator = Peer<VolatileSpace, Session>;

fn fact(the: &str, of: &str, is: &str) -> Result<Instruction> {
    Ok(Instruction::Assert(
        Fact {
            the: the.parse()?,
            of: of.parse()?,
            is: Value::String(is.into()),
        },
        Cardinality::One,
    ))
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

/// `the` of each of `documents`, in each of `layers` durable layers.
fn layered(layers: usize, the: &str, documents: Range<usize>, is: &str) -> Result<Changes> {
    let mut changes = Changes::new();
    for layer in 0..layers {
        for at in documents.clone() {
            changes.associate_in(
                format!("memory:layer-{layer}").parse()?,
                the.parse()?,
                format!("doc:{at}").parse()?,
                Value::String(format!("{is} {at:0>200}")),
                Cardinality::One,
            );
        }
    }
    Ok(changes)
}

/// The relation the rule `at` derives `doc/label` from.
fn source(at: usize) -> String {
    match at {
        0 => "doc/title".into(),
        at => format!("doc/title-{at}"),
    }
}

/// `doc/label` of a document is its [`source`] `at`: a derived trigger.
fn label_rule(at: usize) -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": {
            "with": { "label": { "the": "doc/label", "as": "text:", "cardinality": "one" } }
        },
        "when": [{
            "assert": { "with": { "title": { "the": source(at), "as": "text:" } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "title": { "?": { "name": "label" } }
            }
        }]
    }))?;
    Ok(descriptor.compile()?)
}

/// The effect `at`: on `trigger`, read in the layer `head` or in any, and on
/// `doc/kind` as well where `each`, it copies the document's kind where the
/// copy differs.
fn effect(at: usize, trigger: &str, each: bool, head: Option<&str>) -> Result<InductiveRule> {
    let on = match head {
        Some(layer) => json!({ "the": trigger, "as": "text:", "in": layer }),
        None => json!({ "the": trigger, "as": "text:" }),
    };
    let rule: InductiveRule = serde_json::from_value(json!({
        "assert!": {
            "with": { "seen": { "the": format!("log/seen-{at}"), "as": "text:" } }
        },
        "when": [
            {
                "assert": { "with": { "on": on } },
                "where": { "this": { "?": { "name": "this" } }, "on": { "?": { "name": "on" } } }
            },
            {
                "assert": { "with": { "kind": { "the": "doc/kind", "as": "text:" } } },
                "where": { "this": { "?": { "name": "this" } }, "kind": { "?": { "name": "seen" } } }
            }
        ],
        "unless": [{
            "assert": { "with": { "seen": { "the": format!("log/seen-{at}"), "as": "text:" } } },
            "where": { "this": { "?": { "name": "this" } }, "seen": { "?": { "name": "seen" } } }
        }]
    }))?;
    let fires = [Some(trigger), each.then_some("doc/kind")];
    Ok(rule.labeled(Label {
        trigger: Trigger::new(fires.into_iter().flatten().map(String::from)),
    })?)
}

/// What upstream holds beside its documents.
#[derive(Clone, Copy)]
struct Stored {
    /// How many effects, all on `trigger`.
    effects: usize,
    trigger: &'static str,
    /// Whether they fire on the kind too, all they read.
    each: bool,
    /// The layer they read it in; `None` is any.
    head: Option<&'static str>,
    /// How many durable layers it declares.
    layers: usize,
    /// How many documents have a title and a kind.
    titled: usize,
    /// How many rules derive `doc/label`, each from a relation of its own
    /// that every titled document has.
    rules: usize,
    /// How many concepts it marks transient, none of them a head here.
    marked: usize,
}

/// What the replica commits.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Commit {
    /// One title: what triggers, itself or through the label.
    Title,
    /// One kind: what an effect reads beside its trigger.
    Kind,
    /// One effect more.
    Effect,
    /// One kind, once the replica has committed and then pulled a title
    /// of upstream's, which this commit is the first to react to.
    KindAfterPull,
    /// The same, where what it pulled is one fact of upstream's in every
    /// durable layer, each of which holds a body of every document: a
    /// title, or a body, which nothing reads. Then a second kind. The
    /// kinds are of the two documents named.
    KindsAfterLayerPull(&'static str, [usize; 2]),
    /// The same, the first of the two kinds on the branch alone, which
    /// reads no layer.
    AloneAfterLayerPull(&'static str, [usize; 2]),
    /// A title of a document apart from those pulled, after a pull as in
    /// [`KindsAfterLayerPull`](Self::KindsAfterLayerPull): what triggers
    /// writes a cell each layer is asked about.
    TitleAfterLayerPull,
    /// Nothing: the replica opens its stack, over the same layers.
    Open,
}

struct Site {
    address: SiteAddress,
    vault: Did,
    repository: Repository<dialog_credentials::SignerCredential>,
    operator: Operator,
    upstream: Branch,
}

/// A served repository holding the documents and what `stored` says.
async fn site(seed: &Seed, stored: Stored, commit: Commit) -> Result<Site> {
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("effect-commit"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("effect-commit"));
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
    let upstream = repository.branch("main").open().perform(&operator).await?;
    let served = remote.branch("main").open().perform(&operator).await?;
    upstream.set_upstream(served).perform(&operator).await?;

    let mut facts = Vec::new();
    for at in 0..DOCUMENTS {
        let of = format!("doc:{at}");
        if at < stored.titled {
            for rule in 0..stored.rules {
                facts.push(fact(&source(rule), &of, &format!("title {at}"))?);
            }
            facts.push(fact("doc/kind", &of, &format!("kind {at}"))?);
        }
        facts.push(fact("doc/body", &of, &format!("{at:0>200}"))?);
    }
    let mut transaction = upstream
        .transaction()
        .integrate(facts.into_iter().collect::<Changes>());
    for at in 0..stored.rules {
        transaction = transaction.assert(label_rule(at)?);
    }
    for at in 0..stored.layers {
        let layer: Entity = format!("memory:layer-{at}").parse()?;
        transaction = transaction.assert(LayerDeclaration::new(layer, LayerType::Branch));
    }
    transaction.commit().publish().perform(&operator).await?;
    let mut transaction = upstream.transaction();
    for at in 0..stored.marked {
        let command = effect(10_000 + at, stored.trigger, false, None)?;
        transaction = transaction.assert(Transient(command.conclusion().this()));
    }
    for at in 0..stored.effects {
        transaction = transaction.assert(effect(at, stored.trigger, stored.each, stored.head)?);
    }
    transaction
        .integrate([fact("doc/body", "doc:0", "rules")?].into_iter().collect())
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    if matches!(
        commit,
        Commit::KindsAfterLayerPull(..)
            | Commit::AloneAfterLayerPull(..)
            | Commit::TitleAfterLayerPull
            | Commit::Open
    ) {
        upstream.refresh(&operator).await?;
        let stack = upstream.stack().perform(&operator).await?;
        let bodies = layered(stored.layers, "doc/body", 0..DOCUMENTS, "body")?;
        stack.assert(bodies).perform(&operator).await?;
        stack
            .sync(Download::MinimalRanges)
            .perform(&operator)
            .await?;
    } else {
        upstream.push().perform(&operator).await?.context("push")?;
    }
    Ok(Site {
        address,
        vault,
        repository,
        operator,
        upstream,
    })
}

/// The round trips and the blocks each commit of `commit` costs a replica
/// that adopted the head and read nothing, reading ahead or not.
async fn cost(at: usize, stored: Stored, commit: Commit, ahead: bool) -> Result<Vec<(u64, u64)>> {
    let seed = Seed::new(1339 + at as u64);
    let _entropy: entropy::Seeded = seed.entropy();
    let site = site(&seed, stored, commit).await?;
    let joiner = Seed::new(9_000 + at as u64);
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
    let pull = || branch.pull(Download::MinimalRanges).perform(&session);
    pull().await?.context("the replica adopts the head")?;
    if commit == Commit::KindAfterPull {
        branch
            .transaction()
            .integrate([fact("doc/body", "doc:9", "own")?].into_iter().collect())
            .commit()
            .publish()
            .perform(&session)
            .await?;
        site.upstream
            .transaction()
            .integrate(
                [fact("doc/title", "doc:8", "pulled")?]
                    .into_iter()
                    .collect(),
            )
            .commit()
            .publish()
            .perform(&site.operator)
            .await?;
        site.upstream
            .push()
            .perform(&site.operator)
            .await?
            .context("push")?;
        pull().await?.context("the replica follows")?;
    }
    let pulled = match commit {
        Commit::KindsAfterLayerPull(the, _) | Commit::AloneAfterLayerPull(the, _) => Some(the),
        Commit::TitleAfterLayerPull => Some("doc/title"),
        _ => None,
    };
    if let Some(the) = pulled {
        let own = [fact("doc/body", "doc:9", "own")?]
            .into_iter()
            .collect::<Changes>();
        let stack = branch.stack().perform(&session).await?;
        // In lockstep as well: what it reads ahead and gives up as it lands is
        // held by the commit counted, or not, by thread timing otherwise.
        simulation::lockstep(true);
        stack.assert(own).perform(&session).await?;
        simulation::lockstep(false);
        site.upstream.refresh(&site.operator).await?;
        let stack = site.upstream.stack().perform(&site.operator).await?;
        let write = layered(stored.layers, the, PULLED..PULLED + 1, "pulled")?;
        stack.assert(write).perform(&site.operator).await?;
        stack
            .sync(Download::MinimalRanges)
            .perform(&site.operator)
            .await?;
        pull().await?.context("the replica follows")?;
    }

    let writes = match commit {
        Commit::Title => vec![fact("doc/title", "doc:7", "new")?],
        Commit::Kind | Commit::KindAfterPull => vec![fact("doc/kind", "doc:7", "new")?],
        Commit::KindsAfterLayerPull(_, documents) | Commit::AloneAfterLayerPull(_, documents) => {
            documents
                .into_iter()
                .map(|at| fact("doc/kind", &format!("doc:{at}"), "new"))
                .collect::<Result<_>>()?
        }
        Commit::TitleAfterLayerPull => vec![fact("doc/title", "doc:300", "new")?],
        Commit::Effect => vec![fact("doc/body", "doc:7", "new")?],
        Commit::Open => {
            simulation::lockstep(true);
            let trips = simulation::longest_chain();
            let gets = simulation::get_ledger();
            let stack = branch.stack().perform(&session).await?;
            let trips = simulation::longest_chain() - trips;
            let blocks = simulation::get_ledger().since(&gets).unique_blocks();
            simulation::lockstep(false);
            anyhow::ensure!(stack.set_aside().is_empty(), "every layer is read");
            return Ok(vec![(trips, blocks)]);
        }
    };
    let mut costs = Vec::new();
    for (at, write) in writes.into_iter().enumerate() {
        let alone = at == 0 && matches!(commit, Commit::AloneAfterLayerPull(..));
        simulation::lockstep(true);
        let trips = simulation::longest_chain();
        let gets = simulation::get_ledger();
        let write: Changes = [write].into_iter().collect();
        if stored.layers == 0 || alone {
            let mut transaction = branch.transaction().integrate(write);
            if commit == Commit::Effect {
                transaction =
                    transaction.assert(effect(99, stored.trigger, stored.each, stored.head)?);
            }
            transaction.commit().publish().perform(&session).await?;
        } else {
            let stack = branch.stack().perform(&session).await?;
            stack
                .transaction()
                .assert(write)
                .commit()
                .publish()
                .perform(&session)
                .await?;
        }
        let trips = simulation::longest_chain() - trips;
        let blocks = simulation::get_ledger().since(&gets).unique_blocks();
        simulation::lockstep(false);
        costs.push((trips, blocks));
        branch.refresh(&session).await?;
    }
    Ok(costs)
}

/// Each commit takes at most the round trips beside it, reading ahead and
/// not. None is more than it took when an effect fired on every premise
/// (`d2ef55b`): a commit touching a derived trigger took 29 of them over
/// every document and 14 over twenty, 61 with eight effects, and 88 with
/// ten rules behind the trigger.
#[tokio::test(start_paused = true)]
async fn it_takes_no_round_trip_more_where_effects_are_stored() -> Result<()> {
    let _alone = crate::ALONE.lock().await;
    let on = |effects, trigger, layers, titled| Stored {
        effects,
        trigger,
        each: false,
        head: None,
        layers,
        titled,
        rules: 1,
        marked: 0,
    };
    let behind = |rules, titled| Stored {
        rules,
        ..on(1, "doc/label", 0, titled)
    };
    let each = |effects, trigger, layers, titled| Stored {
        each: true,
        ..on(effects, trigger, layers, titled)
    };
    let (stored, derived) = ("doc/title", "doc/label");
    let all = DOCUMENTS;
    let cases = [
        (
            "a fact, no effect",
            on(0, stored, 0, all),
            Commit::Title,
            [5, 5],
        ),
        ("a trigger", on(1, stored, 0, all), Commit::Title, [6, 6]),
        (
            "another premise",
            on(1, stored, 0, all),
            Commit::Kind,
            [6, 6],
        ),
        (
            "a derived trigger",
            on(1, derived, 0, all),
            Commit::Title,
            [6, 6],
        ),
        (
            "a derived trigger, few titled",
            on(1, derived, 0, 20),
            Commit::Title,
            [5, 5],
        ),
        (
            "a derived trigger, the first titled",
            on(1, derived, 0, 0),
            Commit::Title,
            [5, 5],
        ),
        (
            "three rules behind the trigger",
            behind(3, all),
            Commit::Title,
            [5, 5],
        ),
        (
            "three rules behind the trigger, few titled",
            behind(3, 20),
            Commit::Title,
            [5, 5],
        ),
        (
            "ten rules behind the trigger",
            behind(10, all),
            Commit::Title,
            [7, 7],
        ),
        (
            "ten rules behind the trigger, few titled",
            behind(10, 20),
            Commit::Title,
            [5, 5],
        ),
        (
            "ten rules behind the trigger pulled, few titled",
            behind(10, 20),
            Commit::KindAfterPull,
            [2, 2],
        ),
        (
            "another premise, derived trigger",
            on(1, derived, 0, all),
            Commit::Kind,
            [6, 6],
        ),
        (
            "a trigger of eight",
            on(8, stored, 0, all),
            Commit::Title,
            [8, 8],
        ),
        (
            "a derived trigger of eight",
            on(8, derived, 0, all),
            Commit::Title,
            [5, 5],
        ),
        (
            "a derived trigger of eight, few titled",
            on(8, derived, 0, 20),
            Commit::Title,
            [5, 5],
        ),
        (
            "the first of two triggers",
            each(1, stored, 0, all),
            Commit::Title,
            [6, 6],
        ),
        (
            "the second of two triggers",
            each(1, stored, 0, all),
            Commit::Kind,
            [6, 6],
        ),
        (
            "the derived one of two triggers",
            each(1, derived, 0, all),
            Commit::Title,
            [6, 6],
        ),
        (
            "the stored one of two triggers",
            each(1, derived, 0, all),
            Commit::Kind,
            [7, 7],
        ),
        (
            "two triggers of eight",
            each(8, stored, 0, all),
            Commit::Title,
            [5, 5],
        ),
        (
            "two triggers of eight, the second",
            each(8, stored, 0, all),
            Commit::Kind,
            [5, 5],
        ),
        (
            "two triggers, three layers",
            each(1, stored, 3, all),
            Commit::Title,
            [6, 6],
        ),
        (
            "one of two triggers pulled",
            each(1, stored, 0, all),
            Commit::KindAfterPull,
            [2, 2],
        ),
        (
            "the derived one of two triggers pulled",
            each(1, derived, 0, all),
            Commit::KindAfterPull,
            [2, 2],
        ),
        (
            "an effect on two triggers",
            each(0, stored, 0, all),
            Commit::Effect,
            [37, 37],
        ),
        ("an effect", on(0, stored, 0, all), Commit::Effect, [37, 37]),
        (
            "an effect on a derived trigger",
            on(0, derived, 0, all),
            Commit::Effect,
            [37, 37],
        ),
        (
            "a trigger, one layer",
            on(1, stored, 1, all),
            Commit::Title,
            [6, 6],
        ),
        (
            "a derived trigger, one layer",
            on(1, derived, 1, all),
            Commit::Title,
            [6, 6],
        ),
        (
            "a trigger, three layers",
            on(1, stored, 3, all),
            Commit::Title,
            [6, 6],
        ),
        (
            "a derived trigger, three layers",
            on(1, derived, 3, all),
            Commit::Title,
            [6, 6],
        ),
        (
            "a derived trigger, three layers, few titled",
            on(1, derived, 3, 20),
            Commit::Title,
            [5, 5],
        ),
        (
            "a trigger pulled",
            on(1, stored, 0, all),
            Commit::KindAfterPull,
            [2, 2],
        ),
        (
            "a derived trigger pulled",
            on(1, derived, 0, all),
            Commit::KindAfterPull,
            [2, 2],
        ),
        (
            "a derived trigger pulled, few titled",
            on(1, derived, 0, 20),
            Commit::KindAfterPull,
            [2, 2],
        ),
    ];
    let mut over = Vec::new();
    for (at, (name, stored, commit, most)) in cases.into_iter().enumerate() {
        for (ahead, most) in [true, false].into_iter().zip(most) {
            let (trips, blocks) = cost(at, stored, commit, ahead).await.context(name)?[0];
            let case = format!("{name}, read-ahead {}", if ahead { "on" } else { "off" });
            println!("{case}: {trips} round trips (at most {most}), {blocks} blocks");
            if trips > most {
                over.push(format!("{case}: {trips} round trips, at most {most}"));
            }
        }
    }

    // Whether a head is transient is one key, asked of every effect at
    // once: what it costs does not follow how many concepts are marked.
    for (at, (effects, most)) in [(1, [8, 8]), (8, [8, 11])].into_iter().enumerate() {
        let stored = Stored {
            marked: 2_000,
            ..on(effects, stored, 0, all)
        };
        for ahead in [true, false] {
            let (trips, blocks) = cost(50 + at, stored, Commit::Title, ahead).await?[0];
            let case = format!("{effects} effects, 2000 concepts marked, read-ahead {ahead}");
            println!("{case}: {trips} round trips, {blocks} blocks, at most {most:?}");
            if trips > most[0] || blocks > most[1] {
                over.push(format!("{case}: {trips}, {blocks}, at most {most:?}"));
            }
        }
    }

    // A fact a pull brings in durable layers: the first commit after it,
    // and the first two. On `d2ef55b` an effect reacted to it at the
    // second at the earliest. None is more than it took there, the first
    // alone or the two together: 5, 11 and 32 round trips for the first
    // with a head of any layer, by one, three and ten layers, and 6, 12 and
    // 33 with a derived one. A derived one read whole took 5 (#1398). The layers are read together (#1349), so the
    // bounds do not follow how many there are. Where a commit on the branch
    // alone comes first, it takes one, and the next takes what the first
    // would have.
    //
    // What the layers received is read beside where the commit's own facts
    // land. So a pull whose facts fire nothing costs no trip over one with
    // no effect stored. Neither does one whose facts fire an effect on a
    // stored relation: the rows a small pull brought wait in the root of
    // the layer, so what the firing reads is read beside the difference.
    //
    // A derived head reads what the rule behind it reads, and then the cell
    // it writes, in the layers together, so its count follows neither which
    // commit comes first nor how many layers there are.
    let pulled = |the| Commit::KindsAfterLayerPull(the, BESIDE);
    let alone = |the| Commit::AloneAfterLayerPull(the, BESIDE);
    let mut moved = Vec::new();
    for layers in [1, 3, 10] {
        let any = |trigger| on(1, trigger, layers, all);
        let within = |head| Stored {
            head: Some(head),
            ..on(1, stored, layers, all)
        };
        moved.extend([
            (
                "no effect",
                on(0, stored, layers, all),
                pulled("doc/title"),
                [2, 3],
            ),
            ("nothing reads it", any(stored), pulled("doc/body"), [2, 3]),
            (
                "a head of the primary",
                within("memory:"),
                pulled("doc/title"),
                [2, 3],
            ),
            (
                "a head of the layer",
                within("memory:layer-0"),
                pulled("doc/title"),
                [2, 3],
            ),
            (
                "a head of any layer",
                any(stored),
                pulled("doc/title"),
                [2, 3],
            ),
            (
                "a derived head",
                any(derived),
                pulled("doc/title"),
                [FORESEEN, FORESEEN + 1],
            ),
            (
                "a derived head, a document apart",
                any(derived),
                Commit::KindsAfterLayerPull("doc/title", APART),
                [FORESEEN, FORESEEN + 1],
            ),
            (
                "a derived head, the branch alone first",
                any(derived),
                Commit::AloneAfterLayerPull("doc/title", APART),
                [1, FORESEEN + 1],
            ),
            (
                "a head of any layer, the branch alone first",
                any(stored),
                alone("doc/title"),
                [1, 3],
            ),
            (
                "nothing reads it, the branch alone first",
                any(stored),
                alone("doc/body"),
                [1, 3],
            ),
        ]);
    }
    // After the others, as a case's place among them says which keys its
    // site draws, and so where its trees split.
    for layers in [1, 3, 10] {
        moved.extend([
            (
                "two heads",
                each(1, stored, layers, all),
                pulled("doc/title"),
                [2, 3],
            ),
            (
                "two heads, one derived",
                each(1, derived, layers, all),
                pulled("doc/title"),
                // One more than two rules of one head: the definition reads
                // both fields as one concept, the derived one second (#2741).
                [FORESEEN + 1, FORESEEN + 2],
            ),
        ]);
    }
    for (at, (name, stored, commit, most)) in moved.into_iter().enumerate() {
        for ahead in [true, false] {
            let costs = cost(100 + at, stored, commit, ahead).await.context(name)?;
            let [once, both] = most;
            let [(first, one), (second, two)] = costs[..] else {
                anyhow::bail!("two commits are counted: {costs:?}");
            };
            let case = format!(
                "{} layers, {name}, read-ahead {}",
                stored.layers,
                if ahead { "on" } else { "off" }
            );
            println!("{case}: {first} then {second} round trips, {one} then {two} blocks");
            if first > once || first + second > both {
                over.push(format!(
                    "{case}: {first} then {second}, at most {once} and {both}"
                ));
            }
        }
    }

    // Opening the stack reads every layer's pointer and declarations: each
    // of them at once, so its round trips do not follow how many there are.
    for (at, layers) in [1, 3, 10].into_iter().enumerate() {
        for ahead in [true, false] {
            let stored = on(0, stored, layers, all);
            let (trips, blocks) = cost(200 + at, stored, Commit::Open, ahead).await?[0];
            let case = format!("{layers} layers opened, read-ahead {ahead}");
            println!("{case}: {trips} round trips, {blocks} blocks");
            if trips > OPENED {
                over.push(format!("{case}: {trips}, at most {OPENED}"));
            }
        }
    }

    // A write of what triggers, apart from what was pulled: the cell it
    // writes is read in every layer to settle it, and the layers are asked
    // for it together. Asked in turn it took 7, 9 and 16 round trips.
    for (at, layers) in [1, 3, 10].into_iter().enumerate() {
        for ahead in [true, false] {
            let stored = on(1, derived, layers, all);
            let (trips, blocks) =
                cost(300 + at, stored, Commit::TitleAfterLayerPull, ahead).await?[0];
            let case = format!("{layers} layers, a title after a pull, read-ahead {ahead}");
            println!("{case}: {trips} round trips, {blocks} blocks");
            if trips > SETTLED {
                over.push(format!("{case}: {trips}, at most {SETTLED}"));
            }
        }
    }
    assert!(over.is_empty(), "{over:#?}");
    Ok(())
}
