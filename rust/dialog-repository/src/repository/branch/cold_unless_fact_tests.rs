//! What a negated fact costs a replica that holds none of the tree. A fact
//! of several relations under `unless` leaves out what holds every one of
//! them, and none waits for another: it takes no more round trips than a
//! negation of each relation does.

use std::collections::BTreeSet;

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, Entity, Fact, Instruction, Statement as _, Value};
use dialog_credentials::{Credential, SignerCredential};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
use dialog_peer::{Peer, Session};
use dialog_query::query::{Output as _, PremiseQuery};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{Negation, Premise, Proposition};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use serde_json::{Map, Value as Json, json};

use super::cold_lookup_tests::Env;
use crate::helpers::{Counting, Order, connect};
use crate::{
    Branch, Download, LayerDeclaration, LayerType, Repository, RepositoryExt as _, SiteAddress,
};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The entities upstream holds: more than twice what a read of one relation
/// may take beside the look-ups of the fewest asked, so that both ways of
/// asking end first in some of the cases.
const CARDS: usize = 5_000;

/// How many entities are asked for: below 16 a negation looks each up, from
/// there on it reads the relation at once where that is not much larger.
const ASKED: [usize; 4] = [10, 16, 40, 100];

/// What a replica is served by: a repository's `main` on a remote, a
/// directory, each replica of it a new one that holds none of the tree.
struct Upstream {
    repository: Repository<SignerCredential>,
    operator: Peer<VolatileSpace, Session>,
    address: SiteAddress,
}

impl Upstream {
    /// An upstream of `held`, a commit each. The commits after the first are
    /// of `layers`, one each, where it names any.
    async fn new(held: Vec<Changes>, layers: &[Entity]) -> Result<Self> {
        // One seed for every upstream, so that each is a tree of one shape.
        let seed = Seed::new(1516);
        let _entropy: entropy::Seeded = seed.entropy();
        let (operator, profile) = seed.session_with_peer().await;
        let repository = profile
            .space(seed.name("cold-unless"))
            .create()
            .with_credential(seed.signer("space").await?)
            .perform(&operator)
            .await?;
        let location = Location::new(Directory::Temp, unique_name("cold-unless"));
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
        let upstream = repository.branch("main").open().perform(&operator).await?;
        let served = remote.branch("main").open().perform(&operator).await?;
        upstream.set_upstream(served).perform(&operator).await?;
        let mut held = held.into_iter();
        if !layers.is_empty() {
            let mut declared = upstream.transaction();
            for layer in layers {
                declared = declared.assert(LayerDeclaration::new(layer.clone(), LayerType::Branch));
            }
            declared.commit().publish().perform(&operator).await?;
            let stack = upstream.stack().perform(&operator).await?;
            let mut written = stack.assert(held.next().context("a commit of the primary")?);
            for (layer, held) in layers.iter().zip(&mut held) {
                written = written.assert(held.at(layer.clone()));
            }
            written.perform(&operator).await?;
        }
        for held in held {
            upstream
                .transaction()
                .integrate(held)
                .commit()
                .publish()
                .perform(&operator)
                .await?;
        }
        upstream.push().perform(&operator).await?.context("push")?;
        Ok(Self {
            repository,
            operator,
            address,
        })
    }

    /// A replica that adopted the head and holds none of its tree, with the
    /// environment that counts what a read of it fetches, `ahead` or not.
    async fn replica(&self, ahead: bool) -> Result<(Branch, Env)> {
        let (session, peer) = test_session_with_peer().await;
        let access = self.repository.access();
        peer.access()
            .save(
                access
                    .claim(&self.repository)
                    .delegate(peer.did())
                    .perform(&self.operator)
                    .await?,
            )
            .perform(&session)
            .await?;
        let replica = peer
            .space(unique_name("replica"))
            .open()
            .perform(&session)
            .await?;
        let served = self.repository.did();
        let origin = connect("origin", self.address.clone(), served, &session).await?;
        let branch = replica.branch("main").open().perform(&session).await?;
        let tracked = origin.branch("main").open().perform(&session).await?;
        branch.set_upstream(tracked).perform(&session).await?;
        let env = match ahead {
            true => Counting::new(session),
            false => Counting::new(session).on_demand().await,
        };
        branch
            .pull(Download::MinimalRanges)
            .perform(&env)
            .await?
            .context("the replica adopts the head")?;
        Ok((branch, env))
    }
}

/// What `card/a` and `card/c` hold of the entity `at`.
fn held(at: usize) -> (u8, u8) {
    let c = match at {
        at if at.is_multiple_of(500) => 9,
        at if at.is_multiple_of(3) => 3,
        _ => 4,
    };
    (5 + (at % 2) as u8, c)
}

/// Whether `at` is one of the handful that `aside/few` holds of, the first
/// of the entities asked among them.
fn is_few(at: usize) -> bool {
    at.is_multiple_of(CARDS / 4)
}

/// Whether `at` is one of `asked` entities, which lie apart and are of both
/// values of `card/a`.
fn is_asked(at: usize, asked: usize) -> bool {
    let step = CARDS / asked - 1;
    at.is_multiple_of(step) && at / step < asked
}

/// The premise reading `fields` of one entity: the attribute premise of one
/// relation, a concept of several.
fn read(fields: &[(&str, Json)]) -> Result<Proposition> {
    let this = json!({ "?": { "name": "this" } });
    let read = match fields {
        [(the, is)] => json!({
            "assert": { "the": { "symbol:": the }, "cardinality": "many" },
            "where": { "of": this, "is": is }
        }),
        _ => {
            let mut with = Map::new();
            let mut terms = Map::from_iter([("this".to_string(), this)]);
            for (the, is) in fields {
                with.insert(
                    the.to_string(),
                    json!({ "the": the, "cardinality": "many" }),
                );
                terms.insert(the.to_string(), is.clone());
            }
            json!({ "assert": { "with": with }, "where": terms })
        }
    };
    Ok(serde_json::from_value(read)?)
}

/// An upstream of the cards: one commit, or a commit of the primary and one
/// of each of two durable layers.
async fn upstream(layers: &[Entity]) -> Result<Upstream> {
    let mut written: Vec<Vec<Instruction>> = vec![Vec::new(); layers.len() + 1];
    for at in 0..CARDS {
        let (a, c) = held(at);
        let mut facts = vec![("card/a".to_string(), a), ("card/c".to_string(), c)];
        if is_few(at) {
            facts.push(("aside/few".to_string(), 1));
        }
        for asked in ASKED {
            if is_asked(at, asked) {
                facts.push((format!("card/go{asked}"), 1));
            }
        }
        let commit = at % written.len();
        for (the, is) in facts {
            written[commit].push(Instruction::Assert(
                Fact {
                    the: the.parse()?,
                    of: format!("id:{at}").parse()?,
                    is: Value::UnsignedInt(is.into()),
                },
                Cardinality::Many,
            ));
        }
    }
    Upstream::new(
        written.into_iter().map(Changes::from_iter).collect(),
        layers,
    )
    .await
}

/// How many of `asked` entities pass `unless`, and the round trips that
/// takes a new replica of `upstream`, fetching `ahead` or not.
async fn cold(
    upstream: &Upstream,
    layered: bool,
    asked: usize,
    ahead: bool,
    unless: &[Proposition],
) -> Result<(usize, u64)> {
    let (branch, env) = upstream.replica(ahead).await?;
    let go = format!("card/go{asked}");
    let mut premises = vec![Premise::Assert(read(&[(&go, json!(1))])?)];
    premises.extend(unless.iter().cloned().map(Negation).map(Premise::Unless));
    let query = PremiseQuery::new(premises, ["this"])?;
    let (rows, rounds) = if layered {
        let stack = branch.stack().perform(&env).await?;
        let session = stack.query();
        let rows = session.select(query).perform(&env).try_vec();
        env.rounds(Order::Together, rows).await
    } else {
        let session = branch.query();
        let rows = session.select(query).perform(&env).try_vec();
        env.rounds(Order::Together, rows).await
    };
    Ok((rows?.len(), rounds.len() as u64))
}

/// What the two relations of the fact are asked for.
#[derive(Clone, Copy, Debug)]
enum Asked {
    /// A value many entities hold, of each.
    Given,
    /// Any value of the second.
    Any,
    /// A value of the second few entities hold.
    Rare,
    /// A relation that holds of a handful, before one that holds of all.
    Few,
}

/// One negated fact takes no more round trips than a negation of each of its
/// relations, nor than the read of a concept of both took before (`concept`,
/// for each of [`ASKED`], on demand and ahead, as [`Asked`] lists them), and
/// leaves out exactly what holds both.
async fn no_dearer(layers: &[&str], concept: [[[u64; 4]; 2]; 4]) -> Result<()> {
    let layers: Vec<Entity> = layers
        .iter()
        .map(|layer| layer.parse())
        .collect::<Result<_, _>>()?;
    let upstream = upstream(&layers).await?;
    let layered = !layers.is_empty();
    let mut dearer = Vec::new();
    for (asked, concept) in ASKED.into_iter().zip(concept) {
        for (ahead, concept) in [false, true].into_iter().zip(concept) {
            let kinds = [Asked::Given, Asked::Any, Asked::Rare, Asked::Few];
            for (kind, before) in kinds.into_iter().zip(concept) {
                let any = || json!({ "?": {} });
                let (a, c) = match kind {
                    Asked::Given => (("card/a", json!(5)), ("card/c", json!(3))),
                    Asked::Any => (("card/a", json!(5)), ("card/c", any())),
                    Asked::Rare => (("card/a", json!(5)), ("card/c", json!(9))),
                    Asked::Few => (("aside/few", json!(1)), ("card/c", any())),
                };
                let matches = |at: usize| match (held(at), kind) {
                    ((a, c), Asked::Given) => (a == 5, c == 3),
                    ((a, _), Asked::Any) => (a == 5, true),
                    ((a, c), Asked::Rare) => (a == 5, c == 9),
                    (_, Asked::Few) => (is_few(at), true),
                };
                let candidates = || (0..CARDS).filter(|at| is_asked(*at, asked));
                let both = candidates().filter(|at| matches(*at) != (true, true));
                let either = candidates().filter(|at| matches(*at) == (false, false));

                let together = [read(&[a.clone(), c.clone()])?];
                let apart = [read(&[a])?, read(&[c])?];
                let (one, trips) = cold(&upstream, layered, asked, ahead, &together).await?;
                let (two, most) = cold(&upstream, layered, asked, ahead, &apart).await?;
                let case = format!("{asked} asked, ahead: {ahead}, {kind:?}");
                assert_eq!((one, two), (both.count(), either.count()), "{case}");
                assert!(most > 0, "{case}: the read is cold");
                if trips > most || trips > before {
                    dearer.push(format!("{case}: {trips} against {most} and {before}"));
                }
            }
        }
    }
    assert!(dearer.is_empty(), "{dearer:#?}");
    Ok(())
}

#[dialog_common::test]
async fn it_reads_one_negated_fact_in_no_more_trips_than_its_relations() -> Result<()> {
    let before = [
        [[12, 12, 12, 12], [3, 3, 3, 3]],
        [[18, 18, 30, 7], [5, 5, 11, 4]],
        [[27, 28, 31, 8], [6, 6, 12, 5]],
        [[4, 31, 30, 7], [4, 5, 11, 4]],
    ];
    no_dearer(&[], before).await
}

/// The same over three layers, the primary and two durable ones.
#[dialog_common::test]
async fn it_reads_one_negated_fact_of_a_stack_in_no_more_trips_than_its_relations() -> Result<()> {
    let before = [
        [[11, 11, 11, 11], [4, 4, 4, 4]],
        [[19, 18, 34, 6], [6, 6, 15, 5]],
        [[28, 29, 35, 7], [7, 8, 16, 6]],
        [[4, 32, 34, 6], [3, 7, 15, 5]],
    ];
    no_dearer(&["memory:one", "memory:two"], before).await
}

/// A relation whose rule leaves out by one fact of two relations, joined with
/// itself, takes no more round trips than such a rule took when the fact was
/// read as any concept, whether it is asked for as a concept or as a fact.
/// With the relations of the fact each asked by itself in a rule too, the
/// join took 17 and 18.
///
/// How many it takes goes by which block holds the rules, and so by the names
/// of the relations. Over 24 sets of them it is 5 to 14, and 933 in all for the
/// four reads; before a stored rule was its definition, 7 to 25 and 1,186.
#[dialog_common::test]
async fn it_joins_a_rule_with_a_negated_fact_in_no_more_trips_than_before() -> Result<()> {
    /// How often the pattern of [`PATTERN`] things is repeated.
    const TIMES: u64 = 20;
    /// Things after which what they hold repeats.
    const PATTERN: u64 = 60;
    let var = |name: &str| json!({ "?": { "name": name } });
    let reading = |the: &str, is: &str| {
        json!({
            "assert": { "the": { "symbol:": the }, "cardinality": "many" },
            "where": { "of": var("x"), "is": var(is) }
        })
    };
    let head = |the: &str| {
        json!([{
            "attribute": { "the": the, "cardinality": "many" },
            "of": var("x"),
            "is": var("a")
        }])
    };

    // What the things hold, from a generator of its own, so that it is the
    // same wherever this runs.
    let mut state: u64 = 617_695;
    let mut below = |limit: u64| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (state >> 33) % limit
    };
    below(6);
    let mut facts: BTreeSet<(&str, u64, u64)> = BTreeSet::new();
    for the in ["p/some", "p/first", "p/most"] {
        let (often, each) = (1 + below(8), 1 + below(3));
        for at in 0..PATTERN {
            if below(8) < often {
                facts.extend((0..each).map(|_| (the, at, below(4))));
            }
        }
    }
    let kept = facts.iter().filter(|(the, at, value)| {
        let some = facts.contains(&("p/some", *at, *value));
        let most = (0..4).any(|value| facts.contains(&("p/most", *at, value)));
        *the == "p/first" && !(some && most)
    });
    let kept = kept.count() * TIMES as usize;
    let mut written = Vec::new();
    for (the, at, value) in facts {
        for time in 0..TIMES {
            let fact = Fact {
                the: the.parse()?,
                of: format!("id:{:05}", at + time * PATTERN).parse()?,
                is: Value::UnsignedInt(value.into()),
            };
            written.push(Instruction::Assert(fact, Cardinality::Many));
        }
    }

    let mut held = Changes::from_iter(written);
    for rule in [
        json!({
            "deduce": head("kept/one"),
            "when": [reading("p/first", "a")],
            "unless": [{
                "assert": { "with": {
                    "any": { "the": "p/most", "cardinality": "many" },
                    "same": { "the": "p/some", "cardinality": "many" }
                } },
                "where": { "this": var("x"), "any": { "?": {} }, "same": var("a") }
            }]
        }),
        json!({
            "deduce": head("kept/twice"),
            "when": [reading("kept/one", "a"), reading("kept/one", "b")]
        }),
    ] {
        serde_json::from_value::<DeduceDescriptor>(rule)?
            .compile()?
            .assert(&mut held);
    }
    let upstream = Upstream::new(vec![held], &[]).await?;
    let concept = json!({
        "assert": { "with": { "a": { "the": "kept/twice", "cardinality": "many" } } },
        "where": { "this": var("x"), "a": var("a") }
    });
    for (ahead, asked, before) in [
        (false, &concept, 13),
        (true, &concept, 12),
        (false, &reading("kept/twice", "a"), 13),
        (true, &reading("kept/twice", "a"), 13),
    ] {
        let (branch, env) = upstream.replica(ahead).await?;
        let premise = Premise::Assert(serde_json::from_value(asked.clone())?);
        let session = branch.query();
        let query = PremiseQuery::new(vec![premise], ["x", "a"])?;
        let rows = session.select(query).perform(&env).try_vec();
        let (rows, rounds) = env.rounds(Order::Together, rows).await;
        assert_eq!(rows?.len(), kept, "ahead: {ahead}, {asked}");
        let trips = rounds.len();
        assert!(
            trips <= before,
            "ahead: {ahead}: {trips} for {before}, {asked}"
        );
    }
    Ok(())
}
