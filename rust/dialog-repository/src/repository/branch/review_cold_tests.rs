//! Review. What a negated fact costs a replica that holds none of the tree. A fact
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
        (false, &reading("kept/twice", "a"), 12),
        (true, &reading("kept/twice", "a"), 12),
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

mod review {
    use super::*;
    use std::collections::BTreeMap;

    struct Rng(u64);
    impl Rng {
        fn below(&mut self, n: u64) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (self.0 >> 33) % n
        }
        fn one<T: Clone>(&mut self, of: &[T]) -> T {
            of[self.below(of.len() as u64) as usize].clone()
        }
        fn chance(&mut self, of: u64) -> bool {
            self.below(of) == 0
        }
    }

    fn canon(value: &Value) -> String {
        match value {
            Value::UnsignedInt(n) => format!("n{}", *n as f64),
            Value::SignedInt(n) => format!("n{}", *n as f64),
            Value::Float(n) => format!("n{}", n),
            Value::String(s) => format!("t{s}"),
            Value::Entity(e) => format!("e{e}"),
            other => format!("?{other:?}"),
        }
    }

    #[derive(Clone, Debug)]
    enum Term {
        Var(&'static str),
        Const(Json, String),
        Any,
    }
    impl Term {
        fn json(&self) -> Json {
            match self {
                Term::Var(n) => json!({"?": {"name": n}}),
                Term::Const(j, _) => j.clone(),
                Term::Any => json!({"?": {}}),
            }
        }
    }
    type Field = (String, Term);
    #[derive(Clone, Debug)]
    struct Body {
        when: Vec<(String, &'static str, Term)>,
        unless: Vec<(&'static str, Vec<Field>)>,
    }
    type Row = BTreeMap<&'static str, String>;
    type Held = BTreeMap<String, BTreeMap<String, BTreeSet<String>>>;

    fn cardinality(the: &str) -> &'static str {
        if the == "p/o0" { "one" } else { "many" }
    }
    fn fact_json(the: &str, of: &str, is: &Term) -> Json {
        json!({ "assert": { "the": { "symbol:": the }, "cardinality": cardinality(the) },
                "where": { "of": Term::Var(if of == "x" {"x"} else if of == "y" {"y"} else {"z"}).json(), "is": is.json() } })
    }
    fn unless_json(of: &str, fields: &[Field]) -> Json {
        let mut with = Map::new();
        let mut terms = Map::from_iter([("this".to_string(), json!({"?": {"name": of}}))]);
        for (at, (the, is)) in fields.iter().enumerate() {
            with.insert(
                format!("f{at}"),
                json!({"the": the, "cardinality": cardinality(the)}),
            );
            terms.insert(format!("f{at}"), is.json());
        }
        json!({ "assert": { "with": with }, "where": terms })
    }
    fn step(rows: Vec<Row>, the: &str, of: &'static str, is: &Term, held: &Held) -> Vec<Row> {
        let empty = BTreeMap::new();
        let by = held.get(the).unwrap_or(&empty);
        let mut out = Vec::new();
        for row in rows {
            let subjects: Vec<(&String, &BTreeSet<String>)> = match row.get(of) {
                Some(bound) => by.get_key_value(bound).into_iter().collect(),
                None => by.iter().collect(),
            };
            for (subject, values) in subjects {
                for value in values {
                    let mut next = row.clone();
                    next.insert(of, subject.clone());
                    match is {
                        Term::Any => {}
                        Term::Const(_, c) if c == value => {}
                        Term::Const(..) => continue,
                        Term::Var(name) => match next.get(name) {
                            Some(bound) if bound != value => continue,
                            _ => {
                                next.insert(name, value.clone());
                            }
                        },
                    }
                    out.push(next);
                }
            }
        }
        out
    }
    fn naive(body: &Body, held: &Held) -> Vec<Row> {
        let mut rows = vec![Row::new()];
        for (the, of, is) in &body.when {
            rows = step(rows, the, of, is, held);
        }
        rows.retain(|row| {
            body.unless.iter().all(|(of, fields)| {
                let mut found = vec![row.clone()];
                for (the, is) in fields {
                    found = step(found, the, of, is, held);
                }
                found.is_empty()
            })
        });
        rows
    }

    struct Program {
        facts: Vec<(String, String, Value)>,
        rules: Vec<(String, Body)>,
        query: Body,
        select: Vec<&'static str>,
        held: Held,
    }

    fn constant(rng: &mut Rng) -> Term {
        match rng.below(6) {
            0 => Term::Const(json!("1"), "t1".into()),
            1 => Term::Const(json!(2.5), "n2.5".into()),
            n => {
                let v = n % 4;
                Term::Const(json!(v), format!("n{v}"))
            }
        }
    }
    fn unless(
        rng: &mut Rng,
        relations: &[String],
        bound: &[&'static str],
    ) -> (&'static str, Vec<Field>) {
        let subject = if bound.contains(&"y") && rng.chance(2) {
            "y"
        } else {
            "x"
        };
        let mut fields = Vec::new();
        for _ in 0..2 + rng.below(2) {
            let the = rng.one(relations);
            let term = match rng.below(8) {
                0 | 1 | 2 => constant(rng),
                3 | 4 => Term::Any,
                5 => Term::Any,
                _ => Term::Var(rng.one(bound)),
            };
            fields.push((the, term));
        }
        (subject, fields)
    }

    fn program(seed: u64, n: u64) -> (Program, Rng) {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 77);
        for _ in 0..5 {
            rng.below(3);
        }
        let name = ["id", "f", "m", "s", "z"][(seed % 5) as usize];
        let id = |at: u64| format!("{name}:{at:05}");
        let mut facts = Vec::new();
        let asked = [6, 15, 16, 40, 100][rng.below(5) as usize].min(n);
        let apart = n / asked;
        for the in ["p/b0", "p/b1", "p/b2", "p/b3"] {
            let (often, each) = (3 + rng.below(6), 1 + rng.below(2));
            let one_value = rng.chance(3);
            for at in 0..n {
                if rng.below(8) >= often {
                    continue;
                }
                for _ in 0..each {
                    let is = match (one_value, rng.below(12)) {
                        (true, _) => Value::UnsignedInt(1),
                        (_, 0) => Value::String("1".into()),
                        (_, 1) => Value::Float(1.0),
                        (_, 2) => Value::Float(2.5),
                        (_, 3) => Value::Entity(id(rng.below(n)).parse().unwrap()),
                        (_, k) => Value::UnsignedInt((k % 4).into()),
                    };
                    facts.push((the.to_string(), id(at), is));
                }
            }
        }
        for at in 0..n {
            if rng.chance(2) {
                facts.push((
                    "p/o0".into(),
                    id(at),
                    Value::UnsignedInt(rng.below(3).into()),
                ));
            }
            if rng.chance(3) {
                let is = match rng.below(6) {
                    0 => Value::UnsignedInt(rng.below(4).into()),
                    1 => Value::String("1".into()),
                    _ => Value::Entity(
                        id(if rng.chance(2) {
                            (at + 1) % n
                        } else {
                            rng.below(n)
                        })
                        .parse()
                        .unwrap(),
                    ),
                };
                facts.push(("p/link".into(), id(at), is));
            }
            if at % apart == 0 {
                facts.push(("p/go".into(), id(at), Value::UnsignedInt(1)));
                // What each asked for links to is of one kind or mixed.
                let is = if rng.chance(4) {
                    Value::UnsignedInt(rng.below(4).into())
                } else {
                    Value::Entity(id(rng.below(n)).parse().unwrap())
                };
                facts.push(("p/link".into(), id(at), is));
            }
        }
        let mut held = Held::new();
        for (the, of, is) in &facts {
            held.entry(the.clone())
                .or_default()
                .entry(format!("e{of}"))
                .or_default()
                .insert(canon(is));
        }
        let mut relations: Vec<String> = ["p/b0", "p/b1", "p/b2", "p/b3", "p/o0", "p/link"]
            .map(String::from)
            .to_vec();
        let mut rules: Vec<(String, Body)> = Vec::new();
        for at in 0..rng.below(4) {
            let the = format!("q/d{at}");
            let mut of_this = Vec::new();
            if rng.chance(4) {
                // Reach over links: a cycle of rules.
                of_this.push(Body {
                    when: vec![("p/link".into(), "x", Term::Var("a"))],
                    unless: vec![],
                });
                of_this.push(Body {
                    when: vec![
                        ("p/link".into(), "x", Term::Var("z")),
                        (the.clone(), "z", Term::Var("a")),
                    ],
                    unless: vec![],
                });
            } else {
                for _ in 0..1 + rng.below(2) {
                    let mut when = vec![(rng.one(&relations), "x", Term::Var("a"))];
                    if rng.chance(2) {
                        when.push((
                            rng.one(&relations),
                            "x",
                            if rng.chance(2) {
                                Term::Any
                            } else {
                                constant(&mut rng)
                            },
                        ));
                    }
                    let not = if rng.chance(3) {
                        let fields = (0..2)
                            .map(|_| {
                                (
                                    rng.one(&relations),
                                    match rng.below(3) {
                                        0 => Term::Any,
                                        1 => Term::Var("a"),
                                        _ => constant(&mut rng),
                                    },
                                )
                            })
                            .collect();
                        vec![("x", fields)]
                    } else {
                        vec![]
                    };
                    of_this.push(Body { when, unless: not });
                }
            }
            loop {
                let mut more = Vec::new();
                for body in &of_this {
                    for row in naive(body, &held) {
                        more.push((row["x"].clone(), row["a"].clone()));
                    }
                }
                let mine = held.entry(the.clone()).or_default();
                let mut grew = false;
                for (of, is) in more {
                    grew |= mine.entry(of).or_default().insert(is);
                }
                if !grew {
                    break;
                }
            }
            rules.extend(of_this.into_iter().map(|body| (the.clone(), body)));
            relations.push(the.clone());
            relations.push(the);
        }
        let mut when = vec![("p/go".to_string(), "x", Term::Const(json!(1), "n1".into()))];
        let mut bound = vec!["x"];
        if rng.chance(2) {
            when.push((rng.one(&relations), "x", Term::Var("v")));
            bound.push("v");
        }
        if rng.chance(2) {
            when.push(("p/link".into(), "x", Term::Var("y")));
            bound.push("y");
        }
        let mut nots = vec![unless(&mut rng, &relations, &bound)];
        if rng.chance(4) {
            nots.push(unless(&mut rng, &relations, &bound));
        }
        (
            Program {
                facts,
                rules,
                query: Body { when, unless: nots },
                select: bound,
                held,
            },
            rng,
        )
    }

    /// The read of one relation as a concept of one field.
    fn concept_json(the: &str, of: &'static str, is: &Term) -> Json {
        json!({ "assert": { "with": { "v": { "the": the, "cardinality": cardinality(the) } } }, "where": { "this": Term::Var(of).json(), "v": is.json() } })
    }

    /// One read: its query, and what it answers where that is plain.
    struct Read {
        what: String,
        premises: Vec<Json>,
        unless: Vec<Json>,
        select: Vec<&'static str>,
        expected: Option<BTreeSet<Vec<String>>>,
    }

    fn projected(rows: Vec<Row>, select: &[&'static str]) -> BTreeSet<Vec<String>> {
        rows.into_iter()
            .map(|row| select.iter().map(|v| row[v].clone()).collect())
            .collect()
    }

    fn reads(rng: &mut Rng, p: &Program) -> Vec<Read> {
        let mut relations: Vec<String> = ["p/b0", "p/b1", "p/b2", "p/b3", "p/o0", "p/link"]
            .map(String::from)
            .to_vec();
        for (the, _) in &p.rules {
            relations.push(the.clone());
            relations.push(the.clone());
        }
        let mut out = Vec::new();
        let plain = |what: &str,
                     when: Vec<(String, &'static str, Term)>,
                     unless: Vec<(&'static str, Vec<Field>)>,
                     select: Vec<&'static str>| {
            let premises = when
                .iter()
                .map(|(t, of, is)| fact_json(t, of, is))
                .collect();
            let nots = unless.iter().map(|(of, f)| unless_json(of, f)).collect();
            let said = format!("{what} {when:?} unless {unless:?}");
            let expected = Some(projected(naive(&Body { when, unless }, &p.held), &select));
            Read {
                what: said,
                premises,
                unless: nots,
                select,
                expected,
            }
        };
        let concepts = |mut read: Read, when: &[(String, &'static str, Term)]| {
            read.what = format!("as concepts, {}", read.what);
            read.premises = when
                .iter()
                .map(|(t, of, is)| concept_json(t, of, is))
                .collect();
            read
        };
        let the = rng.one(&relations);
        out.push(plain(
            "fact",
            vec![(the.clone(), "x", Term::Var("v"))],
            vec![],
            vec!["x", "v"],
        ));
        // The same as a concept of one field, of a type or none.
        let the = rng.one(&relations);
        let (kind, first) = rng.one(&[("", ""), ("text:", "t"), ("entity:", "e")]);
        let mut field = json!({"the": the, "cardinality": cardinality(&the)});
        if !kind.is_empty() {
            field["as"] = json!(kind);
        }
        let rows = naive(
            &Body {
                when: vec![(the.clone(), "x", Term::Var("v"))],
                unless: vec![],
            },
            &p.held,
        )
        .into_iter()
        .filter(|row| row["v"].starts_with(first))
        .collect();
        out.push(Read { what: format!("concept {the} as {kind:?}"), premises: vec![json!({"assert": {"with": {"v": field}}, "where": {"this": Term::Var("x").json(), "v": Term::Var("v").json()}})], unless: vec![], select: vec!["x", "v"], expected: Some(projected(rows, &["x", "v"])) });
        let the = rng.one(&relations);
        let deduced = rng.chance(2);
        let mut read = fact_json(&the, "x", &Term::Var("v"));
        read["where"]["deduced"] = json!(deduced);
        out.push(Read {
            what: format!("deduced {deduced} {the}"),
            premises: vec![read],
            unless: vec![],
            select: vec!["x", "v"],
            expected: None,
        });
        let (a, b) = (rng.one(&relations), rng.one(&relations));
        out.push(plain(
            "join",
            vec![
                (a.clone(), "x", Term::Var("v")),
                (b.clone(), "x", Term::Var("a")),
            ],
            vec![],
            vec!["x", "v", "a"],
        ));
        let when = vec![
            (a.clone(), "x", Term::Var("v")),
            (b.clone(), "x", Term::Var("a")),
        ];
        let joined = concepts(
            plain("join", when.clone(), vec![], vec!["x", "v", "a"]),
            &when,
        );
        let when = vec![
            ("p/link".into(), "x", Term::Var("y")),
            (b.clone(), "y", Term::Var("a")),
        ];
        let crossed = concepts(
            plain("across", when.clone(), vec![], vec!["x", "y", "a"]),
            &when,
        );
        let when = vec![(a.clone(), "x", Term::Var("v"))];
        let negated = concepts(
            plain(
                "unless",
                when.clone(),
                vec![("x", vec![(b.clone(), Term::Var("v"))])],
                vec!["x", "v"],
            ),
            &when,
        );
        let when = vec![
            (a.clone(), "x", Term::Var("v")),
            (b.clone(), "x", Term::Const(json!(1), "n1".into())),
        ];
        let given = concepts(
            plain("one given", when.clone(), vec![], vec!["x", "v"]),
            &when,
        );
        out.push(plain(
            "across",
            vec![
                ("p/link".into(), "x", Term::Var("y")),
                (b.clone(), "y", Term::Var("a")),
            ],
            vec![],
            vec!["x", "y", "a"],
        ));
        out.push(plain(
            "unless",
            vec![(a, "x", Term::Var("v"))],
            vec![("x", vec![(b, Term::Var("v"))])],
            vec!["x", "v"],
        ));
        out.extend([joined, crossed, negated, given]);
        out
    }

    fn rows_of(
        rows: &[dialog_query::query::PremiseRow],
        select: &[&'static str],
    ) -> BTreeSet<Vec<String>> {
        rows.iter()
            .map(|row| {
                select
                    .iter()
                    .map(|v| row.get(v).map(canon).unwrap_or_default())
                    .collect()
            })
            .collect()
    }

    fn off(off: bool) {
        dialog_query::REVIEW_OFF.store(off, std::sync::atomic::Ordering::SeqCst);
    }

    #[tokio::test]
    async fn review_beside() -> Result<()> {
        let get = |name: &str, or: u64| {
            std::env::var(name)
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(or)
        };
        let (from, count) = (get("REVIEW_FROM", 0), get("REVIEW_COUNT", 3));
        let sizes: &[u64] = if get("REVIEW_LARGE", 0) == 1 {
            &[1_500, 4_000]
        } else {
            &[12, 60, 400]
        };
        let (mut wrong, mut longer, mut more, mut refused, mut asked, mut filled) =
            (Vec::new(), Vec::new(), Vec::new(), 0, 0, 0);
        type Sum = (usize, usize, usize, usize, usize, usize);
        let mut sums: BTreeMap<(&str, bool, bool), Sum> = BTreeMap::new();
        for seed in from..from + count {
            let n = sizes[seed as usize % sizes.len()];
            let (p, mut rng) = program(seed, n);
            let reads = reads(&mut rng, &p);
            let order = Order::ALL[(seed / 5) as usize % 4];
            let began = std::time::Instant::now();
            eprintln!(
                "seed {seed} n {n} facts {} rules {} {order:?}",
                p.facts.len(),
                p.rules.len()
            );
            for layered in [false] {
                let layers: Vec<Entity> = if layered {
                    vec!["memory:one".parse()?, "memory:two".parse()?]
                } else {
                    vec![]
                };
                let mut at = Rng(seed + 5);
                let mut written: Vec<Vec<Instruction>> = vec![Vec::new(); layers.len() + 1];
                for (the, of, is) in &p.facts {
                    let one = the == "p/o0";
                    let to = if one {
                        0
                    } else {
                        at.below(written.len() as u64) as usize
                    };
                    written[to].push(Instruction::Assert(
                        Fact {
                            the: the.parse()?,
                            of: of.parse()?,
                            is: is.clone(),
                        },
                        if one {
                            Cardinality::One
                        } else {
                            Cardinality::Many
                        },
                    ));
                }
                let mut held: Vec<Changes> = written.into_iter().map(Changes::from_iter).collect();
                for (the, body) in &p.rules {
                    let when: Vec<Json> = body
                        .when
                        .iter()
                        .map(|(t, of, is)| fact_json(t, of, is))
                        .collect();
                    let mut rule = json!({ "deduce": [{ "attribute": { "the": the, "cardinality": "many" }, "of": Term::Var("x").json(), "is": Term::Var("a").json() }], "when": when });
                    if !body.unless.is_empty() {
                        rule["unless"] = json!(
                            body.unless
                                .iter()
                                .map(|(of, f)| unless_json(of, f))
                                .collect::<Vec<_>>()
                        );
                    }
                    serde_json::from_value::<DeduceDescriptor>(rule)?
                        .compile()?
                        .assert(&mut held[0]);
                }
                // An effect that reads one relation whole when a command comes.
                let effect_reads = p
                    .rules
                    .first()
                    .map_or("p/b0".to_string(), |(the, _)| the.clone());
                let effect = json!({
                    "induce": { "assert": [{ "attribute": { "the": "out/saw", "cardinality": "many" }, "of": Term::Var("x").json(), "is": Term::Var("v").json() }] },
                    "when": [
                        { "assert": { "the": { "symbol:": "cmd/go" }, "cardinality": "many" }, "where": { "of": {"?": {"name": "c"}}, "is": 1 } },
                        concept_json(&effect_reads, "x", &Term::Var("v"))
                    ]
                });
                serde_json::from_value::<dialog_query::rule::InduceDescriptor>(effect)?
                    .compile()?
                    .assert(&mut held[0]);
                let upstream = Upstream::new(held, &layers).await?;
                for ahead in [false, true] {
                    for (index, read) in reads.iter().enumerate() {
                        if !(index == 7 && !ahead || index == 4 || index == 9 && ahead) {
                            continue;
                        }
                        let mut premises: Vec<Premise> = Vec::new();
                        for premise in &read.premises {
                            premises
                                .push(Premise::Assert(serde_json::from_value(premise.clone())?));
                        }
                        for premise in &read.unless {
                            premises.push(Premise::Unless(Negation(serde_json::from_value(
                                premise.clone(),
                            )?)));
                        }
                        let query = match PremiseQuery::new(premises, read.select.clone()) {
                            Ok(query) => query,
                            Err(_) => {
                                refused += 1;
                                continue;
                            }
                        };
                        eprintln!(
                            "  {:?} layered {layered} ahead {ahead} {}",
                            began.elapsed(),
                            read.what
                        );
                        let mut said = Vec::new();
                        for turn in 0..6 {
                            use std::sync::atomic::Ordering::SeqCst;
                            let (branch, env) = upstream.replica(ahead).await?;
                            off(turn % 2 == 0);
                            let read_it = branch.query();
                            crate::helpers::ZZFAR.store(true, SeqCst);
                            let at = std::time::Instant::now();
                            let rows = read_it
                                .select(query.clone())
                                .perform(&env)
                                .try_vec()
                                .await?;
                            crate::helpers::ZZFAR.store(false, SeqCst);
                            println!(
                                "ZZR far {index} ahead {ahead} off {} rows {} {:.3}s",
                                turn % 2 == 0,
                                rows.len(),
                                at.elapsed().as_secs_f32()
                            );
                        }
                        for is_off in [true, false, false, true] {
                            off(is_off);
                            let (branch, env) = upstream.replica(ahead).await?;
                            let query = query.clone();
                            let zz_at = std::time::Instant::now();
                            let (rows, rounds) = if layered {
                                let stack = branch.stack().perform(&env).await?;
                                let session = stack.query();
                                let rows = session.select(query).perform(&env).try_vec();
                                env.rounds(order, rows).await
                            } else {
                                let session = branch.query();
                                let rows = session.select(query).perform(&env).try_vec();
                                env.rounds(order, rows).await
                            };
                            println!(
                                "ZZR gate {index} ahead {ahead} off {is_off} trips {} blocks {} {:.1}s {}",
                                rounds.len(),
                                rounds.iter().sum::<usize>(),
                                zz_at.elapsed().as_secs_f32(),
                                read.what
                            );
                            let rows = rows_of(&rows?, &read.select);
                            asked += 1;
                            filled += usize::from(!rows.is_empty());
                            if let Some(expected) = &read.expected
                                && *expected != rows
                            {
                                wrong.push(format!("seed {seed} layered {layered} ahead {ahead} off {is_off} {}: {} for {}", read.what, rows.len(), expected.len()));
                            }
                            said.push((rows, rounds.len(), rounds.iter().sum::<usize>()));
                        }
                        let what = format!(
                            "seed {seed} n {n} layered {layered} ahead {ahead} {order:?} {}",
                            read.what
                        );
                        if said[0].0 != said[1].0 {
                            wrong.push(format!("moved: {what}"));
                        }
                        let kind = [
                            "fact", "concept", "deduced", "join", "across", "unless", "join c",
                            "across c", "unless c", "given c",
                        ][index];
                        let sum = sums.entry((kind, layered, ahead)).or_default();
                        sum.0 += 1;
                        sum.1 += said[0].1;
                        sum.2 += said[1].1;
                        sum.3 += said[0].2;
                        sum.4 += said[1].2;
                        sum.5 += usize::from(said[1].1 < said[0].1);
                        if said[1].1 > said[0].1 {
                            longer.push(format!("{what}: {} -> {}", said[0].1, said[1].1));
                        }
                        if said[1].2 > said[0].2 {
                            more.push(format!(
                                "{what}: {} -> {} blocks, {} -> {} trips",
                                said[0].2, said[1].2, said[0].1, said[1].1
                            ));
                        }
                    }
                    if true {
                        continue;
                    }
                    // A live query: its first poll, one after an unrelated
                    // write, one after a write it reads. Then a save.
                    let read = &reads[0];
                    let deduced = &reads[1];
                    for (kind, read) in [("live", read), ("live concept", deduced)] {
                        let mut said: Vec<Vec<(usize, usize, Option<(usize, usize)>)>> = Vec::new();
                        for is_off in [true, false] {
                            off(is_off);
                            let (branch, env) = upstream.replica(ahead).await?;
                            let query = PremiseQuery::new(
                                vec![Premise::Assert(serde_json::from_value(
                                    read.premises[0].clone(),
                                )?)],
                                read.select.clone(),
                            )?
                            .this("x")?;
                            let mut subscription = branch.subscribe(query);
                            let mut polls = Vec::new();
                            for write in [None, Some("aside/x"), Some("p/b0"), Some("p/b1")] {
                                if let Some(the) = write {
                                    let mut changes = Changes::new();
                                    dialog_corpus::Update::associate(
                                        &mut changes,
                                        the.parse()?,
                                        "k:new".parse()?,
                                        Value::UnsignedInt(3),
                                        Cardinality::Many,
                                    );
                                    branch
                                        .transaction()
                                        .integrate(changes)
                                        .commit()
                                        .publish()
                                        .perform(&env)
                                        .await?;
                                }
                                let (delta, rounds) =
                                    env.rounds(order, subscription.poll(&env)).await;
                                polls.push((
                                    rounds.len(),
                                    rounds.iter().sum(),
                                    delta?
                                        .map(|delta| (delta.asserted.len(), delta.retracted.len())),
                                ));
                            }
                            said.push(polls);
                        }
                        for (poll, (before, now)) in said[0].iter().zip(&said[1]).enumerate() {
                            let what = format!(
                                "seed {seed} n {n} ahead {ahead} {order:?} {kind} poll {poll} {}",
                                read.what
                            );
                            if before.2 != now.2 {
                                wrong.push(format!("moved: {what}: {:?} {:?}", before.2, now.2));
                            }
                            let sum = sums
                                .entry((
                                    if poll == 0 {
                                        "live first"
                                    } else {
                                        "live later"
                                    },
                                    false,
                                    ahead,
                                ))
                                .or_default();
                            sum.0 += 1;
                            sum.1 += before.0;
                            sum.2 += now.0;
                            sum.3 += before.1;
                            sum.4 += now.1;
                            sum.5 += usize::from(now.0 < before.0);
                            if now.0 > before.0 {
                                longer.push(format!("{what}: {} -> {}", before.0, now.0));
                            }
                            if now.1 > before.1 {
                                more.push(format!("{what}: {} -> {} blocks", before.1, now.1));
                            }
                        }
                    }
                    let mut said = Vec::new();
                    for is_off in [true, false, true, false, true, false, true, false] {
                        off(is_off);
                        let (branch, env) = upstream.replica(ahead).await?;
                        let mut changes = Changes::new();
                        dialog_corpus::Update::associate(
                            &mut changes,
                            "cmd/go".parse()?,
                            "k:cmd".parse()?,
                            Value::UnsignedInt(1),
                            Cardinality::Many,
                        );
                        let commit = branch.transaction().integrate(changes).commit().publish();
                        let (done, rounds) = env.rounds(order, commit.perform(&env)).await;
                        done?;
                        let read: Json = fact_json("out/saw", "x", &Term::Var("v"));
                        let query = PremiseQuery::new(
                            vec![Premise::Assert(serde_json::from_value(read)?)],
                            ["x", "v"],
                        )?;
                        let rows = branch.query().select(query).perform(&env).try_vec().await?;
                        said.push((
                            rows_of(&rows, &["x", "v"]),
                            rounds.len(),
                            rounds.iter().sum::<usize>(),
                        ));
                    }
                    let all: Vec<usize> = said
                        .iter()
                        .map(|it: &(BTreeSet<Vec<String>>, usize, usize)| it.1)
                        .collect();
                    let least = |off: usize| {
                        said.iter()
                            .skip(off)
                            .step_by(2)
                            .min_by_key(|it| (it.1, it.2))
                            .cloned()
                            .expect("a save")
                    };
                    let said = [least(0), least(1)];
                    let expected = projected(
                        naive(
                            &Body {
                                when: vec![(effect_reads.clone(), "x", Term::Var("v"))],
                                unless: vec![],
                            },
                            &p.held,
                        ),
                        &["x", "v"],
                    );
                    let what = format!(
                        "seed {seed} n {n} ahead {ahead} {order:?} save by {effect_reads}, off and on by turns {all:?}"
                    );
                    if said[1].0 != expected {
                        wrong.push(format!(
                            "{what}: {} for {}, without the change {}",
                            said[1].0.len(),
                            expected.len(),
                            said[0].0.len()
                        ));
                    }
                    let sum = sums.entry(("save", false, ahead)).or_default();
                    sum.0 += 1;
                    sum.1 += said[0].1;
                    sum.2 += said[1].1;
                    sum.3 += said[0].2;
                    sum.4 += said[1].2;
                    sum.5 += usize::from(said[1].1 < said[0].1);
                    if said[1].1 > said[0].1 {
                        longer.push(format!("{what}: {} -> {}", said[0].1, said[1].1));
                    }
                    if said[1].2 > said[0].2 {
                        more.push(format!("{what}: {} -> {} blocks", said[0].2, said[1].2));
                    }
                }
            }
        }
        off(false);
        println!(
            "asked {asked}, with rows {filled}, refused {refused}, wrong {}, longer {}, more blocks {}",
            wrong.len(),
            longer.len(),
            more.len()
        );
        for ((kind, layered, ahead), s) in &sums {
            println!(
                "sum {kind:<12} layered {layered:<5} ahead {ahead:<5} reads {} trips {} -> {} blocks {} -> {} shorter {}",
                s.0, s.1, s.2, s.3, s.4, s.5
            );
        }
        for (name, lines) in [("WRONG", &wrong), ("LONGER", &longer), ("MORE", &more)] {
            for line in lines.iter().take(14) {
                println!("{name} {line}");
            }
        }
        Ok(())
    }
}
