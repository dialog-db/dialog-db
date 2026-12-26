//! Which rules a read with its entity bound evaluates, and that leaving
//! the others out changes no answer.
//!
//! A test that counts evaluations turns off the check every other test
//! of this crate runs under, which evaluates the rules left out too and
//! fails where one derives something (see `ConceptQuery::relation`).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use super::tally::{self, Tally};
use crate::attribute::query::AttributeQuery;
use crate::attribute::{AttributeDescriptor, Relation};
use crate::concept::descriptor::{ConceptDescriptor, ConceptFieldDescriptor};
use crate::concept::query::ConceptQuery;
use crate::constraint::Constraint;
use crate::constraint::equality::Equality;
use crate::negation::Negation;
use crate::premise::{Premise, reading};
use crate::query::Application as _;
use crate::rule::deductive::DeductiveRule;
use crate::selection::Selection as _;
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::types::Any;
use crate::{Cardinality, Match, Parameters, Proposition, Term, Type, Value, Write, the};
use dialog_corpus::Entity;
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_repository::Branch;
use dialog_storage::provider::storage::VolatileSpace;

/// The relation every rule here concludes.
const SHOWN: &str = "item/shown";
/// The attribute the rules are guarded by, of many values.
const KIND: &str = "item/kind";
/// The kinds a rule is written for.
const KINDS: [&str; 5] = ["a", "b", "c", "d", "e"];

/// Turns off the check of the rules left out while it lives, so a test
/// counts what a read outside the tests evaluates.
struct Counting;

impl Counting {
    fn start() -> Self {
        tally::check(false);
        tally::take();
        Counting
    }
}

impl Drop for Counting {
    fn drop(&mut self) {
        tally::check(true);
    }
}

fn relation(the: &str) -> Relation {
    the.parse().expect("a relation")
}

fn text(the: &str, cardinality: Cardinality) -> AttributeDescriptor {
    AttributeDescriptor::new(relation(the), "", cardinality, Some(Type::String))
}

fn shown() -> ConceptDescriptor {
    ConceptDescriptor::try_from(vec![("name", text(SHOWN, Cardinality::Many))]).expect("a concept")
}

fn this() -> Term<Entity> {
    Term::var("this")
}

fn word(value: &str) -> Term<Any> {
    Term::Constant(Value::String(value.into()))
}

/// `the(this) = value`, as the formal notation spells a premise.
fn holds(the: &str, value: Term<Any>) -> Premise {
    reading(relation(the), this(), value, Some(Cardinality::Many))
}

/// `premise` negated.
fn unless(premise: Premise) -> Premise {
    match premise {
        Premise::Assert(read) => Premise::Unless(Negation(read)),
        other => other,
    }
}

/// `shown(this) := name :- kind(this) = kind, label/kind(this) = name`.
fn guarded(kind: &str) -> DeductiveRule {
    DeductiveRule::new(
        shown(),
        vec![
            holds(KIND, word(kind)),
            holds(&format!("label/{kind}"), Term::var("name")),
        ],
    )
    .expect("a rule")
}

/// `shown(this) := name :- label/any(this) = name`: a rule for every
/// entity.
fn unguarded() -> DeductiveRule {
    DeductiveRule::new(shown(), vec![holds("label/any", Term::var("name"))]).expect("a rule")
}

fn registry(rules: impl IntoIterator<Item = DeductiveRule>) -> RuleRegistry {
    let mut registry = RuleRegistry::new();
    for rule in rules {
        registry.register(rule).expect("a rule registers");
    }
    registry
}

fn entity(name: &str) -> Entity {
    format!("id:{name}").parse().expect("an entity")
}

type Operator = Peer<VolatileSpace, Session>;

/// A branch holding:
///
/// - `one`: kind `a`, with a label for `a` and one for `b`;
/// - `two`: kinds `a` and `c`, with labels for `a`, `c` and `d`, and
///   the parent `four`;
/// - `three`: kind `e`, with a label for `e`, hidden;
/// - `four`: no kind, with a label for `a` and one for any;
/// - `five`: kind `e`, with a label for `e`.
async fn stocked() -> anyhow::Result<(Operator, Branch)> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let says = |value: &str| value.to_string();
    branch
        .transaction()
        .assert(the!("item/kind").of(entity("one")).is(says("a")))
        .assert(the!("label/a").of(entity("one")).is(says("a1")))
        .assert(the!("label/b").of(entity("one")).is(says("b1")))
        .assert(the!("item/kind").of(entity("two")).is(says("a")))
        .assert(the!("item/kind").of(entity("two")).is(says("c")))
        .assert(the!("label/a").of(entity("two")).is(says("a2")))
        .assert(the!("label/c").of(entity("two")).is(says("c2")))
        .assert(the!("label/d").of(entity("two")).is(says("d2")))
        .assert(the!("item/parent").of(entity("two")).is(entity("four")))
        .assert(the!("item/kind").of(entity("three")).is(says("e")))
        .assert(the!("label/e").of(entity("three")).is(says("e3")))
        .assert(the!("item/hidden").of(entity("three")).is(true))
        .assert(the!("label/a").of(entity("four")).is(says("a4")))
        .assert(the!("label/any").of(entity("four")).is(says("any4")))
        .assert(the!("item/kind").of(entity("five")).is(says("e")))
        .assert(the!("label/e").of(entity("five")).is(says("e5")))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    Ok((operator, branch))
}

/// What [`SHOWN`] holds for `of`, or for every entity, read `:in`
/// `layer` where one is given: each row's entity and value, sorted.
async fn read(
    source: &TestEnv<'_>,
    of: Option<&str>,
    layer: Option<Term<Entity>>,
) -> anyhow::Result<Vec<(String, String)>> {
    // A layer named by a variable is bound under the variable's name.
    let bound = layer.as_ref().and_then(Term::name).map(String::from);
    let bound = bound.as_deref();
    let field = match layer {
        Some(layer) => text(SHOWN, Cardinality::Many).in_layer(layer),
        None => text(SHOWN, Cardinality::Many),
    };
    let predicate = ConceptDescriptor::of_attribute(&ConceptFieldDescriptor::required(field));
    let mut terms = Parameters::new();
    terms.insert(
        "this".into(),
        match of {
            Some(of) => Term::Constant(Value::Entity(entity(of))),
            None => Term::var("who"),
        },
    );
    terms.insert(ConceptDescriptor::VALUE.into(), Term::var("what"));
    if let Some(name) = bound {
        terms.insert(name.to_string(), Term::var(name));
    }
    let rows = ConceptQuery { terms, predicate }
        .evaluate(Match::new().seed(), source)
        .try_vec()
        .await?;
    let mut read: Vec<(String, String)> = rows
        .iter()
        .map(|row| {
            let who = match (of, row.value_of("who")) {
                (Some(of), _) => of.to_string(),
                (None, Some(Value::Entity(who))) => who.to_string().replace("id:", ""),
                (None, other) => format!("{other:?}"),
            };
            let what = match row.value_of("what") {
                Some(Value::String(what)) => what.clone(),
                other => format!("{other:?}"),
            };
            (who, what)
        })
        .collect();
    read.sort();
    Ok(read)
}

fn rows(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    pairs
        .iter()
        .map(|(who, what)| (who.to_string(), what.to_string()))
        .collect()
}

/// A rule guarded by a constant the entity does not hold is not
/// evaluated: of five rules, each for a kind, a read of an entity of one
/// kind reads the kind once and evaluates the one rule for it.
#[dialog_common::test]
async fn it_evaluates_the_rule_whose_guard_the_entity_meets() -> anyhow::Result<()> {
    let (operator, branch) = stocked().await?;
    let source = TestEnv::new(&branch, &operator, registry(KINDS.map(guarded)));
    // Checked first: no rule left out derives anything.
    assert_eq!(
        read(&source, Some("one"), None).await?,
        rows(&[("one", "a1")])
    );

    let counting = Counting::start();
    assert_eq!(
        read(&source, Some("one"), None).await?,
        rows(&[("one", "a1")])
    );
    assert_eq!(
        tally::take(),
        Tally {
            reads: 1,
            evaluated: 1,
            skipped: 4
        }
    );
    drop(counting);
    Ok(())
}

/// A rule with no guard is evaluated for every entity, whatever the
/// guarded rules beside it: alone for an entity of no kind, and beside
/// the rule of its kind for an entity of one.
#[dialog_common::test]
async fn it_evaluates_a_rule_with_no_guard_for_every_entity() -> anyhow::Result<()> {
    let (operator, branch) = stocked().await?;
    let rules = KINDS.map(guarded).into_iter().chain([unguarded()]);
    let source = TestEnv::new(&branch, &operator, registry(rules));
    assert_eq!(
        read(&source, Some("four"), None).await?,
        rows(&[("four", "any4")])
    );

    let _counting = Counting::start();
    assert_eq!(
        read(&source, Some("four"), None).await?,
        rows(&[("four", "any4")])
    );
    assert_eq!(
        tally::take(),
        Tally {
            reads: 1,
            evaluated: 1,
            skipped: 5
        }
    );
    assert_eq!(
        read(&source, Some("one"), None).await?,
        rows(&[("one", "a1")])
    );
    assert_eq!(
        tally::take(),
        Tally {
            reads: 1,
            evaluated: 2,
            skipped: 4
        }
    );
    Ok(())
}

/// An entity holding several values under the guard attribute is read
/// by the rule of each.
#[dialog_common::test]
async fn it_evaluates_a_rule_for_each_value_the_entity_holds() -> anyhow::Result<()> {
    let (operator, branch) = stocked().await?;
    let source = TestEnv::new(&branch, &operator, registry(KINDS.map(guarded)));
    let expected = rows(&[("two", "a2"), ("two", "c2")]);
    assert_eq!(read(&source, Some("two"), None).await?, expected);

    let _counting = Counting::start();
    assert_eq!(read(&source, Some("two"), None).await?, expected);
    assert_eq!(
        tally::take(),
        Tally {
            reads: 1,
            evaluated: 2,
            skipped: 3
        }
    );
    Ok(())
}

/// A read with its entity free evaluates every rule, and reads no guard
/// attribute: it answers what each bound read answers.
#[dialog_common::test]
async fn it_evaluates_every_rule_for_a_free_entity() -> anyhow::Result<()> {
    let (operator, branch) = stocked().await?;
    let source = TestEnv::new(&branch, &operator, registry(KINDS.map(guarded)));
    let _counting = Counting::start();
    let every = read(&source, None, None).await?;
    assert_eq!(
        every,
        rows(&[
            ("five", "e5"),
            ("one", "a1"),
            ("three", "e3"),
            ("two", "a2"),
            ("two", "c2")
        ])
    );
    assert_eq!(
        tally::take(),
        Tally {
            reads: 0,
            evaluated: 5,
            skipped: 0
        }
    );
    let mut bound = Vec::new();
    for of in ["one", "two", "three", "four", "five"] {
        bound.extend(read(&source, Some(of), None).await?);
    }
    bound.sort();
    assert_eq!(bound, every);
    Ok(())
}

/// Negation through guarded rules: a guard under `unless` is no guard,
/// so its rule is evaluated for an entity whatever its kind, and a
/// guarded rule's own `unless` still withholds what it derives.
#[dialog_common::test]
async fn it_keeps_negation_through_guarded_rules() -> anyhow::Result<()> {
    let (operator, branch) = stocked().await?;
    // `shown(this) := name :- label/b(this) = name, unless kind(this) = "b"`.
    let not_b = DeductiveRule::new(
        shown(),
        vec![
            holds("label/b", Term::var("name")),
            unless(holds(KIND, word("b"))),
        ],
    )?;
    // The rule for `e`, withheld from a hidden entity.
    let unhidden = DeductiveRule::new(
        shown(),
        vec![
            holds(KIND, word("e")),
            holds("label/e", Term::var("name")),
            unless(holds("item/hidden", Term::Constant(Value::Boolean(true)))),
        ],
    )?;
    let rules = ["a", "b", "c", "d"]
        .map(guarded)
        .into_iter()
        .chain([not_b, unhidden]);
    let source = TestEnv::new(&branch, &operator, registry(rules));
    let one = rows(&[("one", "a1"), ("one", "b1")]);
    assert_eq!(read(&source, Some("one"), None).await?, one);
    assert_eq!(read(&source, Some("three"), None).await?, rows(&[]));
    assert_eq!(
        read(&source, Some("five"), None).await?,
        rows(&[("five", "e5")])
    );

    let _counting = Counting::start();
    assert_eq!(read(&source, Some("one"), None).await?, one);
    assert_eq!(
        tally::take(),
        Tally {
            reads: 1,
            evaluated: 2,
            skipped: 4
        },
        "the rule for `a` and the rule negating `b`"
    );
    assert_eq!(read(&source, Some("three"), None).await?, rows(&[]));
    assert_eq!(
        tally::take(),
        Tally {
            reads: 1,
            evaluated: 2,
            skipped: 4
        },
        "the rule for `e`, which its `unless` withholds, and the rule negating `b`"
    );
    Ok(())
}

/// Recursion below guarded rules: a guarded rule reading a relation
/// derived on a cycle answers through the cycle's fixpoint, for the
/// entities its guard admits.
#[dialog_common::test]
async fn it_reads_a_cycle_of_rules_from_a_guarded_rule() -> anyhow::Result<()> {
    let (operator, branch) = stocked().await?;
    let up = || {
        ConceptDescriptor::try_from(vec![(
            "above",
            AttributeDescriptor::new(
                relation("item/up"),
                "",
                Cardinality::Many,
                Some(Type::Entity),
            ),
        )])
        .expect("a concept")
    };
    let entity_of = |the: &str, of: Term<Entity>, is: Term<Any>| {
        reading(relation(the), of, is, Some(Cardinality::Many))
    };
    // `up(this) := above :- parent(this) = above`, and every `up` of it.
    let parent = DeductiveRule::new(
        up(),
        vec![entity_of("item/parent", this(), Term::var("above"))],
    )?;
    let ancestor = DeductiveRule::new(
        up(),
        vec![
            entity_of("item/parent", this(), Term::var("near")),
            entity_of("item/up", Term::var("near"), Term::var("above")),
        ],
    )?;
    // `shown(this) := name :- kind(this) = "c", up(this) = above,
    // label/any(above) = name`.
    let inherited = DeductiveRule::new(
        shown(),
        vec![
            holds(KIND, word("c")),
            entity_of("item/up", this(), Term::var("above")),
            reading(
                relation("label/any"),
                Term::var("above"),
                Term::var("name"),
                Some(Cardinality::Many),
            ),
        ],
    )?;
    let rules = KINDS
        .map(guarded)
        .into_iter()
        .chain([parent, ancestor, inherited]);
    let source = TestEnv::new(&branch, &operator, registry(rules));
    let two = rows(&[("two", "a2"), ("two", "any4"), ("two", "c2")]);
    assert_eq!(read(&source, Some("two"), None).await?, two);
    assert_eq!(
        read(&source, Some("one"), None).await?,
        rows(&[("one", "a1")])
    );

    let _counting = Counting::start();
    assert_eq!(read(&source, Some("two"), None).await?, two);
    let counted = tally::take();
    assert_eq!((counted.reads, counted.skipped), (1, 3), "{counted:?}");
    Ok(())
}

/// Recursion through guarded rules: guarded rules on a cycle are
/// evaluated by the cycle's fixpoint, which reads no guard attribute,
/// and a read of one entity answers what the fixpoint holds for it.
#[dialog_common::test]
async fn it_answers_guarded_rules_on_a_cycle_by_their_fixpoint() -> anyhow::Result<()> {
    let (operator, branch) = stocked().await?;
    // `shown(this) := name :- kind(this) = "c", parent(this) = above,
    // shown(above) = name`: what its parent shows.
    let inherited = DeductiveRule::new(
        shown(),
        vec![
            holds(KIND, word("c")),
            reading(
                relation("item/parent"),
                this(),
                Term::var("above"),
                Some(Cardinality::Many),
            ),
            reading(
                relation(SHOWN),
                Term::var("above"),
                Term::var("name"),
                Some(Cardinality::Many),
            ),
        ],
    )?;
    let rules = KINDS
        .map(guarded)
        .into_iter()
        .chain([unguarded(), inherited]);
    let source = TestEnv::new(&branch, &operator, registry(rules));
    let _counting = Counting::start();
    assert_eq!(
        read(&source, Some("two"), None).await?,
        rows(&[("two", "a2"), ("two", "any4"), ("two", "c2")])
    );
    assert_eq!(
        read(&source, Some("one"), None).await?,
        rows(&[("one", "a1")])
    );
    assert_eq!(tally::take().reads, 0, "a fixpoint reads no guard");
    Ok(())
}

/// A read in each layer: `:in` the primary the rules are rewritten
/// within it and their guards read it, `:in` a layer holding nothing no
/// guard is met and no rule is evaluated, and a read binding each layer
/// evaluates every rule, since only a row tells its guard's layer.
#[dialog_common::test]
async fn it_dispatches_a_read_in_a_layer_by_that_layer() -> anyhow::Result<()> {
    let (operator, branch) = stocked().await?;
    let source = TestEnv::new(&branch, &operator, registry(KINDS.map(guarded)));
    let memory: Entity = "memory:".parse()?;
    let session: Entity = "session:".parse()?;
    let primary = || Some(Term::from(memory.clone()));
    let empty = || Some(Term::from(session.clone()));
    let each = || Some(Term::<Entity>::var("where"));
    let two = rows(&[("two", "a2"), ("two", "c2")]);
    assert_eq!(read(&source, Some("two"), primary()).await?, two);
    assert_eq!(read(&source, Some("two"), empty()).await?, rows(&[]));
    assert_eq!(read(&source, Some("two"), each()).await?, two);

    let _counting = Counting::start();
    assert_eq!(read(&source, Some("two"), primary()).await?, two);
    assert_eq!(
        tally::take(),
        Tally {
            reads: 1,
            evaluated: 2,
            skipped: 3
        }
    );
    assert_eq!(read(&source, Some("two"), empty()).await?, rows(&[]));
    assert_eq!(
        tally::take(),
        Tally {
            reads: 1,
            evaluated: 0,
            skipped: 5
        }
    );
    assert_eq!(read(&source, Some("two"), each()).await?, two);
    assert_eq!(
        tally::take(),
        Tally {
            reads: 0,
            evaluated: 5,
            skipped: 0
        }
    );
    Ok(())
}

/// A guard written as an attribute premise, in a rule concluding a
/// write: the shape a notation compiles `(deduce (?f :shown ?x) (?f
/// :kind "a") …)` to, each head split from its rule and read through
/// the rows its body is remembered to yield.
#[dialog_common::test]
async fn it_dispatches_rules_concluding_writes() -> anyhow::Result<()> {
    let (operator, branch) = stocked().await?;
    let scan = |the: &str, is: Term<Any>| -> Premise {
        AttributeQuery::new(
            Term::from(relation(the)),
            this(),
            is,
            Term::blank(),
            Some(Cardinality::Many),
        )
        .into()
    };
    let writing = |kind: &str| {
        DeductiveRule::deduce(
            vec![Write::new(
                text(SHOWN, Cardinality::Many),
                Term::<Any>::var("this"),
                Term::<Any>::var("name"),
            )],
            vec![
                scan(KIND, word(kind)),
                scan(&format!("label/{kind}"), Term::var("name")),
            ],
        )
        .expect("a rule")
    };
    let source = TestEnv::new(&branch, &operator, registry(KINDS.map(writing)));
    let two = rows(&[("two", "a2"), ("two", "c2")]);
    assert_eq!(read(&source, Some("two"), None).await?, two);

    let _counting = Counting::start();
    assert_eq!(read(&source, Some("two"), None).await?, two);
    assert_eq!(
        tally::take(),
        Tally {
            reads: 1,
            evaluated: 2,
            skipped: 3
        }
    );
    let memory: Entity = "memory:".parse()?;
    assert_eq!(
        read(&source, Some("one"), Some(Term::from(memory))).await?,
        rows(&[("one", "a1")])
    );
    assert_eq!(
        tally::take(),
        Tally {
            reads: 1,
            evaluated: 1,
            skipped: 4
        }
    );
    Ok(())
}

/// A guard on a relation some rule derives is not dispatched by: what
/// is written under the relation is not all it holds, so every rule is
/// evaluated, and the rule whose guard a derived fact meets answers.
#[dialog_common::test]
async fn it_evaluates_every_rule_guarded_by_a_derived_relation() -> anyhow::Result<()> {
    let (operator, branch) = stocked().await?;
    // `kind(this) := "a" :- label/any(this) = _`, so `four` is of kind
    // `a` though nothing writes it.
    let kind = ConceptDescriptor::try_from(vec![("kind", text(KIND, Cardinality::Many))])?;
    let derived = DeductiveRule::new(
        kind,
        vec![
            holds("label/any", Term::blank()),
            Premise::Assert(Proposition::Constraint(Constraint::Equality(
                Equality::new(Term::<Any>::var("kind"), word("a")),
            ))),
        ],
    )?;
    let rules = KINDS.map(guarded).into_iter().chain([derived]);
    let source = TestEnv::new(&branch, &operator, registry(rules));
    let _counting = Counting::start();
    assert_eq!(
        read(&source, Some("four"), None).await?,
        rows(&[("four", "a4")])
    );
    let counted = tally::take();
    assert_eq!((counted.reads, counted.skipped), (0, 0), "{counted:?}");
    Ok(())
}

/// A number is no guard: a typed read takes one number for another, so
/// rules guarded by a number are all evaluated.
#[dialog_common::test]
async fn it_does_not_dispatch_by_a_number() -> anyhow::Result<()> {
    let (operator, branch) = stocked().await?;
    let ranked = |rank: u128| {
        DeductiveRule::new(
            shown(),
            vec![
                holds("item/rank", Term::Constant(Value::UnsignedInt(rank))),
                holds("label/a", Term::var("name")),
            ],
        )
        .expect("a rule")
    };
    let source = TestEnv::new(&branch, &operator, registry([1, 2, 3, 4].map(ranked)));
    let _counting = Counting::start();
    assert_eq!(read(&source, Some("one"), None).await?, rows(&[]));
    assert_eq!(
        tally::take(),
        Tally {
            reads: 0,
            evaluated: 4,
            skipped: 0
        }
    );
    Ok(())
}

/// Two rules sharing a guard attribute are too few to dispatch by it:
/// reading the attribute would cost what it spares.
#[dialog_common::test]
async fn it_does_not_dispatch_among_too_few_rules() -> anyhow::Result<()> {
    let (operator, branch) = stocked().await?;
    let source = TestEnv::new(&branch, &operator, registry(["a", "b"].map(guarded)));
    let _counting = Counting::start();
    assert_eq!(
        read(&source, Some("one"), None).await?,
        rows(&[("one", "a1")])
    );
    assert_eq!(
        tally::take(),
        Tally {
            reads: 0,
            evaluated: 2,
            skipped: 0
        }
    );
    Ok(())
}

/// A guard read under cardinality one elects among the claims of its
/// cell, and the index reads them all: the rule of a value that lost
/// the election is evaluated and derives nothing, and the rule of the
/// winner answers.
#[dialog_common::test]
async fn it_admits_the_rule_of_every_claim_under_cardinality_one() -> anyhow::Result<()> {
    let (operator, branch) = stocked().await?;
    for state in ["a", "b"] {
        branch
            .transaction()
            .assert(the!("item/state").of(entity("one")).is(state.to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
    }
    let stated = |state: &str| {
        DeductiveRule::new(
            shown(),
            vec![
                reading(
                    relation("item/state"),
                    this(),
                    word(state),
                    Some(Cardinality::One),
                ),
                holds(&format!("label/{state}"), Term::var("name")),
            ],
        )
        .expect("a rule")
    };
    let source = TestEnv::new(&branch, &operator, registry(KINDS.map(stated)));
    let elected = read(&source, Some("one"), None).await?;
    assert_eq!(elected.len(), 1, "one state is elected: {elected:?}");

    let _counting = Counting::start();
    assert_eq!(read(&source, Some("one"), None).await?, elected);
    assert_eq!(
        tally::take(),
        Tally {
            reads: 1,
            evaluated: 2,
            skipped: 3
        }
    );
    Ok(())
}
