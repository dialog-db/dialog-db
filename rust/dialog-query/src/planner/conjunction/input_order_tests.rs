//! A merge join steps through its inputs in one order, so an input that
//! answers in another loses rows (#1432, #1334). Each case here plans two
//! reads of the same entities that merge, one of which does not answer in
//! the order of the entity, and the first says of each kind of read whether
//! it does (the table is `sort_order`'s).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use super::PICKED_BALANCE;
use super::{MergeInput, asked_beside, sorted_on};
use crate::attribute::query::PROBE_LOOKAHEAD;
use crate::attribute::{Keyed, Relation, The};
use crate::concept::query::nesting::Descent;
use crate::corpus::Type;
use crate::optional::OptionalAttributeQuery;
use crate::planner::{Plan, Planner};
use crate::premise::reading;
use crate::selection::{Match, Selection};
use crate::selective::Selective;
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::type_system::Type as Kind;
use crate::types::Any;
use crate::{
    AttributeDescriptor, AttributeQuery, Cardinality, ConceptDescriptor, ConceptFieldDescriptor,
    ConceptQuery, DeductiveRule, Parameters, Premise, Proposition, Term, Value, the,
};
use anyhow::Result;
use core::future::poll_fn;
use core::pin::Pin;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::task::Poll;
use dialog_corpus::{Entity, Symbol};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_repository::Branch;
use dialog_storage::provider::storage::VolatileSpace;
use std::collections::BTreeSet;
use std::sync::Arc;

/// How many entities each case stores.
const THINGS: usize = 40;

/// Named at different lengths: the table of a recursion holds its rows by
/// keys that begin with a length, so it is in the entities' order where
/// they are of one length, and not here.
fn thing(at: usize) -> Entity {
    format!("id:thing-{at}").parse().expect("an entity")
}

/// An entity too long to stand in the key of a fact whose value it is.
fn long(at: usize) -> Entity {
    format!("id:{}-{at:03}", "x".repeat(5000))
        .parse()
        .expect("an entity")
}

fn list() -> Entity {
    "id:list".parse().expect("an entity")
}

fn scan(the: Term<Relation>, of: Term<Entity>, is: Term<Any>, cardinality: Cardinality) -> Premise {
    Premise::Assert(Proposition::Attribute(Box::new(AttributeQuery::new(
        the,
        of,
        is,
        Term::blank(),
        Some(cardinality),
    ))))
}

/// `(?this the ?is)`, every value.
fn read(the: Relation, is: &str) -> Premise {
    scan(
        Term::from(the),
        Term::var("this"),
        Term::var(is),
        Cardinality::Many,
    )
}

/// `(?this the (max ?is))`, the greatest value of each entity.
fn greatest(the: Relation, is: &str) -> Result<Premise> {
    let field = AttributeDescriptor::new(the, "", Cardinality::Many, Some(Type::UnsignedInt));
    let field = ConceptFieldDescriptor::required(field).picking(Selective::Max)?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("is".into(), Term::var(is));
    let predicate = ConceptDescriptor::try_from(vec![("is".to_string(), field)])?;
    Ok(Premise::Assert(Proposition::Concept(ConceptQuery {
        predicate,
        terms,
    })))
}

/// `(?this pair {key ?value})`, the entries of the collection `pair`.
fn entries(key: Term<Any>) -> Premise {
    let predicate = ConceptDescriptor::of_attribute(&ConceptFieldDescriptor::required(
        AttributeDescriptor::over(
            The::collection(
                Symbol::try_from("pair".to_string()).expect("a domain"),
                Keyed::Dictionary,
            ),
            "",
            Cardinality::Many,
            None,
        ),
    ));
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert(ConceptDescriptor::VALUE.into(), Term::var("value"));
    terms.insert(The::key_operand(ConceptDescriptor::VALUE), key);
    Premise::Assert(Proposition::Concept(ConceptQuery { predicate, terms }))
}

/// `thing/name` of each entity whose name begins as every one does.
fn named() -> Premise {
    scan(
        Term::from(the!("thing/name")),
        Term::var("this"),
        Term::<Any>::typed_var(
            "name",
            Kind::from(Type::String)
                .with_prefix("name ")
                .expect("a text takes a prefix"),
        ),
        Cardinality::Many,
    )
}

/// The relations of the domain `pair`, of each entity.
fn paired() -> Premise {
    scan(
        Term::<Relation>::var("pair").with_kind(
            Kind::from(Type::Symbol)
                .with_prefix("pair/")
                .expect("a relation takes a prefix"),
        ),
        Term::var("this"),
        Term::var("value"),
        Cardinality::Many,
    )
}

/// A rule deriving `thing/derived` of the first half of the entities. The
/// other half holds it as written, and what is written is gathered first,
/// so the relation is not in the entities' order.
fn deriving(cardinality: Cardinality) -> Result<RuleRegistry> {
    let mut rules = RuleRegistry::new();
    rules.register(DeductiveRule::new(
        ConceptDescriptor::try_from(vec![(
            "value",
            AttributeDescriptor::new(the!("thing/derived"), "", cardinality, None),
        )])?,
        vec![reading(
            the!("early/seed"),
            Term::<Entity>::var("this"),
            Term::var("value"),
            Some(Cardinality::Many),
        )],
    )?)?;
    Ok(rules)
}

type Operator = Peer<VolatileSpace, Session>;

/// A branch of [`THINGS`] things whose facts are in no order but their
/// entities': each value of `thing/back`, `thing/name` and `thing/near` runs
/// the other way, and what `flag/a` and `thing/derived` hold is of the later half.
async fn things() -> Result<(Branch, Operator)> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut transaction = branch.transaction();
    for at in 0..THINGS {
        let this = thing(at);
        let back = THINGS - at;
        let (half, flag) = if at < THINGS / 2 {
            (the!("early/seed"), the!("flag/b"))
        } else {
            (the!("thing/derived"), the!("flag/a"))
        };
        transaction = transaction
            .assert(half.of(this.clone()).is(at as u64))
            .assert(flag.of(this.clone()).is(true))
            .assert(the!("thing/plain").of(this.clone()).is(at as u64))
            .assert(
                the!("thing/near")
                    .of(this.clone())
                    .is(7.0 + back as f64 / 1000.0),
            )
            .assert(the!("thing/twice").of(this.clone()).is(1u64))
            .assert(the!("thing/twice").of(this.clone()).is(2u64))
            .assert(the!("thing/back").of(this.clone()).is(thing(back)))
            .assert(
                the!("thing/name")
                    .of(this.clone())
                    .is(format!("name {back:03}")),
            )
            .assert(the!("list/item").of(list()).is(long(at)))
            .assert(the!("long/plain").of(long(at)).is(at as u64))
            .assert(the!("pair/a").of(this.clone()).is(at as u64))
            .assert(the!("pair/b").of(this.clone()).is(back as u64))
            .assert(the!("pair-of/a").of(this.clone()).is(back as u64))
            .assert(
                the!("ring/next")
                    .of(this.clone())
                    .is(thing((at + 17) % THINGS)),
            );
        if at >= THINGS / 2 {
            transaction = transaction
                .assert(the!("ring/to").of(thing(0)).is(this.clone()))
                .assert(the!("ring/to").of(this.clone()).is(this));
        }
    }
    transaction.commit().publish().perform(&operator).await?;
    Ok((branch, operator))
}

/// The rows `premises` answer for `seed`, having said that they merge on
/// the entity.
async fn merged(premises: Vec<Premise>, rules: RuleRegistry, seed: Match) -> Result<Vec<Match>> {
    let (branch, operator) = things().await?;
    let source = TestEnv::new(&branch, &operator, rules);
    let plan = Planner::from(premises).plan(&seed.environment())?;
    assert_eq!(plan.merge_variable().as_deref(), Some("this"));
    assert!(plan.scans_balanced_for(&seed, &source).await?);
    Ok(Selection::try_vec(plan.evaluate(seed.seed(), &source)).await?)
}

/// `rows` answer each of `things`, `times` over.
fn assert_answers(rows: &[Match], things: impl Iterator<Item = usize>, times: usize) {
    let mut told: Vec<String> = rows
        .iter()
        .map(|row| match row.value_of("this") {
            Some(Value::Entity(this)) => this.to_string(),
            other => format!("{other:?}"),
        })
        .collect();
    told.sort();
    let mut expected: Vec<String> = things
        .flat_map(|at| vec![thing(at).to_string(); times])
        .collect();
    expected.sort();
    assert_eq!(told, expected);
}

/// Each kind of read a merge takes, whether it answers in the order of the
/// variable it is merged on, and that the merge sorts those that do not
/// and no other.
#[dialog_common::test]
async fn it_sorts_the_reads_that_answer_out_of_order_and_no_other() -> Result<()> {
    let (branch, operator) = things().await?;
    let this = || Term::<Entity>::var("this");
    let on = |value: Value| -> Result<Match> {
        let mut seed = Match::new();
        seed.bind(&Term::var("on"), value)?;
        Ok(seed)
    };
    let named_by =
        |the: Relation, on: Term<Any>| scan(Term::from(the), this(), on, Cardinality::Many);
    let table: Vec<(&str, Premise, Match, &str, bool)> = vec![
        (
            "a relation",
            read(the!("thing/plain"), "is"),
            Match::new(),
            "this",
            true,
        ),
        (
            "a relation of one value",
            scan(
                Term::from(the!("thing/plain")),
                this(),
                Term::var("is"),
                Cardinality::One,
            ),
            Match::new(),
            "this",
            true,
        ),
        (
            "a relation, its value written out",
            named_by(the!("flag/a"), Term::Constant(Value::Boolean(true))),
            Match::new(),
            "this",
            true,
        ),
        (
            "a relation, its value bound",
            named_by(the!("flag/a"), Term::var("on")),
            on(Value::Boolean(true))?,
            "this",
            true,
        ),
        (
            "every relation of one entity",
            scan(
                Term::var("the"),
                Term::from(thing(1)),
                Term::var("is"),
                Cardinality::Many,
            ),
            Match::new(),
            "the",
            true,
        ),
        (
            "an attribute concept",
            reading(the!("thing/plain"), this(), Term::var("is"), None),
            Match::new(),
            "this",
            true,
        ),
        (
            "an attribute concept that rules derive",
            reading(the!("thing/derived"), this(), Term::var("is"), None),
            Match::new(),
            "this",
            true,
        ),
        (
            "a collection's entry at a key written out",
            entries(Term::Constant(Value::String("a".into()))),
            Match::new(),
            "this",
            true,
        ),
        (
            "a collection's entries",
            entries(Term::var("key")),
            Match::new(),
            "this",
            false,
        ),
        (
            "a relation that rules derive",
            read(the!("thing/derived"), "is"),
            Match::new(),
            "this",
            false,
        ),
        (
            "the values of one entity",
            scan(
                Term::from(the!("list/item")),
                Term::from(list()),
                Term::var("is"),
                Cardinality::Many,
            ),
            Match::new(),
            "is",
            false,
        ),
        (
            "the values of an entity left blank",
            scan(
                Term::from(the!("thing/back")),
                Term::blank(),
                Term::var("is"),
                Cardinality::Many,
            ),
            Match::new(),
            "is",
            false,
        ),
        (
            "a text by its beginning",
            named(),
            Match::new(),
            "this",
            false,
        ),
        (
            "the relations of a domain",
            paired(),
            Match::new(),
            "this",
            false,
        ),
        (
            "every relation, the value bound",
            scan(Term::var("the"), this(), Term::var("on"), Cardinality::Many),
            on(Value::Boolean(true))?,
            "this",
            false,
        ),
    ];
    for (read, premise, seed, variable, in_order) in table {
        let source = TestEnv::new(&branch, &operator, deriving(Cardinality::Many)?);
        let plan = Planner::from(vec![premise]).plan(&seed.environment())?;
        let sorts = match &plan.steps[..] {
            [Plan::Scan(_, scan)] => {
                assert_eq!(scan.sort_order().variable(), Some(variable), "{read}");
                scan.answers_unsorted(&source, variable, &seed).await?
            }
            [Plan::Concept(_, query)] => MergeInput::relation_unsorted(query, None),
            other => panic!("{read}: {other:?}"),
        };
        assert_eq!(sorts, !in_order, "{read}");
        let rows = Selection::try_vec(plan.evaluate(seed.seed(), &source)).await?;
        assert!(rows.len() > 5, "{read}: {}", rows.len());
        let keys: Vec<_> = rows.iter().map(|row| row.join_key(variable)).collect();
        assert_eq!(keys.is_sorted(), in_order, "{read}");
    }
    Ok(())
}

/// A relation that rules derive answers in the order it is gathered in.
#[dialog_common::test]
async fn it_merges_a_derived_relation() -> Result<()> {
    for cardinality in [Cardinality::Many, Cardinality::One] {
        let derived = scan(
            Term::from(the!("thing/derived")),
            Term::var("this"),
            Term::var("value"),
            cardinality,
        );
        let rows = merged(
            vec![derived, read(the!("thing/plain"), "plain")],
            deriving(cardinality)?,
            Match::new(),
        )
        .await?;
        assert_answers(&rows, 0..THINGS, 1);
    }
    Ok(())
}

/// The greatest of a relation, stored or derived, is merged beside more
/// entities than the loop looks up in one group, whichever premise is written
/// first, and looked up beside fewer, or where there are many claims of each:
/// a merge would read every claim there is to pick from for them.
#[dialog_common::test]
async fn it_merges_the_greatest_beside_many_entities_and_looks_up_a_few() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let many = PROBE_LOOKAHEAD + 1;
    let mut transaction = branch.transaction();
    for at in 0..many {
        // The derived relation holds the greater value as written of one half,
        // and by the rule of the other.
        let (greater, lesser) = match at < many / 2 {
            true => (the!("early/seed"), the!("thing/derived")),
            false => (the!("thing/derived"), the!("early/seed")),
        };
        transaction = transaction
            .assert(the!("thing/many").of(thing(at)).is(at as u64))
            .assert(the!("thing/score").of(thing(at)).is(1u64))
            .assert(the!("thing/score").of(thing(at)).is(2 + at as u64))
            .assert(lesser.of(thing(at)).is(1u64))
            .assert(greater.of(thing(at)).is(2 + at as u64));
        for score in 0..=PICKED_BALANCE {
            let score = 2 + (at + many * score) as u64;
            transaction = transaction.assert(the!("thing/often").of(thing(at)).is(score));
        }
        if at > 0 {
            transaction = transaction.assert(the!("thing/few").of(thing(at)).is(at as u64));
        }
    }
    transaction.commit().publish().perform(&operator).await?;
    let source = TestEnv::new(&branch, &operator, deriving(Cardinality::Many)?);
    for (picked, weighed, most) in [
        (the!("thing/score"), true, 2),
        (the!("thing/derived"), true, 2),
        (the!("thing/often"), false, 2 + many * PICKED_BALANCE),
    ] {
        for (beside, merges, things) in [
            (the!("thing/many"), weighed, 0..many),
            (the!("thing/few"), false, 1..many),
        ] {
            for turned in [false, true] {
                let mut premises = vec![
                    read(beside.clone(), "at"),
                    greatest(picked.clone(), "most")?,
                ];
                if turned {
                    premises.reverse();
                }
                let seed = Match::new();
                let plan = Planner::from(premises).plan(&seed.environment())?;
                assert_eq!(plan.merge_variable().as_deref(), Some("this"));
                let chosen = plan.scans_balanced_for(&seed, &source).await?;
                assert_eq!(chosen, merges, "{picked} beside {beside}");
                let rows = Selection::try_vec(plan.evaluate(seed.seed(), &source)).await?;
                assert_answers(&rows, things.clone(), 1);
                for row in &rows {
                    let (Some(Value::UnsignedInt(at)), Some(Value::UnsignedInt(is))) =
                        (row.value_of("at"), row.value_of("most"))
                    else {
                        panic!("{row:?}");
                    };
                    assert_eq!(*is, at + most as u128, "{picked} beside {beside}");
                }
            }
        }
    }
    Ok(())
}

/// So does one read as an optional field: an entity whose value the merge
/// had passed read as one with none.
#[dialog_common::test]
async fn it_merges_an_optional_derived_relation() -> Result<()> {
    let derived = Premise::Assert(Proposition::OptionalAttribute(Box::new(
        OptionalAttributeQuery::new(
            Term::from(the!("thing/derived")),
            Term::var("this"),
            Term::var("value"),
            Term::blank(),
            Some(Cardinality::Many),
        ),
    )));
    let rows = merged(
        vec![read(the!("thing/plain"), "plain"), derived],
        deriving(Cardinality::Many)?,
        Match::new(),
    )
    .await?;
    assert_answers(&rows, 0..THINGS, 1);
    assert!(rows.iter().all(|row| row.value_of("value").is_some()));
    Ok(())
}

/// An optional field joined to a read out of order extends each entity that
/// holds it, wherever the entity comes, and is absent from each other one.
#[dialog_common::test]
async fn it_joins_an_optional_field_to_a_read_out_of_order() -> Result<()> {
    let flag = || {
        Premise::Assert(Proposition::OptionalAttribute(Box::new(
            OptionalAttributeQuery::new(
                Term::from(the!("flag/a")),
                Term::var("this"),
                Term::var("flag"),
                Term::blank(),
                Some(Cardinality::Many),
            ),
        )))
    };
    let plain = || read(the!("thing/plain"), "plain");
    for premises in [
        vec![entries(Term::var("key")), flag()],
        vec![entries(Term::var("key")), plain(), flag()],
        vec![flag(), plain(), entries(Term::var("key"))],
    ] {
        let rows = merged(premises, RuleRegistry::new(), Match::new()).await?;
        assert_answers(&rows, 0..THINGS, 2);
        let (held, lacked): (Vec<Match>, Vec<Match>) = rows
            .into_iter()
            .partition(|row| row.value_of("flag").is_some());
        assert_answers(&held, THINGS / 2..THINGS, 2);
        assert!(lacked.iter().all(|row| row.absent("flag")));
    }
    Ok(())
}

/// Rules on a cycle: `ring/to` of a thing is each one that its
/// `ring/next` leads to, which is all of them.
fn around() -> Result<RuleRegistry> {
    let to = || -> Result<ConceptDescriptor> {
        Ok(ConceptDescriptor::try_from(vec![(
            "value",
            AttributeDescriptor::new(the!("ring/to"), "", Cardinality::Many, None),
        )])?)
    };
    let of = |the: Relation, of: &str, is: &str| {
        let many = Some(Cardinality::Many);
        reading(the, Term::<Entity>::var(of), Term::var(is), many)
    };
    let mut rules = RuleRegistry::new();
    rules.register(DeductiveRule::new(
        to()?,
        vec![of(the!("ring/next"), "this", "value")],
    )?)?;
    rules.register(DeductiveRule::new(
        to()?,
        vec![
            of(the!("ring/to"), "this", "between"),
            of(the!("ring/next"), "between", "value"),
        ],
    )?)?;
    Ok(rules)
}

/// A relation on a cycle of rules is merged on its value, of one entity,
/// and on its entity, read as a fact and as an attribute concept.
#[dialog_common::test]
async fn it_merges_a_relation_on_a_cycle_of_rules() -> Result<()> {
    let to = |of: Term<Entity>, is: &str| {
        scan(
            Term::from(the!("ring/to")),
            of,
            Term::var(is),
            Cardinality::Many,
        )
    };
    let concept = reading(
        the!("ring/to"),
        Term::<Entity>::var("this"),
        Term::var("to"),
        Some(Cardinality::Many),
    );
    for (premise, times) in [
        (to(Term::from(thing(0)), "this"), 1),
        (to(Term::var("this"), "to"), THINGS),
        (concept, THINGS),
    ] {
        let rows = merged(
            vec![premise, read(the!("thing/plain"), "plain")],
            around()?,
            Match::new(),
        )
        .await?;
        assert_answers(&rows, 0..THINGS, times);
    }
    Ok(())
}

/// Three reads merge with one out of order wherever it stands among them,
/// and with two out of order.
#[dialog_common::test]
async fn it_merges_three_reads_in_every_order() -> Result<()> {
    let reads: [fn() -> Premise; 4] = [
        || read(the!("thing/plain"), "plain"),
        || read(the!("thing/back"), "back"),
        || entries(Term::var("key")),
        named,
    ];
    for (chosen, times) in [([0, 1, 2], 2), ([0, 1, 3], 1), ([0, 2, 3], 2)] {
        for [a, b, c] in [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ] {
            let premises = [a, b, c].map(|at| reads[chosen[at]]()).to_vec();
            let rows = merged(premises, RuleRegistry::new(), Match::new()).await?;
            assert_answers(&rows, 0..THINGS, times);
        }
    }
    Ok(())
}

/// Two reads that answer one binding once for each value a blank meets are
/// kept to one row of it (#1390), where one of them is out of order too: the
/// rows of an entity are to be together for that.
#[dialog_common::test]
async fn it_keeps_the_rows_of_blanks_to_one_where_it_is_out_of_order() -> Result<()> {
    let twice = || {
        scan(
            Term::from(the!("thing/twice")),
            Term::var("this"),
            Term::blank(),
            Cardinality::Many,
        )
    };
    let paired = || {
        scan(
            Term::<Relation>::blank().with_kind(
                Kind::from(Type::Symbol)
                    .with_prefix("pair/")
                    .expect("a relation takes a prefix"),
            ),
            Term::var("this"),
            Term::blank(),
            Cardinality::Many,
        )
    };
    for premises in [vec![twice(), paired()], vec![paired(), twice()]] {
        let rows = merged(premises, RuleRegistry::new(), Match::new()).await?;
        assert_answers(&rows, 0..THINGS, 1);
    }
    Ok(())
}

/// What a merge answers is out of order where an input is, and a rule whose
/// body it is derives its relation so. That relation is merged in turn, read
/// as a fact and as an attribute concept.
#[dialog_common::test]
async fn it_merges_what_a_merge_out_of_order_derives() -> Result<()> {
    let rules = || -> Result<RuleRegistry> {
        let mut rules = RuleRegistry::new();
        rules.register(DeductiveRule::new(
            ConceptDescriptor::try_from(vec![(
                "value",
                AttributeDescriptor::new(the!("thing/derived"), "", Cardinality::Many, None),
            )])?,
            vec![
                entries(Term::var("key")),
                read(the!("thing/plain"), "plain"),
            ],
        )?)?;
        Ok(rules)
    };
    let (branch, operator) = things().await?;
    let source = TestEnv::new(&branch, &operator, rules()?);
    let many = Some(Cardinality::Many);
    let derived = || read(the!("thing/derived"), "is");
    let concept = || {
        reading(
            the!("thing/derived"),
            Term::var("this"),
            Term::var("is"),
            many,
        )
    };
    for (premise, in_order) in [(derived(), false), (concept(), true)] {
        let plan = Planner::from(vec![premise]).plan(&Match::new().environment())?;
        let rows = Selection::try_vec(plan.evaluate(Match::new().seed(), &source)).await?;
        assert!(rows.len() > THINGS, "{}", rows.len());
        assert_eq!(rows.is_sorted_by_key(|row| row.join_key("this")), in_order);
    }
    // Both entries of each. What is written says one of them again.
    let expected: BTreeSet<(String, u64)> = (0..THINGS)
        .flat_map(|at| [at, THINGS - at].map(|is| (thing(at).to_string(), is as u64)))
        .collect();
    for premise in [derived(), concept()] {
        let premises = vec![premise, read(the!("thing/plain"), "plain")];
        let rows = merged(premises, rules()?, Match::new()).await?;
        let told: BTreeSet<(String, u64)> = rows
            .iter()
            .map(|row| match (row.value_of("this"), row.value_of("is")) {
                (Some(Value::Entity(this)), Some(Value::UnsignedInt(is))) => {
                    (this.to_string(), *is as u64)
                }
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(told, expected);
    }
    Ok(())
}

/// `(_ :thing/back ?this)` walks the entities it does not name.
#[dialog_common::test]
async fn it_merges_a_read_of_a_blank_entity() -> Result<()> {
    let back = scan(
        Term::from(the!("thing/back")),
        Term::blank(),
        Term::var("this"),
        Cardinality::Many,
    );
    let rows = merged(
        vec![back, read(the!("thing/plain"), "plain")],
        RuleRegistry::new(),
        Match::new(),
    )
    .await?;
    assert_answers(&rows, 1..THINGS, 1);
    Ok(())
}

/// A text of a known beginning is read in the order of the texts.
#[dialog_common::test]
async fn it_merges_a_read_of_a_text_by_its_beginning() -> Result<()> {
    let name = named();
    let rows = merged(
        vec![name, read(the!("thing/plain"), "plain")],
        RuleRegistry::new(),
        Match::new(),
    )
    .await?;
    assert_answers(&rows, 0..THINGS, 1);
    Ok(())
}

/// The attributes of a domain are read one after the other.
#[dialog_common::test]
async fn it_merges_a_read_of_a_domain() -> Result<()> {
    let pair = paired();
    let rows = merged(
        vec![pair, read(the!("thing/plain"), "plain")],
        RuleRegistry::new(),
        Match::new(),
    )
    .await?;
    assert_answers(&rows, 0..THINGS, 2);
    Ok(())
}

/// A value that the row binds is read in the order of the attributes that
/// hold it, where the terms as written name the entity first.
#[dialog_common::test]
async fn it_merges_a_read_of_a_value_that_the_row_binds() -> Result<()> {
    let flag = scan(
        Term::var("flag"),
        Term::var("this"),
        Term::var("on"),
        Cardinality::Many,
    );
    let mut seed = Match::new();
    seed.bind(&Term::var("on"), Value::Boolean(true))?;
    let rows = merged(
        vec![flag, read(the!("thing/plain"), "plain")],
        RuleRegistry::new(),
        seed,
    )
    .await?;
    assert_answers(&rows, 0..THINGS, 1);
    Ok(())
}

/// A number that the row binds names a range of the stored numbers, which
/// is read in their order (#1071, #1320): merged with a read in the order of
/// the entity, and with one that is not.
#[dialog_common::test]
async fn it_merges_a_range_of_numbers_with_reads_out_of_order() -> Result<()> {
    let near = |cardinality| {
        scan(
            Term::from(the!("thing/near")),
            Term::var("this"),
            Term::<Any>::typed_var("number", Kind::from(Type::UnsignedInt)),
            cardinality,
        )
    };
    let plain = || read(the!("thing/plain"), "plain");
    let derived = || read(the!("thing/derived"), "derived");
    for (cardinality, others, derives) in [
        (Cardinality::Many, vec![plain()], false),
        (Cardinality::One, vec![plain()], false),
        (Cardinality::Many, vec![derived(), plain()], true),
        (Cardinality::One, vec![derived()], true),
    ] {
        let mut seed = Match::new();
        seed.bind(&Term::var("number"), Value::UnsignedInt(7))?;
        let Premise::Assert(Proposition::Attribute(ranged)) = near(cardinality) else {
            panic!("a read of an attribute");
        };
        assert!(ranged.pinned_by(&seed));
        let rows = merged(
            [others, vec![near(cardinality)]].concat(),
            deriving(Cardinality::Many)?,
            seed,
        )
        .await?;
        assert_answers(&rows, 0..THINGS, 1);
        assert!(
            rows.iter()
                .all(|row| row.value_of("derived").is_some() == derives)
        );
    }
    Ok(())
}

/// Two reads of one entity each merge on their value. Numbers are joined by
/// what they are, whatever type each is stored as or read through, the first
/// read or the second as the float, and one value held of each or several.
#[dialog_common::test]
async fn it_merges_on_a_number_stored_as_several_types() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    // Every third number is in both. Each relation holds enough of them that a
    // merge is chosen, stored as integers, naturals and floats in turn.
    let mut transaction = branch.transaction();
    for number in 0..600i32 {
        let (whole, float) = (the!("many/whole").of(thing(0)), the!("many/float"));
        transaction = match number % 2 {
            0 => transaction.assert(whole.is(i64::from(-number))),
            _ => transaction.assert(whole.is(u64::from(number.unsigned_abs()))),
        };
        let signed = match number % 2 {
            0 => -number,
            _ => number,
        };
        transaction = match (number % 3, number % 5) {
            (0, 0) => transaction.assert(float.of(thing(1)).is(i64::from(signed))),
            (0, _) => transaction.assert(float.of(thing(1)).is(f64::from(signed))),
            _ => transaction.assert(float.of(thing(1)).is(f64::from(signed) + 0.5)),
        };
    }
    transaction = transaction
        .assert(the!("one/whole").of(thing(0)).is(3i64))
        .assert(the!("one/float").of(thing(1)).is(3.0));
    transaction.commit().publish().perform(&operator).await?;
    let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

    let of = |the: Relation, at: usize, kind: Option<Type>, cardinality| {
        let is = match kind {
            Some(kind) => Term::<Any>::typed_var("number", Kind::from(kind)),
            None => Term::var("number"),
        };
        scan(Term::from(the), Term::from(thing(at)), is, cardinality)
    };
    let typed = (Some(Type::SignedInt), Some(Type::Float));
    let (many, one) = (Cardinality::Many, Cardinality::One);
    for (whole, float, (as_whole, as_float), cardinality, expected) in [
        (the!("many/whole"), the!("many/float"), typed, many, 200),
        (
            the!("many/whole"),
            the!("many/float"),
            (None, None),
            many,
            200,
        ),
        (the!("one/whole"), the!("one/float"), typed, one, 1),
        (the!("one/whole"), the!("one/float"), (None, None), one, 1),
    ] {
        let whole = of(whole, 0, as_whole, cardinality);
        let float = of(float, 1, as_float, cardinality);
        for premises in [vec![whole.clone(), float.clone()], vec![float, whole]] {
            let plan = Planner::from(premises.clone()).plan(&Match::new().environment())?;
            assert_eq!(plan.merge_variable().as_deref(), Some("number"));
            assert!(plan.scans_balanced_for(&Match::new(), &source).await?);
            let rows = plan.evaluate(Match::new().seed(), &source);
            let rows = Selection::try_vec(rows).await?;
            assert_eq!(rows.len(), expected, "{premises:?}: {rows:?}");
        }
    }
    Ok(())
}

/// The entries of a keyed collection are read key by key.
#[dialog_common::test]
async fn it_merges_a_read_of_every_entry_of_a_collection() -> Result<()> {
    let entries = entries(Term::var("key"));
    let plain = reading(
        the!("thing/plain"),
        Term::<Entity>::var("this"),
        Term::var("plain"),
        Some(Cardinality::Many),
    );
    let rows = merged(vec![entries, plain], RuleRegistry::new(), Match::new()).await?;
    assert_answers(&rows, 0..THINGS, 2);
    Ok(())
}

/// Values too long for a key are stored under their beginning and a hash,
/// so those that begin alike are read in the order of the hashes.
#[dialog_common::test]
async fn it_merges_a_read_joined_on_a_long_value() -> Result<()> {
    let items = scan(
        Term::from(the!("list/item")),
        Term::from(list()),
        Term::var("this"),
        Cardinality::Many,
    );
    let rows = merged(
        vec![items, read(the!("long/plain"), "plain")],
        RuleRegistry::new(),
        Match::new(),
    )
    .await?;
    assert_eq!(rows.len(), THINGS);
    Ok(())
}

/// Pending once, and asked again at once.
async fn yield_now() {
    let mut yielded = false;
    poll_fn(|context| {
        if yielded {
            return Poll::Ready(());
        }
        yielded = true;
        context.waker().wake_by_ref();
        Poll::Pending
    })
    .await
}

/// Rows binding `this` to each of `things`, each of them waited for
/// `waits` times, as a read of a remote is, and counted when it is read.
fn waited(
    things: Vec<usize>,
    waits: usize,
    read: Arc<AtomicUsize>,
) -> Pin<Box<dyn Selection + 'static>> {
    Box::pin(crate::try_stream! {
        for at in things {
            for _ in 0..waits {
                yield_now().await;
            }
            let mut row = Match::new();
            row.bind(&Term::var("this"), Value::Entity(thing(at)))?;
            read.fetch_add(1, Ordering::Relaxed);
            yield row;
        }
    })
}

/// The input that is sorted is read whole, whichever of the two ends first.
/// The other loses nothing of what it answered meanwhile, reads on while the
/// sorted one waits, and reads nothing where that one never does.
#[dialog_common::test]
async fn it_reads_an_input_whole_while_the_others_read_on() -> Result<()> {
    for (waits, other_waits, meanwhile) in [(1, 3, 2..10), (3, 1, 10..11), (0, 1, 0..1)] {
        let read = Arc::new(AtomicUsize::new(0));
        let inputs = vec![
            waited((0..10).rev().collect(), waits, Arc::default()),
            waited((0..10).collect(), other_waits, read.clone()),
        ];
        let mut inputs = sorted_on(inputs, &[true, false], "this", &Descent::default()).await?;
        let case = format!("{waits} and {other_waits}");
        assert!(meanwhile.contains(&read.load(Ordering::Relaxed)), "{case}");
        let other = Selection::try_vec(inputs.pop().expect("the other")).await?;
        let sorted = Selection::try_vec(inputs.pop().expect("the sorted")).await?;
        assert_answers(&other, 0..10, 1);
        assert_answers(&sorted, 0..10, 1);
        assert!(
            sorted.is_sorted_by_key(|row| row.join_key("this")),
            "{case}"
        );
    }
    Ok(())
}

/// What is asked of the inputs is asked while each reads its first row, so
/// over a cold replica it is no round trip of its own (#1432). An input that
/// takes longer is not waited for, one that is read reads no farther, and
/// none loses what it answered meanwhile.
#[dialog_common::test]
async fn it_asks_while_the_inputs_read_their_first_rows() -> Result<()> {
    let (soon, late) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let inputs = vec![
        waited((0..10).collect(), 1, soon.clone()),
        waited((0..10).collect(), 9, late.clone()),
    ];
    let asked = async {
        for _ in 0..4 {
            yield_now().await;
        }
        soon.load(Ordering::Relaxed)
    };
    let (read, inputs) = asked_beside(asked, inputs).await;
    assert_eq!(read, 1, "the first row alone, by when the answer came");
    assert_eq!(late.load(Ordering::Relaxed), 0);
    for input in inputs {
        assert_answers(&Selection::try_vec(input).await?, 0..10, 1);
    }
    Ok(())
}
