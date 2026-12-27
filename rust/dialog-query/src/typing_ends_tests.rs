//! Typing a rule ends for every rule (#1813), pinned as tests.
//!
//! Variables tied by `=` share their types, and a comparison with a
//! constant bounds a variable. Two bounds that are numbers of different
//! types once met in no bound, so a tied variable kept its own, differed
//! from what the tie said of it, and was typed again without end. They meet
//! by value now. Bounds that leave no value are of a rule or a query as any
//! other, which answers nothing.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::attribute::query::AttributeQuery;
use crate::attribute::{AttributeStatement, Relation};
use crate::constraint::{AtLeast, AtMost, Equality, GreaterThan, LessThan};
use crate::corpus::CorpusRelation;
use crate::query::Application as _;
use crate::query::Output as _;
use crate::query::PremiseQuery;
use crate::rule::DeductiveRuleDescriptor;
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::type_system::{Primitive, Type as Kind};
use crate::types::Any;
use crate::{Cardinality, ConceptQuery, DeductiveRule, Entity, Match, Parameters, Premise, Term};
use crate::{Constraint, Proposition, TypeError, Value};
use dialog_common::ConditionalSend;
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use serde_json::{Value as Json, json};
use std::cmp::Ordering;
use std::collections::BTreeSet;

/// What `work` gives, which has a minute to give it: typing that does not
/// end is told as that. A browser has no thread to wait on, so there the
/// runner's own limit tells it.
fn ends<T: ConditionalSend + 'static>(
    what: &str,
    work: impl FnOnce() -> T + ConditionalSend + 'static,
) -> T {
    #[cfg(not(target_arch = "wasm32"))]
    {
        use std::sync::mpsc::channel;
        use std::thread::spawn;
        use std::time::Duration;
        let (sender, receiver) = channel();
        spawn(move || sender.send(work()));
        receiver
            .recv_timeout(Duration::from_secs(60))
            .unwrap_or_else(|error| panic!("{what}: {error}"))
    }
    #[cfg(target_arch = "wasm32")]
    {
        let _ = what;
        work()
    }
}

fn compile(rule: Json) -> Result<DeductiveRule, TypeError> {
    let what = rule.to_string();
    ends(&what, move || {
        serde_json::from_value::<DeductiveRuleDescriptor>(rule)
            .expect("a descriptor")
            .compile()
    })
}

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// A read of `the` of `?this` as `?name`, a number of type `kind`.
fn read(the: &str, name: &str, kind: &str) -> Json {
    json!({
        "assert": { "with": { "value": { "the": the, "as": kind } } },
        "where": { "this": var("this"), "value": var(name) }
    })
}

fn tie(this: &str, is: &str) -> Json {
    json!({ "assert": "==", "where": { "this": var(this), "is": var(is) } })
}

fn compared(name: &str, word: &str, with: Json) -> Json {
    json!({ "assert": word, "where": { "of": var(name), "with": with } })
}

/// The rule concluding `t/kept` of `?this` with `?a` where `when` holds.
fn rule(mut when: Vec<Json>) -> Json {
    when.push(tie("a", "kept"));
    json!({ "deduce": { "with": { "kept": { "the": "t/kept" } } }, "when": when })
}

/// A query of premises no number is within the bounds of answers nothing: its
/// bounds may be what a user typed.
#[dialog_common::test]
async fn it_answers_nothing_to_a_query_no_number_meets() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let size: Relation = "t/b".parse::<CorpusRelation>()?.into();
    branch
        .transaction()
        .assert(AttributeStatement {
            the: size.clone(),
            of: Entity::new()?,
            is: Value::UnsignedInt(3),
            cardinality: Some(Cardinality::One),
        })
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let source = TestEnv::new(&branch, &operator, RuleRegistry::new());
    for (bound, answers) in [(-4, 0), (3, 1)] {
        let premises: Vec<Premise> = vec![
            AttributeQuery::new(
                Term::from(size.clone()),
                Term::<Entity>::var("this"),
                Term::var("b"),
                Term::blank(),
                Some(Cardinality::One),
            )
            .into(),
            Premise::Assert(Proposition::Constraint(Constraint::Equality(
                Equality::new(Term::<Any>::var("a"), Term::<Any>::var("b")),
            ))),
            Term::<Any>::var("a").less_than(Term::constant(4u64)),
            Term::<Any>::var("b").at_most(Term::constant(bound as i64)),
        ];
        let query = ends("a query", move || {
            PremiseQuery::new(premises, ["this", "a"])
        })?;
        let rows = query
            .evaluate(Match::new().seed(), &source)
            .try_vec()
            .await?;
        assert_eq!(rows.len(), answers, "at most {bound}");
    }
    Ok(())
}

/// A generator of bodies, the same ones in every run.
struct Draw(u64);

impl Draw {
    fn below(&mut self, count: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % count as u64) as usize
    }

    fn of<'a, T>(&mut self, list: &'a [T]) -> &'a T {
        &list[self.below(list.len())]
    }

    fn shuffle<T>(&mut self, list: &mut [T]) {
        for at in (1..list.len()).rev() {
            list.swap(at, self.below(at + 1));
        }
    }
}

const NAMES: [&str; 3] = ["a", "b", "c"];
const KINDS: [&str; 4] = ["natural:", "integer:", "float:", "decimal:"];
const WORDS: [&str; 4] = ["<", "<=", ">", ">="];

/// Three numbers read as a type each, ties among them, and bounds.
#[derive(Clone, Debug)]
struct Body {
    kinds: [&'static str; 3],
    ties: Vec<(usize, usize)>,
    bounds: Vec<(usize, &'static str, Value)>,
}

fn literals() -> Vec<Value> {
    vec![
        Value::UnsignedInt(0),
        Value::UnsignedInt(3),
        Value::UnsignedInt(4),
        Value::SignedInt(-4),
        Value::SignedInt(-1),
        Value::SignedInt(3),
        Value::Float(-0.5),
        Value::Float(2.5),
        Value::Float(4.0),
    ]
}

fn spelled(value: &Value) -> Json {
    match value {
        Value::UnsignedInt(number) => json!({ "natural:": *number as u64 }),
        Value::SignedInt(number) => json!({ "integer:": *number as i64 }),
        Value::Float(number) => json!({ "float:": number }),
        other => panic!("no literal here is {other:?}"),
    }
}

fn holds(value: &Value, word: &str, literal: &Value) -> bool {
    match word {
        "<" => LessThan::holds(value, false, literal, true),
        "<=" => AtMost::holds(value, false, literal, true),
        ">" => GreaterThan::holds(value, false, literal, true),
        _ => AtLeast::holds(value, false, literal, true),
    }
}

impl Body {
    fn draw(draw: &mut Draw) -> Self {
        let literals = literals();
        let ties = (0..1 + draw.below(3))
            .map(|_| (draw.below(3), draw.below(3)))
            .filter(|(a, b)| a != b)
            .collect();
        let bounds = (0..1 + draw.below(4))
            .map(|_| (draw.below(3), *draw.of(&WORDS), draw.of(&literals).clone()))
            .collect();
        Body {
            kinds: [*draw.of(&KINDS), *draw.of(&KINDS), *draw.of(&KINDS)],
            ties,
            bounds,
        }
    }

    fn premises(&self) -> Vec<Json> {
        let reads = (0..3).map(|at| read(&format!("t/{}", NAMES[at]), NAMES[at], self.kinds[at]));
        let ties = self.ties.iter().map(|(a, b)| tie(NAMES[*a], NAMES[*b]));
        let bounds = self
            .bounds
            .iter()
            .map(|(at, word, literal)| compared(NAMES[*at], word, spelled(literal)));
        reads.chain(ties).chain(bounds).collect()
    }

    /// Whether three values, each as its type reads it, pass every tie and
    /// bound.
    fn passes(&self, values: [&Value; 3]) -> bool {
        self.ties
            .iter()
            .all(|(a, b)| values[*a].cmp_number(values[*b]) == Some(Ordering::Equal))
            && self
                .bounds
                .iter()
                .all(|(at, word, literal)| holds(values[*at], word, literal))
    }
}

/// Bodies of ties and bounds over every pair of number types: typing each
/// ends, it is one rule in every order of its premises, and it concludes what
/// its premises, read one by one, say: nothing where no number is within its
/// bounds.
#[dialog_common::test]
async fn it_types_every_body_of_ties_and_bounds() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let stored = [
        Value::UnsignedInt(0),
        Value::UnsignedInt(3),
        Value::UnsignedInt(4),
        Value::UnsignedInt(9),
        Value::SignedInt(-1),
        Value::SignedInt(-4),
        Value::SignedInt(-7),
        Value::Float(2.5),
        Value::Float(-0.5),
    ];
    let mut draw = Draw(0x1813);
    let mut transaction = branch.transaction();
    // Rows of one number three times, which ties hold of, and of any three.
    for at in 0..60 {
        let of = Entity::new()?;
        for name in NAMES {
            let is = match at % 3 {
                0 => draw.of(&stored),
                _ => &stored[at % stored.len()],
            };
            transaction = transaction.assert(AttributeStatement {
                the: Relation::from(format!("t/{name}").parse::<CorpusRelation>()?),
                of: of.clone(),
                is: is.clone(),
                cardinality: Some(Cardinality::One),
            });
        }
    }
    transaction.commit().publish().perform(&operator).await?;

    // What each type reads of each entity, by a read alone.
    let plain = TestEnv::new(&branch, &operator, RuleRegistry::new());
    let mut reads = Vec::new();
    for name in NAMES {
        let mut of_kinds = Vec::new();
        for kind in KINDS {
            of_kinds.push(rows(&plain, &format!("t/{name}"), Some(kind)).await?);
        }
        reads.push(of_kinds);
    }

    let mut concluded = 0;
    for _ in 0..600 {
        let body = Body::draw(&mut draw);
        let mut premises = body.premises();
        let compiled = compile(rule(premises.clone()))?;
        draw.shuffle(&mut premises);
        let shuffled = compile(rule(premises))?;
        assert_eq!(compiled.this(), shuffled.this(), "{body:?}: one rule");

        let of_kind = |at: usize| {
            let kind = KINDS.iter().position(|kind| *kind == body.kinds[at]);
            &reads[at][kind.expect("a kind")]
        };
        let mut expected = BTreeSet::new();
        for (of, a) in of_kind(0) {
            for (_, b) in of_kind(1).iter().filter(|(other, _)| other == of) {
                for (_, c) in of_kind(2).iter().filter(|(other, _)| other == of) {
                    if body.passes([a, b, c]) {
                        expected.insert(of.clone());
                    }
                }
            }
        }
        let mut registry = RuleRegistry::new();
        registry.register(compiled)?;
        let source = TestEnv::new(&branch, &operator, registry);
        let answered: BTreeSet<Entity> = rows(&source, "t/kept", None)
            .await?
            .into_iter()
            .map(|(of, _)| of)
            .collect();
        assert_eq!(answered, expected, "{body:?}");
        concluded += answered.len();
    }
    assert!(concluded > 100, "{concluded} rows concluded");
    Ok(())
}

/// The same ties and bounds with arithmetic among them, and with quotients as
/// the notation writes them, each number read through a variable that takes
/// its type and gives it none. A formula types its operands and its result in
/// the rounds the ties do. Typing each body ends, with one verdict in every
/// order of its premises.
#[dialog_common::test]
fn it_types_every_body_of_arithmetic_ties_and_bounds() -> anyhow::Result<()> {
    let read_as_float = Kind::from(Primitive::FRACTIONAL);
    let spelling = serde_json::to_value(&read_as_float)?;
    assert_eq!(
        serde_json::from_value::<Kind>(spelling.clone())?,
        read_as_float
    );
    let fraction = |name: &str| json!({ "?": { "name": name, "type": spelling.clone() } });

    let mut draw = Draw(0x1729);
    let (mut accepted, mut refused) = (0, 0);
    for _ in 0..1500 {
        let body = Body::draw(&mut draw);
        let mut premises = body.premises();
        for at in 0..1 + draw.below(2) {
            // An operand is a number read, a result, or a constant.
            let names = ["a", "b", "c", "made0"];
            let operand = |draw: &mut Draw| match draw.below(5) {
                0 => spelled(draw.of(&literals())),
                _ => var(names[draw.below(3 + at)]),
            };
            let (of, with) = (operand(&mut draw), operand(&mut draw));
            let made = format!("made{at}");
            let formula = |word: &str, second: &str, of: Json, with: Json| json!({ "assert": word, "where": { "of": of, second: with, "is": var(&made) } });
            match draw.below(4) {
                0 => premises.push(formula("math/sum", "with", of, with)),
                1 => premises.push(formula("math/difference", "subtract", of, with)),
                2 => premises.push(formula("math/product", "times", of, with)),
                _ => {
                    for (side, is) in [("of", of), ("by", with)] {
                        let name = format!("{side}{at}");
                        premises.push(json!({
                            "assert": "==",
                            "where": { "this": fraction(&name), "is": is }
                        }));
                    }
                    let (of, by) = (format!("of{at}"), format!("by{at}"));
                    premises.push(formula("math/quotient", "by", var(&of), var(&by)));
                }
            }
            if draw.below(2) == 0 {
                premises.push(tie(&made, NAMES[draw.below(3)]));
            }
            if draw.below(2) == 0 {
                let bound = spelled(draw.of(&literals()));
                premises.push(compared(&made, draw.of(&WORDS), bound));
            }
        }
        let first = compile(rule(premises.clone()));
        let written = json!(premises);
        draw.shuffle(&mut premises);
        match (first, compile(rule(premises))) {
            (Ok(first), Ok(second)) => {
                assert_eq!(first.this(), second.this(), "{written}: one rule");
                accepted += 1;
            }
            (Err(_), Err(_)) => refused += 1,
            (first, second) => panic!(
                "{written}: one verdict, not {:?} and {:?}",
                first.map(|rule| rule.this()),
                second.map(|rule| rule.this())
            ),
        }
    }
    assert!(
        accepted > 300 && refused > 100,
        "{accepted} accepted, {refused} refused"
    );
    Ok(())
}

/// A quotient of `math` that makes a decimal is refused, also where the
/// variable it makes is bounded by numbers of three types. Such a rule once
/// compiled, as its typing stopped before the decimal reached the quotient.
#[dialog_common::test]
fn it_refuses_machine_arithmetic_of_a_decimal_among_bounds_of_other_types() {
    let when = vec![
        read("t/a", "a", "integer:"),
        read("t/c", "c", "decimal:2"),
        tie("c", "b"),
        tie("a", "b"),
        json!({
            "assert": "math/quotient",
            "where": {
                "of": spelled(&Value::Float(4.0)),
                "by": spelled(&Value::UnsignedInt(0)),
                "is": var("b")
            }
        }),
        compared("a", ">", spelled(&Value::UnsignedInt(0))),
        compared("a", ">", spelled(&Value::SignedInt(-4))),
        compared("b", ">", spelled(&Value::Float(4.0))),
    ];
    let refused = compile(rule(when)).map(|rule| rule.this());
    assert!(
        matches!(&refused, Err(TypeError::TypeInference { reason })
            if reason.contains("math/quotient uses machine arithmetic")),
        "{refused:?}"
    );
}

/// What `the` holds, read as `kind`, by entity.
async fn rows(
    source: &TestEnv<'_>,
    the: &str,
    kind: Option<&str>,
) -> anyhow::Result<Vec<(Entity, Value)>> {
    let mut field = json!({ "the": the });
    if let Some(kind) = kind {
        field["as"] = kind.into();
    }
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("is".into(), Term::var("is"));
    let rows = ConceptQuery {
        terms,
        predicate: serde_json::from_value(json!({ "with": { "is": field } }))?,
    }
    .evaluate(Match::new().seed(), source)
    .try_vec()
    .await?;
    rows.iter()
        .map(|row| {
            let of = Entity::try_from(row.lookup(&Term::var("this"))?.content()?)?;
            Ok((of, row.lookup(&Term::var("is"))?.content()?))
        })
        .collect()
}
