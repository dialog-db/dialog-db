//! The rules of a cycle conclude a relation under one type. A read finds
//! the rules of its own type, but the rules of a cycle are evaluated
//! together, one table a relation, so a cycle concluding one relation under
//! two types would drop one type's rules from the cycle, or miss a cycle
//! through them. Integer and float are two types here. What a rule of the
//! cycle reads the relation under is not one of its types: it reads the
//! rows of the table that its type admits (`read_otherwise`).
//!
//! A commit causing that shape is refused, `RuleError::TypedRecursion`,
//! and writes nothing; one already there refuses no commit (`caused`). A
//! peer's rule in that shape arrives already written: it is set aside
//! (`QuarantineReason::TypedRecursion`) and reported under
//! `dialog.rule/quarantined` and `dialog.rule/error`, the same one in
//! every order of arrival, while every other rule and fact answers. A
//! relation off any cycle takes any number of types, and so does a read
//! of a cycle's relation from outside it.
//!
//! Each case runs on the volatile and the filesystem providers, and with
//! every rule spelled three ways (as written, its premises reversed, its
//! variables renamed): no answer, refusal or quarantine may depend on
//! premise order or variable names.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Statement as _, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::Output as _;
use dialog_query::rule::{DeduceDescriptor, DeductiveRuleDescriptor};
use dialog_query::types::{Any, Scalar, Type};
use dialog_query::{
    ConceptConclusion, ConceptDescriptor, ConceptQuery, DeductiveRule, Parameters, Term, TypeError,
    the,
};

use super::unsaid::{assert_never_held, compiled, folding, laying, unsaid};
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::{Branch, CommitError, Download, Entry, RuleError};

mod asks;
mod caused;
mod closes;
mod deepens;
mod effects;
mod graph;
mod heads;
mod installs;
mod itself;
mod left_out;
#[cfg(not(target_arch = "wasm32"))]
mod offline;
#[cfg(not(target_arch = "wasm32"))]
mod reach;
mod read_otherwise;
#[cfg(not(target_arch = "wasm32"))]
mod remote;
#[cfg(not(target_arch = "wasm32"))]
mod saved;
mod told;
mod unread;
mod verdicts;

/// A field over `the`, typed `as_` where it is given.
fn field(the: &str, as_: Option<&str>) -> serde_json::Value {
    match as_ {
        Some(as_) => serde_json::json!({ "the": the, "as": as_ }),
        None => serde_json::json!({ "the": the }),
    }
}

/// `to` of an entity derived from its `from`, the value copied: the head
/// typed `to_as`, the premise reading `from_as`, each untyped where
/// `None`.
fn copy(
    order: Order,
    to: &str,
    to_as: Option<&str>,
    from: &str,
    from_as: Option<&str>,
) -> Result<DeductiveRule> {
    order.rule(serde_json::json!({
        "deduce": { "with": { "v": field(to, to_as) } },
        "when": [{
            "assert": { "with": { "value": field(from, from_as) } },
            "where": {
                "this": { "?": { "name": "this" } },
                "value": { "?": { "name": "v" } }
            }
        }]
    }))
}

/// `to`, typed `as_`, from any relation at all of an entity with an `x/n`: a
/// rule no definition says, which a read lays.
fn reading_anything(to: &str, as_: Option<&str>) -> Result<DeductiveRule> {
    Order::Written.rule(serde_json::json!({
        "deduce": { "with": { "v": field(to, as_) } },
        "when": [{
            "assert": { "with": { "value": field("x/n", Some("integer:")) } },
            "where": { "this": { "?": { "name": "this" } }, "value": { "?": {} } }
        }, {
            "assert": { "the": { "?": { "name": "the" } }, "cardinality": "many" },
            "where": { "of": { "?": { "name": "this" } }, "is": { "?": { "name": "v" } } }
        }]
    }))
}

/// The rule that derives what the rules here wait for, how many `x/m` an
/// entity has, and the relation it derives. A rule can need no relation but
/// that of a fold, which is named after the one rule that makes it.
fn needed() -> Result<(DeductiveRule, String)> {
    folding("x/m")
}

/// `to` from `from`, both text, of the entities [`needed`] derives something
/// of: it reads that relation, and needs it derived.
fn waiting_copy(order: Order, to: &str, from: &str) -> Result<DeductiveRule> {
    let premise = |the: &str, as_: Option<&str>, value: &str| {
        serde_json::json!({
            "assert": { "with": { "value": field(the, as_) } },
            "where": {
                "this": { "?": { "name": "this" } },
                "value": { "?": { "name": value } }
            }
        })
    };
    let text = Some("text:");
    let (_, needed) = needed()?;
    let rule = order.rule(serde_json::json!({
        "deduce": { "with": { "v": field(to, text) } },
        "when": [premise(from, text, "v"), premise(&needed, None, "derived")]
    }))?;
    Ok(rule.needing(vec![needed])?)
}

/// How a case spells its rules: as written; with every rule's premises
/// in reverse order; or with every variable renamed consistently (`this`
/// among them, the head spelled as a list of writes so that its entity
/// and value are variables like any other). The three spell one rule,
/// whose identity ignores premise order and variable names, and nothing
/// a case asserts may differ between them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Order {
    Written,
    Reversed,
    Renamed,
}

impl Order {
    /// Every spelling, the one written first.
    const ALL: [Order; 3] = [Order::Written, Order::Reversed, Order::Renamed];

    /// The rule `descriptor` describes, guarded by `x/ok` of its entity
    /// read as a boolean (every entity a case reads holds it true), so
    /// that every rule has more than one premise, spelled this way.
    fn rule(self, mut descriptor: serde_json::Value) -> Result<DeductiveRule> {
        let when = descriptor["when"]
            .as_array_mut()
            .ok_or_else(|| anyhow::anyhow!("a rule has premises"))?;
        when.push(serde_json::json!({
            "assert": { "with": { "ok": { "the": "x/ok", "as": "boolean:" } } },
            "where": { "this": { "?": { "name": "this" } }, "ok": true }
        }));
        match self {
            Order::Written => {}
            Order::Reversed => when.reverse(),
            Order::Renamed => {
                // The head's map form binds `this` and each field's
                // variable by name: spelled as a list of writes, every
                // variable is named in the rule, and renamed.
                if let Some(head) = descriptor["deduce"]["with"].as_object() {
                    let writes: Vec<serde_json::Value> = head
                        .iter()
                        .map(|(name, attribute)| {
                            serde_json::json!({
                                "attribute": attribute,
                                "of": { "?": { "name": "this" } },
                                "is": { "?": { "name": name } }
                            })
                        })
                        .collect();
                    descriptor["deduce"] = serde_json::Value::Array(writes);
                }
                rename(&mut descriptor);
                let descriptor: DeduceDescriptor = serde_json::from_value(descriptor)?;
                return Ok(compiled(descriptor)?);
            }
        }
        if descriptor["deduce"].is_array() {
            let descriptor: DeduceDescriptor = serde_json::from_value(descriptor)?;
            return Ok(compiled(descriptor)?);
        }
        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(descriptor)?;
        match descriptor.clone().compile() {
            Err(TypeError::NoDefinition { .. }) => Ok(descriptor.compile_unstored()?),
            compiled => Ok(compiled?),
        }
    }
}

/// Rename every variable `value` names, `?x` to `?renamed_x`.
fn rename(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::Object(map) => {
            if let Some(serde_json::Value::Object(variable)) = map.get_mut("?")
                && let Some(serde_json::Value::String(name)) = variable.get_mut("name")
            {
                *name = format!("renamed_{name}");
                return;
            }
            map.values_mut().for_each(rename);
        }
        serde_json::Value::Array(items) => items.iter_mut().for_each(rename),
        _ => {}
    }
}

/// The rules of program (a), the shape the fixpoint drops one type of:
/// `x/v` an integer from `x/n` (I1) and from `y/w` (I2), `y/w` from `x/v`
/// read as an integer (R), `x/v` as text from `x/s` (T) and `y/w` from
/// `x/v` read as text (R2).
struct Program {
    i1: DeductiveRule,
    i2: DeductiveRule,
    r: DeductiveRule,
    t: DeductiveRule,
    r2: DeductiveRule,
}

impl Program {
    fn new(order: Order) -> Result<Self> {
        Ok(Program {
            i1: copy(order, "x/v", Some("integer:"), "x/n", Some("integer:"))?,
            i2: copy(order, "x/v", Some("integer:"), "y/w", None)?,
            r: copy(order, "y/w", None, "x/v", Some("integer:"))?,
            t: copy(order, "x/v", Some("text:"), "x/s", Some("text:"))?,
            r2: copy(order, "y/w", None, "x/v", Some("text:"))?,
        })
    }
}

/// Land `rules` on `branch` as a peer's data arrives.
async fn plant<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    rules: &[&DeductiveRule],
) -> Result<()> {
    let mut changes = Changes::new();
    for rule in rules {
        (*rule).clone().assert(&mut changes);
    }
    arrive(branch, operator, changes).await?;
    Ok(())
}

/// Commit `rules` on `branch` through a transaction, as a local author.
async fn install<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    rules: &[&DeductiveRule],
) -> Result<(), CommitError> {
    let mut transaction = branch.transaction();
    for rule in rules {
        transaction = transaction.assert((*rule).clone());
    }
    transaction.commit().publish().perform(operator).await?;
    Ok(())
}

/// Pull `from` into `into`.
async fn pull<S: PeerSpace>(
    into: &Branch,
    from: &Branch,
    operator: &Peer<S, Session>,
) -> Result<()> {
    into.pull(Download::MinimalRanges)
        .from(from)
        .perform(operator)
        .await?;
    Ok(())
}

/// A read of `the` typed `as_` (untyped where `None`), of `of` or of
/// every entity, under cardinality many.
fn query(the: &str, as_: Option<&str>, of: Option<&Entity>) -> Result<ConceptQuery> {
    let mut value = field(the, as_);
    value["cardinality"] = serde_json::json!("many");
    let predicate: ConceptDescriptor =
        serde_json::from_value(serde_json::json!({ "with": { "value": value } }))?;
    let mut terms = Parameters::new();
    terms.insert(
        "this".to_string(),
        match of {
            Some(of) => Term::<Any>::constant(of.clone()),
            None => Term::<Any>::var("this"),
        },
    );
    terms.insert("value".to_string(), Term::<Any>::var("value"));
    Ok(ConceptQuery { predicate, terms })
}

/// A value spelled with its type, so that an integer `1` and a float
/// `1.0` differ.
fn spell(value: &Value) -> String {
    match value {
        Value::String(text) => format!("text:{text}"),
        Value::SignedInt(number) => format!("integer:{number}"),
        Value::UnsignedInt(number) => format!("natural:{number}"),
        Value::Float(number) => format!("float:{number}"),
        Value::Boolean(value) => format!("boolean:{value}"),
        other => format!("{other:?}"),
    }
}

/// Each answer spelled `<entity> <value>`, sorted.
fn spelled(rows: &[ConceptConclusion]) -> Result<Vec<String>> {
    let mut spelled: Vec<String> = rows
        .iter()
        .map(|row| {
            let value = row.source().lookup(&Term::<Any>::var("value"))?.content()?;
            Ok(format!("{} {}", row.get::<Entity>("this")?, spell(&value)))
        })
        .collect::<Result<_>>()?;
    spelled.sort();
    Ok(spelled)
}

/// What a read of `the` typed `as_` answers on `branch`, spelled.
async fn read<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    the: &str,
    as_: Option<&str>,
) -> Result<Vec<String>> {
    let rows = branch
        .select(query(the, as_, None)?)
        .perform(operator)
        .try_vec()
        .await?;
    spelled(&rows)
}

/// The rules `branch` answers under `attribute`, with what each is
/// answered with, typed `as`, sorted.
async fn answered<S: PeerSpace, T: Scalar + Ord>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    attribute: &str,
    as_: &str,
) -> Result<Vec<(Entity, T)>> {
    let predicate: ConceptDescriptor = serde_json::from_value(serde_json::json!({ "with": {
        "value": { "the": attribute, "as": as_ }
    }}))?;
    let mut terms = Parameters::new();
    terms.insert("this".to_string(), Term::<Any>::var("this"));
    terms.insert("value".to_string(), Term::<Any>::var("value"));
    let rows = branch
        .select(ConceptQuery { predicate, terms })
        .perform(operator)
        .try_vec()
        .await?;
    let mut listed: Vec<(Entity, T)> = rows
        .iter()
        .map(|row| Ok((row.get::<Entity>("this")?, row.get::<T>("value")?)))
        .collect::<Result<_>>()?;
    listed.sort();
    Ok(listed)
}

/// The rules `branch` sets aside, and those it answers as errors.
async fn set_aside<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
) -> Result<(Vec<Entity>, Vec<(Entity, String)>)> {
    let quarantined = answered::<_, Entity>(branch, operator, "dialog.rule/quarantined", "entity:")
        .await?
        .into_iter()
        .map(|(rule, _)| rule)
        .collect();
    let errors = answered::<_, String>(branch, operator, "dialog.rule/error", "text:").await?;
    Ok((quarantined, errors))
}

/// Assert that `branch` answers `the`, read as the type given, as
/// `expected` with `laid` laid over the query, and reports `aside` and no
/// other rule as left out for typing a cycle twice: beside the answer, and
/// to a query asking for what is set aside.
async fn answers_without<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    laid: &[&DeductiveRule],
    (the, as_): (&str, Option<&str>),
    expected: &[String],
    aside: &[Entity],
    name: &str,
) -> Result<()> {
    let aside: BTreeSet<Entity> = aside.iter().cloned().collect();
    let layer = laid
        .iter()
        .fold(branch.query(), |query, rule| query.with(*rule));
    let answer = layer.select(query(the, as_, None)?).perform(operator);
    let report = answer.report();
    assert_eq!(spelled(&answer.try_vec().await?)?, expected, "{name}");
    let left_out: BTreeSet<Entity> = report
        .entries()
        .into_iter()
        .filter_map(|entry| match entry {
            Entry::RuleSkipped {
                rule,
                reason: RuleError::TypedRecursion { .. },
                ..
            } => Some(rule),
            _ => None,
        })
        .collect();
    assert_eq!(left_out, aside, "{name}: reported beside the answer");
    let listed = layer
        .select(query("dialog.rule/quarantined", Some("entity:"), None)?)
        .perform(operator)
        .try_vec()
        .await?;
    let listed: BTreeSet<Entity> = listed
        .iter()
        .map(|row| row.get::<Entity>("this"))
        .collect::<Result<_, _>>()?;
    assert_eq!(listed, aside, "{name}: reported to a query");
    Ok(())
}

/// `<entity> <value>` for one answer.
fn row(of: &Entity, value: &str) -> String {
    format!("{of} {value}")
}

/// The `on:` entity of `relation`.
fn on(relation: &str) -> Result<Entity> {
    Ok(format!("on:{relation}").parse()?)
}

/// A branch named `name` holding `x/n` 1, `x/s` "one", `x/f` 2.5 and
/// `x/m` "m" of alice, and `x/w` "w" of another entity.
async fn seeded<S: PeerSpace>(
    repo: &crate::Repository,
    operator: &Peer<S, Session>,
    name: &str,
) -> Result<Branch> {
    let (alice, unrelated) = entities()?;
    let branch = repo.branch(name).open().perform(operator).await?;
    branch
        .transaction()
        .assert(the!("x/n").of(alice.clone()).is(1i64))
        .assert(the!("x/s").of(alice.clone()).is("one".to_string()))
        .assert(the!("x/f").of(alice.clone()).is(2.5f64))
        .assert(the!("x/m").of(alice.clone()).is("m".to_string()))
        .assert(the!("x/w").of(unrelated.clone()).is("w".to_string()))
        .assert(the!("x/ok").of(alice.clone()).is(true))
        .assert(the!("x/ok").of("id:bob".parse::<Entity>()?).is(true))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    Ok(branch)
}

/// Alice, and an entity no rule here derives anything of.
fn entities() -> Result<(Entity, Entity)> {
    Ok(("id:alice".parse()?, "id:other".parse()?))
}

/// Commit `rules` on a fresh branch over `base`, already committed, and
/// expect the commit refused as putting `relation` on a cycle typing it
/// `expected` and `found`, the rule named being `named`, with nothing
/// written. Returns what the refusal names: the position in `rules` of
/// the rule named, and the two types, as the error orders them.
#[allow(clippy::too_many_arguments)]
async fn refused<S: PeerSpace>(
    repo: &crate::Repository,
    operator: &Peer<S, Session>,
    name: &str,
    base: &[&DeductiveRule],
    rules: &[&DeductiveRule],
    named: Option<&DeductiveRule>,
    types: [Type; 2],
) -> Result<(usize, Type, Type)> {
    let branch = seeded(repo, operator, name).await?;
    if !base.is_empty() {
        install(&branch, operator, base).await?;
    }
    let before = branch.revision();
    let committed = install(&branch, operator, rules).await;
    let relation = on("x/v")?;
    assert!(
        matches!(
            &committed,
            Err(CommitError::InvalidRule {
                rule,
                reason: RuleError::TypedRecursion { relation: typed, expected, found, cycle, .. },
            }) if named.is_none_or(|named| *rule == named.this())
                && rules.iter().any(|written| written.this() == *rule)
                && *typed == relation
                && cycle.contains(&relation)
                && ([*expected, *found] == types || [*found, *expected] == types)
        ),
        "{name}: {committed:?}"
    );
    let Err(CommitError::InvalidRule {
        rule: named,
        reason: RuleError::TypedRecursion {
            expected, found, ..
        },
    }) = &committed
    else {
        anyhow::bail!("{name}: refused as above");
    };
    let position = rules
        .iter()
        .position(|rule| rule.this() == *named)
        .ok_or_else(|| anyhow::anyhow!("{name}: the rule named is written"))?;
    let named = (position, *expected, *found);
    assert_eq!(branch.revision(), before, "{name}: nothing is written");
    let reopened = repo.branch(name).open().perform(operator).await?;
    assert_eq!(reopened.revision(), before, "{name}: nothing is written");
    for rule in rules {
        let held = answered::<_, Entity>(&reopened, operator, "dialog.rule/quarantined", "entity:")
            .await?;
        assert!(
            held.iter().all(|(set_aside, _)| *set_aside != rule.this()),
            "{name}: a refused rule is not held, so nothing sets it aside"
        );
    }
    Ok(named)
}

/// One rule concluding `x/v` as an integer and as text, each from what it
/// reads of `x/v` under the type, spelled `order`: the two types are given
/// by one rule, in the order its heads are written.
fn both_in(order: Order) -> Result<DeductiveRule> {
    let head = |as_: &str, value: &str| {
        let mut both = field("x/v", Some(as_));
        both["cardinality"] = serde_json::json!("many");
        serde_json::json!({
            "attribute": both,
            "of": { "?": { "name": "this" } },
            "is": { "?": { "name": value } }
        })
    };
    order.rule(serde_json::json!({
        "deduce": [head("integer:", "v"), head("text:", "s")],
        "when": [{
            "assert": { "with": { "n": { "the": "x/v", "as": "integer:" } } },
            "where": { "this": { "?": { "name": "this" } }, "n": { "?": { "name": "v" } } }
        }, {
            "assert": { "with": { "s": { "the": "x/v", "as": "text:" } } },
            "where": { "this": { "?": { "name": "this" } }, "s": { "?": { "name": "s" } } }
        }]
    }))
}

/// Each variant of the shape, written by a local author, is refused at
/// the commit with `RuleError::TypedRecursion`, and nothing is written:
/// two head types of `x/v` in one cycle, an integer and a float, a rule
/// declaring no type that closes a cycle over rules of two types, program
/// (a) in one commit, and one rule of two heads.
async fn refused_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<Vec<(usize, Type, Type)>> {
    let repo = test_repo(operator, peer).await;
    let Program { i1, i2, r, t, r2 } = Program::new(order)?;
    let (integer, text, float) = (Type::SignedInt, Type::String, Type::Float);
    let untyped_read = copy(order, "y/w", None, "x/v", None)?;
    let text_head = copy(order, "x/v", Some("text:"), "y/w", None)?;
    let float_head = copy(order, "x/v", Some("float:"), "x/f", Some("float:"))?;
    let closing = copy(order, "x/v", None, "y/w", None)?;
    let both = both_in(order)?;
    let mut named = Vec::new();
    // A rule's identity does not depend on its premises' order or its
    // variables' names.
    for other in Order::ALL {
        assert_eq!(
            i1.compiled_identity(),
            Program::new(other)?.i1.compiled_identity(),
            "{order:?} and {other:?} spell one rule"
        );
        assert_eq!(
            both.compiled_identity(),
            both_in(other)?.compiled_identity()
        );
    }

    // Two head types in one cycle: `x/v` an integer and text from `y/w`,
    // `y/w` from `x/v` read under no type.
    named.push(
        refused(
            &repo,
            operator,
            "heads",
            &[&i2, &untyped_read],
            &[&text_head],
            Some(&text_head),
            [integer, text],
        )
        .await?,
    );
    // An integer and a float: one band for a read, two types for a cycle.
    named.push(
        refused(
            &repo,
            operator,
            "numbers",
            &[&i1, &i2, &r],
            &[&float_head],
            Some(&float_head),
            [integer, float],
        )
        .await?,
    );
    // A rule declaring no type closes a cycle over rules giving `x/v` two
    // types, none of them on a cycle before: the rule set aside would be
    // one written earlier, and the commit closing it is refused.
    named.push(
        refused(
            &repo,
            operator,
            "closing",
            &[&i1, &t, &r],
            &[&closing],
            Some(&closing),
            [integer, text],
        )
        .await?,
    );
    // Laid over a query, the rule is left out and the rest answers: whether
    // it causes the shape is up to the rules held, which a peer can add to
    // under a query that stands.
    let laid = seeded(&repo, operator, "laid").await?;
    install(&laid, operator, &[&i2, &untyped_read]).await?;
    let before = laid.revision();
    let held = read(&laid, operator, "y/w", None).await?;
    let left_out = [text_head.this()];
    answers_without(
        &laid,
        operator,
        &[&text_head],
        ("y/w", None),
        &held,
        &left_out,
        "laid",
    )
    .await?;
    assert_eq!(laid.revision(), before, "laid: nothing is written");
    // Program (a), written in one commit.
    named.push(
        refused(
            &repo,
            operator,
            "program",
            &[],
            &[&i1, &i2, &r, &t, &r2],
            None,
            [integer, text],
        )
        .await?,
    );
    // The one rule giving `x/v` both types on its own cycle.
    named.push(
        refused(
            &repo,
            operator,
            "both",
            &[],
            &[&both],
            Some(&both),
            [integer, text],
        )
        .await?,
    );
    Ok(named)
}

/// The limit #1200 lifts, pinned: an integer cycle on `x/v` (I1, I2, R)
/// and T, `x/v` as text from `x/s`, which reads nothing on the cycle.
/// Every rule concluding into a cycle's relation counts toward its types,
/// as the fixpoint's join binds a member table's rows without checking
/// their type, so T beside the cycle is the refused shape. A commit of T
/// over the cycle is refused naming T, and a commit of the cycle over T
/// is refused too; neither writes anything. T laid over a query of the
/// cycle's relation is left out and reported, and the cycle answers: a
/// peer can bring the cycle under a query laying T, so the query is not
/// refused. Issue #1200, which type-checks that join, flips all three to
/// accepted.
async fn refused_beside_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<Vec<(usize, Type, Type)>> {
    let repo = test_repo(operator, peer).await;
    let Program { i1, i2, r, t, .. } = Program::new(order)?;
    let types = [Type::SignedInt, Type::String];
    let laid = seeded(&repo, operator, "laid-beside").await?;
    install(&laid, operator, &[&i1, &i2, &r]).await?;
    let before = laid.revision();
    for as_ in [Some("integer:"), Some("text:"), None] {
        let held = read(&laid, operator, "x/v", as_).await?;
        let name = format!("laid beside, read {as_:?}");
        let left_out = [t.this()];
        answers_without(
            &laid,
            operator,
            &[&t],
            ("x/v", as_),
            &held,
            &left_out,
            &name,
        )
        .await?;
    }
    assert_eq!(laid.revision(), before, "laid beside: nothing is written");
    Ok(vec![
        refused(
            &repo,
            operator,
            "text-after",
            &[&i1, &i2, &r],
            &[&t],
            Some(&t),
            types,
        )
        .await?,
        refused(
            &repo,
            operator,
            "text-before",
            &[&t],
            &[&i1, &i2, &r],
            None,
            types,
        )
        .await?,
    ])
}

/// The limit #1200 lifts, from peers: one writes the integer cycle I1,
/// I2 and R, another, at a later edition, T beside it. Both replicas,
/// which received them in opposite orders, set aside the same rules, by
/// when each was installed, report each naming `x/v`, answer what is left as
/// it would alone, and answer an unrelated read as before. Returns what
/// is set aside.
async fn peer_beside_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<Vec<Entity>> {
    let repo = test_repo(operator, peer).await;
    let Program { i1, i2, r, t, .. } = Program::new(order)?;
    let all = [&i1, &i2, &r, &t];
    let replicas = arrived(&repo, operator, &[&i1, &i2, &r], &[&t]).await?;
    let mut seen = Vec::new();
    for (name, replica) in &replicas {
        let aside = quarantined(&repo, operator, name, replica, &all).await?;
        answers_as_left(
            &repo,
            operator,
            name,
            replica,
            &all,
            &aside,
            &[
                ("x/v", Some("integer:")),
                ("x/v", Some("text:")),
                ("x/v", None),
                ("y/w", None),
            ],
        )
        .await?;
        seen.push(aside);
    }
    assert_eq!(seen[0], seen[1], "both replicas set aside the same rules");
    Ok(seen.swap_remove(0))
}

/// A read a subscription follows: the relation, the type it is read
/// under, and what it answers with and without bob's insert.
type Followed<'a> = (&'a str, Option<&'a str>, &'a dyn Fn(bool) -> Vec<String>);

/// A standing subscription to `the` under `as_`, polled after each of
/// an insert of `x/n` 2 of bob and its retraction, answers what a select
/// does each time, and `expected(with_bob)` beside.
async fn follows<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    reads: &[Followed<'_>],
) -> Result<()> {
    let bob: Entity = "id:bob".parse()?;
    let mut subscriptions = Vec::new();
    for (the, as_, expected) in reads {
        let mut subscription = branch.subscribe(query(the, *as_, None)?);
        subscription.poll(operator).await?;
        assert_eq!(spelled(subscription.results())?, expected(false), "{the}");
        subscriptions.push(subscription);
    }
    for with_bob in [true, false] {
        let transaction = branch.transaction();
        let transaction = match with_bob {
            true => transaction.assert(the!("x/n").of(bob.clone()).is(2i64)),
            false => transaction.retract(the!("x/n").of(bob.clone()).is(2i64)),
        };
        transaction.commit().publish().perform(operator).await?;
        for ((the, as_, expected), subscription) in reads.iter().zip(subscriptions.iter_mut()) {
            subscription.poll(operator).await?;
            let polled = spelled(subscription.results())?;
            assert_eq!(polled, expected(with_bob), "{the} polled, bob {with_bob}");
            assert_eq!(
                read(branch, operator, the, *as_).await?,
                polled,
                "{the} selected, bob {with_bob}"
            );
        }
    }
    Ok(())
}

/// Two types of `x/v` off any cycle: an integer from `x/n` and text from
/// `x/s`, each read by a rule of its own. The commit is accepted, nothing
/// is set aside, each read answers its type, and a subscription follows
/// an insert and a retraction.
async fn non_recursive_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = seeded(&repo, operator, "main").await?;
    let (alice, _) = entities()?;
    let bob: Entity = "id:bob".parse()?;
    let integer = copy(order, "x/v", Some("integer:"), "x/n", Some("integer:"))?;
    let text = copy(order, "x/v", Some("text:"), "x/s", Some("text:"))?;
    let numbers = copy(order, "z/a", None, "x/v", Some("integer:"))?;
    let words = copy(order, "z/b", None, "x/v", Some("text:"))?;
    install(&branch, operator, &[&integer, &text, &numbers, &words]).await?;
    assert_eq!(set_aside(&branch, operator).await?, (vec![], vec![]));
    assert_eq!(
        read(&branch, operator, "x/v", Some("text:")).await?,
        vec![row(&alice, "text:one")]
    );
    assert_eq!(
        read(&branch, operator, "x/v", None).await?,
        vec![row(&alice, "integer:1"), row(&alice, "text:one")]
    );
    let alice_ = alice.clone();
    let bob_ = bob.clone();
    let numbered = move |with_bob: bool| {
        let mut rows = vec![row(&alice_, "integer:1")];
        if with_bob {
            rows.push(row(&bob_, "integer:2"));
        }
        rows.sort();
        rows
    };
    let alice_ = alice.clone();
    let worded = move |_: bool| vec![row(&alice_, "text:one")];
    follows(
        &branch,
        operator,
        &[
            ("z/a", None, &numbered),
            ("x/v", Some("integer:"), &numbered),
            ("z/b", None, &worded),
        ],
    )
    .await
}

/// A cycle of one type beside rules of another type outside it: `x/v` an
/// integer from `x/n` and from `y/w`, `y/w` from `x/v` as an integer;
/// beside them `x/n` as text from `x/m`, a relation the cycle reads as an
/// integer, and `z/t` from `x/v` read as text, outside the cycle. The
/// commit is accepted and nothing is set aside; the cycle answers its
/// integers, `x/n` as text answers its rule, and a read of `x/v` as text
/// finds no text in the cycle. A subscription to the cycle follows an
/// insert and a retraction.
async fn beside_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = seeded(&repo, operator, "main").await?;
    let (alice, _) = entities()?;
    let bob: Entity = "id:bob".parse()?;
    let Program { i1, i2, r, .. } = Program::new(order)?;
    let outside = copy(order, "x/n", Some("text:"), "x/m", Some("text:"))?;
    let reading = copy(order, "z/t", None, "x/v", Some("text:"))?;
    install(&branch, operator, &[&i1, &i2, &r, &outside, &reading]).await?;
    assert_eq!(set_aside(&branch, operator).await?, (vec![], vec![]));
    assert_eq!(
        read(&branch, operator, "x/n", Some("text:")).await?,
        vec![row(&alice, "text:m")]
    );
    assert_eq!(
        read(&branch, operator, "z/t", None).await?,
        Vec::<String>::new()
    );
    let alice_ = alice.clone();
    let numbered = move |with_bob: bool| {
        let mut rows = vec![row(&alice_, "integer:1")];
        if with_bob {
            rows.push(row(&bob, "integer:2"));
        }
        rows.sort();
        rows
    };
    follows(
        &branch,
        operator,
        &[
            ("y/w", None, &numbered),
            ("x/v", Some("integer:"), &numbered),
            ("x/v", None, &numbered),
        ],
    )
    .await
}

/// A cycle of one type read under no type inside it: `x/v` an integer
/// from `x/n` and from `y/w`, `y/w` from `x/v` read under no type. The
/// commit is accepted and nothing is set aside; typed and untyped reads
/// answer the integers, and a read of `x/v` as a float sees them through
/// the float view. A subscription follows an insert and a retraction.
async fn untyped_read_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = seeded(&repo, operator, "main").await?;
    let (alice, _) = entities()?;
    let bob: Entity = "id:bob".parse()?;
    let Program { i1, i2, .. } = Program::new(order)?;
    let untyped_read = copy(order, "y/w", None, "x/v", None)?;
    install(&branch, operator, &[&i1, &i2, &untyped_read]).await?;
    assert_eq!(set_aside(&branch, operator).await?, (vec![], vec![]));
    assert_eq!(
        read(&branch, operator, "x/v", Some("float:")).await?,
        vec![row(&alice, "float:1")]
    );
    let alice_ = alice.clone();
    let numbered = move |with_bob: bool| {
        let mut rows = vec![row(&alice_, "integer:1")];
        if with_bob {
            rows.push(row(&bob, "integer:2"));
        }
        rows.sort();
        rows
    };
    follows(
        &branch,
        operator,
        &[
            ("y/w", None, &numbered),
            ("x/v", Some("integer:"), &numbered),
            ("x/v", None, &numbered),
        ],
    )
    .await
}

/// A read of a cycle's relation under another type than the cycle's
/// evaluates the cycle whole: `x/v` an integer from `x/n`, `y/w` the
/// entity's `x/m` text where it has an integer `x/v`, and `x/v` from
/// `y/w` under no type. A read of `x/v` as text finds no rule of its
/// type but the one declaring none, which answers alice's "m" only
/// through the integer rule's 1; the read answers it, the integer read
/// the 1, and an untyped read both. A subscription to the text read
/// follows an insert and a retraction.
async fn other_type_read_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = seeded(&repo, operator, "main").await?;
    let (alice, _) = entities()?;
    let bob: Entity = "id:bob".parse()?;
    let i1 = copy(order, "x/v", Some("integer:"), "x/n", Some("integer:"))?;
    let seen = order.rule(serde_json::json!({
        "deduce": { "with": { "w": { "the": "y/w" } } },
        "when": [{
            "assert": { "with": { "v": { "the": "x/v", "as": "integer:" } } },
            "where": { "this": { "?": { "name": "this" } }, "v": { "?": { "name": "n" } } }
        }, {
            "assert": { "with": { "m": { "the": "x/m", "as": "text:" } } },
            "where": { "this": { "?": { "name": "this" } }, "m": { "?": { "name": "w" } } }
        }]
    }))?;
    let back = copy(order, "x/v", None, "y/w", None)?;
    install(&branch, operator, &[&i1, &seen, &back]).await?;
    branch
        .transaction()
        .assert(the!("x/m").of(bob.clone()).is("b".to_string()))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    assert_eq!(set_aside(&branch, operator).await?, (vec![], vec![]));
    assert_eq!(
        read(&branch, operator, "x/v", Some("integer:")).await?,
        vec![row(&alice, "integer:1")]
    );
    assert_eq!(
        read(&branch, operator, "x/v", None).await?,
        vec![row(&alice, "integer:1"), row(&alice, "text:m")]
    );
    let alice_ = alice.clone();
    let texts = move |with_bob: bool| {
        let mut rows = vec![row(&alice_, "text:m")];
        if with_bob {
            rows.push(row(&bob, "text:b"));
        }
        rows.sort();
        rows
    };
    follows(&branch, operator, &[("x/v", Some("text:"), &texts)]).await
}

/// Two peers write `first` and then `second`, `second` after data so it
/// stands at a later edition; two replicas pull them in opposite orders.
/// Returns the two replicas.
async fn arrived<S: PeerSpace>(
    repo: &crate::Repository,
    operator: &Peer<S, Session>,
    first: &[&DeductiveRule],
    second: &[&DeductiveRule],
) -> Result<[(&'static str, Branch); 2]> {
    let one_peer = repo.branch("first").open().perform(operator).await?;
    plant(&one_peer, operator, first).await?;
    let other_peer = seeded(repo, operator, "second").await?;
    plant(&other_peer, operator, second).await?;
    let one = repo.branch("one").open().perform(operator).await?;
    let other = repo.branch("other").open().perform(operator).await?;
    pull(&one, &one_peer, operator).await?;
    pull(&one, &other_peer, operator).await?;
    pull(&other, &other_peer, operator).await?;
    pull(&other, &one_peer, operator).await?;
    Ok([("one", one), ("other", other)])
}

/// Assert that `replica` opens, sets aside some of `among` and nothing
/// else, each reported as `typed-recursion` naming `x/v`, and answers the
/// unrelated read as before. Returns what it sets aside, sorted.
async fn quarantined<S: PeerSpace>(
    repo: &crate::Repository,
    operator: &Peer<S, Session>,
    name: &str,
    replica: &Branch,
    among: &[&DeductiveRule],
) -> Result<Vec<Entity>> {
    let (_, unrelated) = entities()?;
    let reopened = repo.branch(name).open().perform(operator).await?;
    assert_eq!(reopened.revision(), replica.revision(), "{name}: it opens");
    let (quarantined, errors) = set_aside(replica, operator).await?;
    assert!(!quarantined.is_empty(), "{name}: a rule is set aside");
    assert!(
        quarantined
            .iter()
            .all(|rule| among.iter().any(|known| known.this() == *rule)),
        "{name}: only the rules typing the cycle are set aside: {quarantined:?}"
    );
    assert_eq!(
        errors
            .iter()
            .map(|(rule, _)| rule.clone())
            .collect::<Vec<_>>(),
        quarantined,
        "{name}: what is reported"
    );
    for (rule, error) in &errors {
        assert!(
            error.starts_with("typed-recursion: ") && error.contains("on:x/v"),
            "{name}: {rule} is reported as a cycle typing x/v twice: {error}"
        );
    }
    assert_eq!(
        answered::<_, String>(replica, operator, "x/w", "text:").await?,
        vec![(unrelated, "w".to_string())],
        "{name}: an unrelated read answers as before"
    );
    Ok(quarantined)
}

/// Assert that `replica` answers each of `reads` as a branch on which a
/// local author committed only the rules of `all` that `replica` does not
/// set aside: the rules left answer as they would alone. The commit is
/// accepted, as what is left types the cycle once.
async fn answers_as_left<S: PeerSpace>(
    repo: &crate::Repository,
    operator: &Peer<S, Session>,
    name: &str,
    replica: &Branch,
    all: &[&DeductiveRule],
    set_aside: &[Entity],
    reads: &[(&str, Option<&str>)],
) -> Result<()> {
    let left: Vec<&DeductiveRule> = all
        .iter()
        .copied()
        .filter(|rule| !set_aside.contains(&rule.this()))
        .collect();
    let oracle = seeded(repo, operator, &format!("{name}-left")).await?;
    install(&oracle, operator, &left).await?;
    for (the, as_) in reads {
        assert_eq!(
            read(replica, operator, the, *as_).await?,
            read(&oracle, operator, the, *as_).await?,
            "{name}: {the} {as_:?} answers as the rules left alone do"
        );
    }
    Ok(())
}

/// Program (a) from peers: the first writes the integer rules I1, I2 and
/// R, the second, at a later edition, T and R2. Both replicas, which
/// received them in opposite orders, set aside the same rules of the
/// program, by when each was installed, and report each naming `x/v`; what
/// is left answers as it would alone, and an unrelated read answers as
/// before. Returns what is set aside.
async fn peer_program_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<Vec<Entity>> {
    let repo = test_repo(operator, peer).await;
    let Program { i1, i2, r, t, r2 } = Program::new(order)?;
    let all = [&i1, &i2, &r, &t, &r2];
    let replicas = arrived(&repo, operator, &[&i1, &i2, &r], &[&t, &r2]).await?;
    let mut seen = Vec::new();
    for (name, replica) in &replicas {
        let aside = quarantined(&repo, operator, name, replica, &all).await?;
        answers_as_left(
            &repo,
            operator,
            name,
            replica,
            &all,
            &aside,
            &[
                ("x/v", Some("integer:")),
                ("x/v", Some("text:")),
                ("x/v", None),
                ("y/w", None),
            ],
        )
        .await?;
        seen.push(aside);
    }
    assert_eq!(seen[0], seen[1], "both replicas set aside the same rules");
    Ok(seen.swap_remove(0))
}

/// Regression (c): an integer cycle and a peer's float rule of the same
/// relation. Read as numbers, the float rule's head would be one of the
/// cycle's, its rows joined by the integer read unconverted. The same
/// rules are set aside in either order of arrival, and what is left
/// answers as it would alone. Returns what is set aside.
async fn peer_numbers_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<Vec<Entity>> {
    let repo = test_repo(operator, peer).await;
    let Program { i1, i2, r, .. } = Program::new(order)?;
    let float = copy(order, "x/v", Some("float:"), "x/f", Some("float:"))?;
    let all = [&i1, &i2, &r, &float];
    let replicas = arrived(&repo, operator, &[&i1, &i2, &r], &[&float]).await?;
    let mut seen = Vec::new();
    for (name, replica) in &replicas {
        let aside = quarantined(&repo, operator, name, replica, &all).await?;
        answers_as_left(
            &repo,
            operator,
            name,
            replica,
            &all,
            &aside,
            &[
                ("x/v", Some("integer:")),
                ("x/v", Some("float:")),
                ("y/w", None),
            ],
        )
        .await?;
        seen.push(aside);
    }
    assert_eq!(seen[0], seen[1], "both replicas set aside the same rules");
    Ok(seen.swap_remove(0))
}

/// Regression (b): a cycle through a negation in text rules of `x/v`
/// (`x/v` as text unless `y/u`, `y/u` from `x/v` as text) beside an
/// integer rule of `x/v`, and a rule `q/r` reading `x/v` as an integer
/// and `y/u`. Whatever the read first asked, the cycle is seen and a rule
/// of it set aside for it, never the integer rule; `q/r` answers.
async fn peer_negation_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, _) = entities()?;
    let negating = order.rule(serde_json::json!({
        "deduce": { "with": { "v": { "the": "x/v", "as": "text:" } } },
        "when": [{
            "assert": { "with": { "s": { "the": "x/s", "as": "text:" } } },
            "where": { "this": { "?": { "name": "this" } }, "s": { "?": { "name": "v" } } }
        }],
        "unless": [{
            "assert": { "with": { "u": { "the": "y/u", "as": "text:" } } },
            "where": { "this": { "?": { "name": "this" } }, "u": "one" }
        }]
    }))?;
    let closing = copy(order, "y/u", Some("text:"), "x/v", Some("text:"))?;
    let i1 = copy(order, "x/v", Some("integer:"), "x/n", Some("integer:"))?;
    let asking = order.rule(serde_json::json!({
        "deduce": { "with": { "r": { "the": "q/r" } } },
        "when": [{
            "assert": { "with": { "v": { "the": "x/v", "as": "integer:" } } },
            "where": { "this": { "?": { "name": "this" } }, "v": { "?": { "name": "r" } } }
        }, {
            "assert": { "with": { "u": { "the": "y/u" } } },
            "where": { "this": { "?": { "name": "this" } }, "u": { "?": { "name": "u" } } }
        }]
    }))?;
    let branch = seeded(&repo, operator, "main").await?;
    branch
        .transaction()
        .assert(the!("y/u").of(alice.clone()).is("two".to_string()))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    plant(&branch, operator, &[&i1, &asking]).await?;
    plant(&branch, operator, &[&negating, &closing]).await?;
    // The read asked first is `q/r`'s.
    let answers = read(&branch, operator, "q/r", None).await?;
    let (quarantined, errors) = set_aside(&branch, operator).await?;
    assert!(
        !quarantined.is_empty()
            && quarantined
                .iter()
                .all(|rule| *rule == negating.this() || *rule == closing.this()),
        "a rule of the cycle is set aside: {quarantined:?}"
    );
    assert!(
        errors.iter().all(|(_, error)| error.starts_with("cycle: ")),
        "{errors:?}"
    );
    assert_eq!(
        read(&branch, operator, "x/v", Some("integer:")).await?,
        vec![row(&alice, "integer:1")]
    );
    // Whichever rule of the cycle is set aside, `y/u` holds its stored
    // "two" of alice, and `x/v` as an integer her 1.
    assert_eq!(
        answers,
        vec![row(&alice, "integer:1")],
        "q/r answers over what is left"
    );
    Ok(())
}

/// Every case, on one provider.
macro_rules! cases {
    ($provider:ident, $root:ident = $make:expr, $session:expr) => {
        mod $provider {
            use super::*;

            #[dialog_common::test]
            async fn it_refuses_a_commit_putting_a_relation_on_a_cycle_under_two_types()
            -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                // The same refusals, naming the same rule, relation and
                // types, whatever order each rule's premises are in.
                let written = refused_scenario(&session, &peer, Order::Written).await?;
                for order in [Order::Reversed, Order::Renamed] {
                    let other = refused_scenario(&session, &peer, order).await?;
                    assert_eq!(written, other, "{order:?} changed a refusal");
                }
                Ok(())
            }

            // Pins the limit issue #1200 lifts: flip both tests to
            // accepted there.
            #[dialog_common::test]
            async fn it_refuses_a_rule_of_another_type_concluding_into_a_cycles_relation()
            -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                let written = refused_beside_scenario(&session, &peer, Order::Written).await?;
                for order in [Order::Reversed, Order::Renamed] {
                    let other = refused_beside_scenario(&session, &peer, order).await?;
                    assert_eq!(written, other, "{order:?} changed a refusal");
                }
                Ok(())
            }

            #[dialog_common::test]
            async fn it_sets_aside_a_peers_rule_of_another_type_concluding_into_a_cycles_relation()
            -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                let written = peer_beside_scenario(&session, &peer, Order::Written).await?;
                for order in [Order::Reversed, Order::Renamed] {
                    let other = peer_beside_scenario(&session, &peer, order).await?;
                    assert_eq!(written, other, "{order:?} changed what is set aside");
                }
                Ok(())
            }

            #[dialog_common::test]
            async fn it_runs_two_types_of_a_relation_off_any_cycle() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                for order in Order::ALL {
                    non_recursive_scenario(&session, &peer, order).await?;
                }
                Ok(())
            }

            #[dialog_common::test]
            async fn it_runs_a_cycle_of_one_type_beside_rules_of_another_outside_it() -> Result<()>
            {
                let $root = $make;
                let (session, peer) = $session;
                for order in Order::ALL {
                    beside_scenario(&session, &peer, order).await?;
                }
                Ok(())
            }

            #[dialog_common::test]
            async fn it_runs_a_cycle_of_one_type_read_under_no_type() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                for order in Order::ALL {
                    untyped_read_scenario(&session, &peer, order).await?;
                }
                Ok(())
            }

            #[dialog_common::test]
            async fn it_reads_a_cycles_relation_under_another_type_through_the_cycle() -> Result<()>
            {
                let $root = $make;
                let (session, peer) = $session;
                for order in Order::ALL {
                    other_type_read_scenario(&session, &peer, order).await?;
                }
                Ok(())
            }

            #[dialog_common::test]
            async fn it_sets_aside_a_peers_rules_typing_a_cycles_relation_otherwise() -> Result<()>
            {
                let $root = $make;
                let (session, peer) = $session;
                // The same rules set aside, however they are spelled.
                let written = peer_program_scenario(&session, &peer, Order::Written).await?;
                for order in [Order::Reversed, Order::Renamed] {
                    let other = peer_program_scenario(&session, &peer, order).await?;
                    assert_eq!(written, other, "{order:?} changed what is set aside");
                }
                Ok(())
            }

            #[dialog_common::test]
            async fn it_sets_aside_the_same_rule_of_an_integer_cycle_and_a_peers_float_rule()
            -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                // The same rules set aside, however they are spelled.
                let written = peer_numbers_scenario(&session, &peer, Order::Written).await?;
                for order in [Order::Reversed, Order::Renamed] {
                    let other = peer_numbers_scenario(&session, &peer, order).await?;
                    assert_eq!(written, other, "{order:?} changed what is set aside");
                }
                Ok(())
            }

            #[dialog_common::test]
            async fn it_sees_a_negation_cycle_through_another_types_rules() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                for order in Order::ALL {
                    peer_negation_scenario(&session, &peer, order).await?;
                }
                Ok(())
            }
        }
    };
}

// The volatile provider needs no root.
cases!(volatile, _root = (), test_session_with_peer().await);

// Native only: the filesystem provider is the native one. In the browser
// a branch is kept in IndexedDB and OPFS, and the web run of the
// `volatile` cases pins the same scenarios there.
#[cfg(not(target_arch = "wasm32"))]
cases!(
    filesystem,
    root = tempfile::tempdir()?,
    filesystem_session_with_peer(root.path()).await?
);
