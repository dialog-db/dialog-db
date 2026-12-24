//! Measurements for `design/macros/stored-definitions.md`: what a
//! definition is stored as today, in facts and bytes, and what three
//! rules about syntax come to when the engine-alone lowering compiles
//! them to ordinary rules.
//!
//! Every test prints lines that start `STORED`; the document cites them.
//! The assertions pin only what the document states as a fact: that two
//! spellings of a rule are, or are not, one entity.
//!
//! Run: `cargo test -p dialog-notation --test stored_definitions -- --nocapture --test-threads=1`.
//!
//! Native only: the measurements are of bytes and identities, which do
//! not differ in the browser, and `rule_identities.rs` pins identities
//! there.
#![cfg(not(target_arch = "wasm32"))]

use anyhow::{Result, anyhow};
use dialog_corpus::{Cardinality, Entity, Fact, Relation, Selector, Value};
use dialog_notation::syntax_rules::{Eval, Rules};
use dialog_notation::{Analyzer, Step, Syntax, apply, check, read};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_query::{DeductiveRule, Statement, Update};
use futures_util::TryStreamExt as _;
use ipld_core::ipld::Ipld;

/// Every fact a statement writes, as it is asserted.
#[derive(Default)]
struct Written(Vec<(String, String, Value)>);

impl Update for Written {
    fn associate(&mut self, the: Relation, of: Entity, is: Value, _: Cardinality) {
        self.0.push((of.to_string(), the.to_string(), is));
    }

    fn dissociate(&mut self, _: Relation, _: Entity, _: Value) {}

    fn associate_in(&mut self, _: Entity, the: Relation, of: Entity, is: Value, _: Cardinality) {
        self.0.push((of.to_string(), the.to_string(), is));
    }

    fn dissociate_in(&mut self, _: Entity, _: Relation, _: Entity, _: Value) {}

    fn import(&mut self, _: dialog_corpus::Asset) {}

    fn discard(&mut self, _: dialog_corpus::Asset) {}
}

/// The bytes of a value as a key holds them, before escaping.
fn size(value: &Value) -> usize {
    value.to_bytes().len()
}

/// A value said in a line.
fn said(value: &Value) -> String {
    match value {
        Value::Bytes(bytes) => format!("<{} bytes>", bytes.len()),
        other => format!("{other:?}"),
    }
}

/// A dag-cbor body said as the data it is, bytes by their length.
fn shown(ipld: &Ipld, out: &mut String) {
    match ipld {
        Ipld::Map(map) => {
            out.push('{');
            for (at, (key, value)) in map.iter().enumerate() {
                if at > 0 {
                    out.push_str(", ");
                }
                out.push_str(&format!("{key:?}: "));
                shown(value, out);
            }
            out.push('}');
        }
        Ipld::List(list) => {
            out.push('[');
            for (at, value) in list.iter().enumerate() {
                if at > 0 {
                    out.push_str(", ");
                }
                shown(value, out);
            }
            out.push(']');
        }
        Ipld::Bytes(bytes) => out.push_str(&format!("<{} bytes>", bytes.len())),
        Ipld::String(text) => out.push_str(&format!("{text:?}")),
        other => out.push_str(&format!("{other:?}")),
    }
}

/// Print the facts `rule` is stored as, and its body as data. Gives the
/// rule's entity and the bytes of its facts: every entity, attribute and
/// value once.
fn report(label: &str, rule: &DeductiveRule) -> Result<(String, usize)> {
    let mut written = Written::default();
    Statement::assert(rule, &mut written);
    let mut total = 0;
    for (of, the, is) in &written.0 {
        let bytes = of.len() + the.len() + size(is);
        total += bytes;
        println!(
            "STORED {label} fact ({of} {the} {}) = {} + {} + {} = {bytes} bytes",
            said(is),
            of.len(),
            the.len(),
            size(is)
        );
    }
    let body = rule.encode();
    let ipld: Ipld = serde_ipld_dagcbor::from_slice(&body)?;
    let mut text = String::new();
    shown(&ipld, &mut text);
    println!("STORED {label} body {} bytes: {text}", body.len());
    println!(
        "STORED {label} total {} facts, {total} bytes once, entity {}",
        written.0.len(),
        rule.this()
    );
    Ok((rule.this().to_string(), total))
}

/// The claims of the relations the port of the core form keeps the
/// facts of a form under (`tests/syntax_rules_engine.rs`, `PORT_CLAIMS`).
const PORT_CLAIMS: &str = r#"
(claim (:app.do/assert* any) :app.do.form/assert)
(claim (:app.do/retract* any) :app.do.form/retract)
(claim (:app.do/derive* any) :app.do.form/derive)
(claim (:app.do/writes* boolean) :app.do.form/writes)
(claim (:app.do/derives* boolean) :app.do.form/derives)
"#;

/// (a) The smallest: one pattern and one expansion
/// (`tests/syntax_rules_engine.rs`, `OVERDUE`).
const SMALLEST: &str = r#"(deduce (?f :syntax/expansion `(?t :todo/overdue true)) :name :app/overdue
  (?f :syntax/form `(app/overdue ?t)))"#;

/// (a) in another spelling: other names for its variables.
const SMALLEST_RENAMED: &str = r#"(deduce (?form :syntax/expansion `(?todo :todo/overdue true)) :name :app/overdue
  (?form :syntax/form `(app/overdue ?todo)))"#;

/// (a) with no name: the driver calls it by the reference of its form.
const SMALLEST_UNNAMED: &str = r#"(deduce (?f :syntax/expansion `(?t :todo/overdue true))
  (?f :syntax/form `(app/overdue ?t)))"#;

/// (a) with no name, in another spelling.
const SMALLEST_UNNAMED_RENAMED: &str = r#"(deduce (?form :syntax/expansion `(?todo :todo/overdue true))
  (?form :syntax/form `(app/overdue ?todo)))"#;

/// (b) A rest, and a template written once for each member: the port's
/// `app/assert-each` without its keyword pairs.
const EACH: &str = r#"(deduce (?f :syntax/expansion `(app/do {:effect #{... (assert ?fact)} :when #{... ?premise}}))
  :name :app/assert-each
  (?f :syntax/form `(app/assert-each #{... ?fact} ... ?premise)))"#;

/// (b) of the port as it is, with four premises: `app.do/induce`.
const INDUCE: &str = r#"(deduce (?f :syntax/induction* `(induce {:when #{... ?premises} :assert ?asserts :retract ?retracts}))
  :name :app.do/induce
  (?f :syntax/form `(app/do {:when #{... ?premises} ... ?keys}))
  (?f :app.do/writes* true)
  (?f :app.do/assert* (distinct ?asserts))
  (?f :app.do/retract* (distinct ?retracts)))"#;

/// `app.do/induce` in another spelling: other names, premises in the
/// opposite order.
const INDUCE_RESPELLED: &str = r#"(deduce (?form :syntax/induction* `(induce {:when #{... ?when} :assert ?a :retract ?r}))
  :name :app.do/induce
  (?form :app.do/retract* (distinct ?r))
  (?form :app.do/assert* (distinct ?a))
  (?form :app.do/writes* true)
  (?form :syntax/form `(app/do {:when #{... ?when} ... ?rest})))"#;

/// (c) Keyword pairs: the port's `app/assert-each` as it is.
const PAIRS: &str = r#"(deduce (?f :syntax/expansion `(app/do {:effect #{... (assert ?fact)} :when #{... ?premise} ... {?key ?value}}))
  :name :app/assert-each
  (?f :syntax/form `(app/assert-each #{... ?fact} ... {?key ?value} ... ?premise)))"#;

/// What `text`, one rule about syntax, is as written: its bytes as
/// text, and as the value the notation keeps a form as.
fn authored(label: &str, text: &str) -> Result<()> {
    let syntax = Syntax::try_from(&read(text)?[0])?;
    println!(
        "STORED {label} authored: {} bytes of text, {} bytes as the value of its form, {}",
        text.len(),
        syntax.encode()?.len(),
        syntax.entity()?
    );
    Ok(())
}

/// The entities of the ordinary rules `text` lowers to on the engine
/// alone, each reported.
fn lowered(label: &str, text: &str) -> Result<Vec<String>> {
    authored(label, text)?;
    let rules = Rules::read_by(&format!("{PORT_CLAIMS}\n{text}"), Eval::Engine)
        .map_err(|error| anyhow!("{label}: {error}"))?;
    for lowered in rules.lowered() {
        for (at, rule) in lowered.rules.iter().enumerate() {
            println!(
                "STORED {label} lowered rule {at} of {}: {rule}",
                lowered.name
            );
        }
    }
    let mut entities = Vec::new();
    let mut total = 0;
    for (at, rule) in rules.compiled().enumerate() {
        let (entity, bytes) = report(&format!("{label}/{at}"), rule)?;
        entities.push(entity);
        total += bytes;
    }
    println!(
        "STORED {label} sum: {} stored rules, {total} bytes once",
        entities.len()
    );
    entities.sort();
    Ok(entities)
}

#[test]
fn the_smallest_rule_about_syntax_as_stored_rules() -> Result<()> {
    let one = lowered("a", SMALLEST)?;
    let other = lowered("a-renamed", SMALLEST_RENAMED)?;
    assert_eq!(
        one, other,
        "a named rule in two spellings lowers to one set of entities"
    );
    Ok(())
}

#[test]
fn an_unnamed_rule_in_two_spellings() -> Result<()> {
    let one = lowered("a-unnamed", SMALLEST_UNNAMED)?;
    let other = lowered("a-unnamed-renamed", SMALLEST_UNNAMED_RENAMED)?;
    println!(
        "STORED a-unnamed two spellings one set of entities: {}",
        one == other
    );
    Ok(())
}

#[test]
fn a_rest_and_a_template_for_each_member() -> Result<()> {
    lowered("b", EACH)?;
    let one = lowered("b-induce", INDUCE)?;
    let other = lowered("b-induce-respelled", INDUCE_RESPELLED)?;
    println!(
        "STORED b-induce two spellings one set of entities: {}",
        one == other
    );
    Ok(())
}

#[test]
fn keyword_pairs() -> Result<()> {
    lowered("c", PAIRS)?;
    Ok(())
}

/// The todo fixture's claims, its concept and one ordinary rule over
/// them (`tests/fixtures/todo.clj`, lines 8 to 10 and 44; the rule is
/// `tests/retract_rule.rs`'s, over the fixture's relations).
const ORDINARY: &str = r#"
(claim (:todo/text text) :xyz.todo/text)
(claim (:todo/state [:open :done]) :xyz.todo/state)
(claim (:todo/loud text) :xyz.todo.loud/text)
(concept (?t :todo/pending {:text ?x})
  (?t :todo/text ?x :todo/state :open))
(deduce (?t :todo/loud ?x) (?t :todo/text ?x))
"#;

/// What a claim, a concept and an ordinary rule leave on a branch: every
/// fact under `dialog.`, with its bytes.
#[tokio::test]
async fn a_claim_a_concept_and_a_rule_as_stored() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut analyzer = Analyzer::new()?;
    let checked = check(&mut analyzer, ORDINARY);
    for step in checked.steps() {
        match step {
            Step::Deduce(rule) => {
                report("ordinary-rule", rule)?;
            }
            other => println!("STORED ordinary step {other:?}"),
        }
    }
    apply(&branch, &checked, &operator)
        .await
        .map_err(|error| anyhow!("{error:?}"))?;
    let facts: Vec<Fact> = branch
        .claims()
        .select(Selector::new().the_starting_with("dialog."))
        .to_owned()
        .perform(&operator)
        .await?
        .try_collect()
        .await?;
    let mut total = 0;
    let mut lines = Vec::new();
    for fact in &facts {
        let (of, the) = (fact.of.to_string(), fact.the.to_string());
        let bytes = of.len() + the.len() + size(&fact.is);
        total += bytes;
        lines.push(format!(
            "STORED branch fact ({of} {the} {}) = {bytes} bytes",
            said(&fact.is)
        ));
    }
    lines.sort();
    for line in lines {
        println!("{line}");
    }
    println!(
        "STORED branch total {} facts under dialog., {total} bytes once",
        facts.len()
    );
    Ok(())
}

/// Two members of a set in a pattern, written in either order with
/// other names: #1189 asks that these be one identity.
const SET_ONE: &str = r#"(deduce (?f :syntax/expansion `(app/both ?a ?b)) :name :app/pair
  (?f :syntax/form `(app/pair #{(first ?a) (second ?b)})))"#;
const SET_OTHER: &str = r#"(deduce (?g :syntax/expansion `(app/both ?x ?y)) :name :app/pair
  (?g :syntax/form `(app/pair #{(second ?y) (first ?x)})))"#;

/// Two members a labelling cannot tell apart but by what the template
/// does with them.
const ALIKE_ONE: &str = r#"(deduce (?f :syntax/expansion `(app/both ?a ?b)) :name :app/alike
  (?f :syntax/form `(app/alike #{(item ?a) (item ?b)})))"#;
const ALIKE_OTHER: &str = r#"(deduce (?f :syntax/expansion `(app/both ?b ?a)) :name :app/alike
  (?f :syntax/form `(app/alike #{(item ?a) (item ?b)})))"#;

/// Two named parts of a pattern, written in either order.
const KEYS_ONE: &str = r#"(deduce (?f :syntax/expansion `(app/done ?w ?e)) :name :app/opt
  (?f :syntax/form `(app/opt {:when ?w :effect ?e})))"#;
const KEYS_OTHER: &str = r#"(deduce (?f :syntax/expansion `(app/done ?when ?effect)) :name :app/opt
  (?f :syntax/form `(app/opt {:effect ?effect :when ?when})))"#;

/// Whether two spellings lower to one set of entities, said and not
/// asserted: the document reports what is so.
fn compared(label: &str, one: &str, other: &str) {
    match (
        lowered(label, one),
        lowered(&format!("{label}-other"), other),
    ) {
        (Ok(one), Ok(other)) => println!(
            "STORED {label} two spellings one set of entities: {} ({} and {} rules)",
            one == other,
            one.len(),
            other.len()
        ),
        (one, other) => println!(
            "STORED {label} not lowered: {:?} / {:?}",
            one.err().map(|error| error.to_string()),
            other.err().map(|error| error.to_string())
        ),
    }
}

#[test]
fn members_and_keys_in_either_order() {
    compared("set-order", SET_ONE, SET_OTHER);
    compared("set-alike", ALIKE_ONE, ALIKE_OTHER);
    compared("key-order", KEYS_ONE, KEYS_OTHER);
}

/// What ordinary definitions come to as the value the notation keeps a
/// form as: the size option C of the document would store, before any
/// canonical respelling.
#[test]
fn ordinary_forms_as_values() -> Result<()> {
    authored(
        "form-rule",
        "(deduce (?t :todo/loud ?x) (?t :todo/text ?x))",
    )?;
    authored("form-claim", "(claim (:todo/text text) :xyz.todo/text)")?;
    authored(
        "form-concept",
        "(concept (?t :todo/pending {:text ?x})\n  (?t :todo/text ?x :todo/state :open))",
    )?;
    Ok(())
}

/// A source map as the document proposes it, in dag-cbor: the names as
/// written by their stored names, the order of the premises as written,
/// each short name with what it resolved to, and a span of columns for
/// each premise and conclusion.
fn map_bytes(label: &str, map: serde_json::Value) -> Result<()> {
    let bytes = serde_ipld_dagcbor::to_vec(&map)?;
    println!("STORED {label} proposed source map: {} bytes", bytes.len());
    Ok(())
}

#[test]
fn proposed_source_maps() -> Result<()> {
    use serde_json::json;
    map_bytes(
        "a",
        json!({
            "format": 1,
            "names": {"~0": "f", "~2": "t"},
            "when": [0],
            "assert": [0],
            "references": {"syntax/form": "the:placeholder-of-forty-four-characters-in-base58",
                           "syntax/expansion": "the:placeholder-of-forty-four-characters-in-base58"},
            "name": "app/overdue",
            "spans": {"assert": [[8, 54]], "when": [[78, 113]]},
        }),
    )?;
    map_bytes(
        "b-induce",
        json!({
            "format": 1,
            "names": {"~0": "f", "~1": "premises", "~2": "asserts", "~3": "retracts", "~4": "keys"},
            "when": [3, 0, 1, 2],
            "assert": [0],
            "references": {"syntax/form": "the:placeholder-of-forty-four-characters-in-base58",
                           "syntax/induction*": "the:placeholder-of-forty-four-characters-in-base58",
                           "app.do/writes*": "the:placeholder-of-forty-four-characters-in-base58",
                           "app.do/assert*": "the:placeholder-of-forty-four-characters-in-base58",
                           "app.do/retract*": "the:placeholder-of-forty-four-characters-in-base58"},
            "name": "app.do/induce",
            "spans": {"assert": [[8, 104]], "when": [[131, 192], [195, 220], [223, 265], [268, 307]]},
        }),
    )?;
    map_bytes(
        "c",
        json!({
            "format": 1,
            "names": {"~0": "f", "~1": "fact", "~2": "premise", "~3": "key", "~4": "value"},
            "when": [0],
            "assert": [0],
            "references": {"syntax/form": "the:placeholder-of-forty-four-characters-in-base58",
                           "syntax/expansion": "the:placeholder-of-forty-four-characters-in-base58"},
            "name": "app/assert-each",
            "spans": {"assert": [[8, 120]], "when": [[150, 221]]},
        }),
    )?;
    Ok(())
}
