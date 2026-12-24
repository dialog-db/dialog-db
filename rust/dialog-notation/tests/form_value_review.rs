//! A review of `design/macros/form-value-design.md` and
//! `design/macros/claim-stored-form.md`, at `b86868e7`: the cases their
//! prototype (`tests/form_value.rs`) does not run, or prints and does not
//! assert. The findings are in `design/macros/reviews/form-value-review.md`;
//! each names its test here. The last five tests are a second pass, of
//! the document at `1c17e0aa`; the copied helpers are still the
//! prototype's at `b86868e7`.
//!
//! Nothing in the crates is changed. The helpers down to [`pattern`] are
//! the prototype's own, copied, since a test file cannot use another's
//! private functions: [`plain`] is the proposed value of a form and
//! [`back`] the form a value reads back as.
//!
//! A test whose name says `today` asserts what the code does now, and
//! one whose name says what is lost or told apart asserts a fault of the
//! proposal as the prototype has it. None of them is a wish: each passes
//! on this branch.
//!
//! Run: `cargo test -p dialog-notation --test form_value_review -- --test-threads=1`
//!
//! Native only: these compare values, bytes and entities, which do not
//! differ in the browser. No test here covers the browser: they are
//! cases for a design, not tests of what the crates do.
#![cfg(not(target_arch = "wasm32"))]

use std::collections::{BTreeMap, BTreeSet};
use std::str::FromStr;

use anyhow::{Result, anyhow, bail};
use dialog_corpus::{Composite, Relation, Value};
use dialog_notation::syntax_rules::{Eval, Rules};
use dialog_notation::{Analyzer, Step, Syntax, check, read};
use dialog_query::rule::canonical::{Atom, labelling};
use dialog_query::{Any, DeductiveRule, ListPattern, MapPattern, Match, Pattern, Term};
use ipld_core::ipld::Ipld;

/// A form as a reader that gives plain data would give it.
#[derive(Clone, Debug, PartialEq)]
enum Node {
    /// `"text"`, `42`, `true`, `:open`, `todo:1`.
    Constant(Value),
    /// `app/overdue`, `deduce`, `+`, `...`.
    Word(String),
    /// `?name`.
    Variable(String),
    /// `_`.
    Blank,
    /// `[a b]`.
    List(Vec<Node>),
    /// `{key value}`. A field name `:a` is the text it is in data.
    Map(Vec<(Node, Node)>),
    /// `#{a b}`.
    Set(Vec<Node>),
    /// `(operator part …)`, the operator first. `... form` is the
    /// application of the word `...` to the form.
    Apply(Vec<Node>),
}

/// A relation written on a form with `@key value`: where the form
/// stands in the top form, the key and the value.
type Relations = Vec<(String, String, Node)>;

/// The node `syntax` is, with the relations written on it and inside it
/// taken out into `relations`.
fn node(syntax: &Syntax, path: &str, relations: &mut Relations) -> Node {
    match syntax {
        Syntax::Constant(value) => Node::Constant(value.clone()),
        Syntax::Reference(name) => Node::Word(name.clone()),
        Syntax::Variable(name) => Node::Variable(name.clone()),
        Syntax::Blank => Node::Blank,
        Syntax::Tuple(items) => Node::List(
            items
                .iter()
                .enumerate()
                .map(|(at, item)| node(item, &format!("{path}/{at}"), relations))
                .collect(),
        ),
        Syntax::Map(entries) => {
            let set = !entries.is_empty()
                && entries
                    .iter()
                    .all(|(key, _)| matches!(key, Syntax::Reference(name) if name.is_empty()));
            if set {
                // The reader gives `#{}` as a set of one blank member.
                if let [(_, Syntax::Blank)] = entries.as_slice() {
                    return Node::Set(Vec::new());
                }
                return Node::Set(
                    entries
                        .iter()
                        .enumerate()
                        .map(|(at, (_, member))| node(member, &format!("{path}/#{at}"), relations))
                        .collect(),
                );
            }
            Node::Map(
                entries
                    .iter()
                    .map(|(key, value)| {
                        let key = match key {
                            Syntax::Reference(name) if name != "..." => {
                                Node::Constant(Value::String(name.clone()))
                            }
                            other => node(other, &format!("{path}/key"), relations),
                        };
                        let at = format!("{path}/{}", shown_node(&key));
                        (key, node(value, &at, relations))
                    })
                    .collect(),
            )
        }
        Syntax::Application(operator, operand) => {
            let mut parts = vec![node(operator, &format!("{path}/0"), relations)];
            let mut items = operand.items.iter();
            while let Some(item) = items.next() {
                // `@key value` is a relation on this form, not a part.
                if let Syntax::Reference(word) = item
                    && let Some(key) = word.strip_prefix('@')
                    && !key.is_empty()
                    && let Some(value) = items.next()
                {
                    let value = node(value, &format!("{path}/@{key}"), relations);
                    relations.push((path.to_string(), key.to_string(), value));
                    continue;
                }
                let at = format!("{path}/{}", parts.len());
                parts.push(node(item, &at, relations));
            }
            // The reader gives a call's one struct as named parts; with
            // labels dropped it is the struct, one part.
            if !operand.terms.is_empty() {
                let at = format!("{path}/{}", parts.len());
                parts.push(Node::Map(
                    operand
                        .terms
                        .iter()
                        .map(|(label, term)| {
                            let key = if label == "..." {
                                Node::Word(label.clone())
                            } else {
                                Node::Constant(Value::String(label.clone()))
                            };
                            (key, node(term, &format!("{at}/{label}"), relations))
                        })
                        .collect(),
                ));
            }
            Node::Apply(parts)
        }
    }
}

/// The node `text` reads as, and the relations written on it.
fn form(text: &str) -> Result<(Node, Relations)> {
    let forms = read(text)?;
    let syntax = Syntax::try_from(forms.first().ok_or_else(|| anyhow!("a form"))?)?;
    let mut relations = Vec::new();
    let node = node(&syntax, "", &mut relations);
    Ok((node, relations))
}

fn tree(text: &str) -> Result<Syntax> {
    let forms = read(text)?;
    Ok(Syntax::try_from(
        forms.first().ok_or_else(|| anyhow!("a form"))?,
    )?)
}

/// Which of the two sequences the notation writes is the plain list.
#[derive(Clone, Copy, PartialEq)]
enum Layout {
    /// Proposed: `[a b]` is the list, as in data; `(f a)` is marked.
    Proposed,
    /// The other choice: `(f a)` is the list; `[a b]` is marked.
    CallIsList,
}

/// The symbol a word is: itself where it has a domain, of no domain
/// otherwise, as `data::symbol` in the crate has it.
fn symbol(name: &str) -> Result<Value> {
    let domain = name
        .split_once('/')
        .is_some_and(|(domain, _)| !domain.is_empty());
    let spelled = if domain {
        name.to_string()
    } else {
        format!("/{name}")
    };
    Ok(Value::Symbol(Relation::from_str(&spelled).map_err(
        |error| anyhow!("`{name}` is no symbol: {error}"),
    )?))
}

/// The one key of the map an application is: a symbol no word, variable
/// or key can be, since `(` and `)` never stand inside a word.
fn mark() -> Value {
    symbol("()").expect("a symbol")
}

/// The one key of the map a tuple is under [`Layout::CallIsList`].
fn tuple_mark() -> Value {
    symbol("[]").expect("a symbol")
}

fn composite(made: Result<Composite, dialog_corpus::CompositeError>) -> Result<Value> {
    Ok(Value::from(made.map_err(|error| anyhow!("{error}"))?))
}

/// The proposed value of `node`.
fn plain(node: &Node, layout: Layout) -> Result<Value> {
    let each = |nodes: &[Node]| -> Result<Vec<Value>> {
        nodes.iter().map(|node| plain(node, layout)).collect()
    };
    match node {
        Node::Constant(value) => Ok(value.clone()),
        Node::Word(name) => symbol(name),
        Node::Variable(name) => symbol(&format!("?{name}")),
        Node::Blank => symbol("_"),
        Node::List(items) => match layout {
            Layout::Proposed => composite(Composite::list(each(items)?)),
            Layout::CallIsList => {
                let items = composite(Composite::list(each(items)?))?;
                composite(Composite::map([(tuple_mark(), items)]))
            }
        },
        Node::Apply(parts) => match layout {
            Layout::Proposed => {
                let parts = composite(Composite::list(each(parts)?))?;
                composite(Composite::map([(mark(), parts)]))
            }
            Layout::CallIsList => composite(Composite::list(each(parts)?)),
        },
        Node::Set(members) => composite(Composite::set(each(members)?)),
        Node::Map(entries) => {
            let mut held = Vec::with_capacity(entries.len());
            for (key, value) in entries {
                let key = plain(key, layout)?;
                if matches!(key, Value::Composite(_)) {
                    bail!("a struct's key that is a list, a struct or a form: no map holds one");
                }
                held.push((key, plain(value, layout)?));
            }
            composite(Composite::map(held))
        }
    }
}

/// The form a proposed value is: the reading back of [`plain`] under
/// [`Layout::Proposed`]. Every value is some form.
fn back(value: &Value) -> Node {
    match value {
        Value::Symbol(relation) => {
            let spelled = relation.as_str();
            let name = spelled.strip_prefix('/').unwrap_or(spelled);
            if name == "_" {
                Node::Blank
            } else if let Some(variable) = name.strip_prefix('?') {
                Node::Variable(variable.to_string())
            } else {
                Node::Word(name.to_string())
            }
        }
        Value::Composite(composite) if composite.is_list() => {
            Node::List(composite.items().map(|item| back(&item)).collect())
        }
        Value::Composite(composite) if composite.is_set() => {
            Node::Set(composite.items().map(|item| back(&item)).collect())
        }
        Value::Composite(composite) => {
            let entries: Vec<(Value, Value)> = composite.entries().collect();
            if let [(key, Value::Composite(parts))] = entries.as_slice()
                && *key == mark()
                && parts.is_list()
            {
                return Node::Apply(parts.items().map(|part| back(&part)).collect());
            }
            Node::Map(
                entries
                    .iter()
                    .map(|(key, value)| (back(key), back(value)))
                    .collect(),
            )
        }
        constant => Node::Constant(constant.clone()),
    }
}

/// A value said in the notation's own marks: a symbol bare, an entity
/// that is a keyword as `:name`.
fn shown(value: &Value) -> String {
    match value {
        Value::Symbol(relation) => {
            let spelled = relation.as_str();
            spelled.strip_prefix('/').unwrap_or(spelled).to_string()
        }
        Value::Entity(entity) => match entity.as_str().strip_suffix(':') {
            Some(name) => format!(":{name}"),
            None => entity.as_str().to_string(),
        },
        Value::String(text) => format!("{text:?}"),
        Value::Boolean(flag) => flag.to_string(),
        Value::UnsignedInt(natural) => natural.to_string(),
        Value::SignedInt(integer) => integer.to_string(),
        Value::Float(float) => float.to_string(),
        Value::Composite(composite) if composite.is_list() => format!(
            "[{}]",
            composite
                .items()
                .map(|item| shown(&item))
                .collect::<Vec<_>>()
                .join(" ")
        ),
        Value::Composite(composite) if composite.is_set() => format!(
            "#{{{}}}",
            composite
                .items()
                .map(|item| shown(&item))
                .collect::<Vec<_>>()
                .join(" ")
        ),
        Value::Composite(composite) => format!(
            "{{{}}}",
            composite
                .entries()
                .map(|(key, value)| format!("{} {}", shown(&key), shown(&value)))
                .collect::<Vec<_>>()
                .join(" ")
        ),
        other => format!("{other:?}"),
    }
}

fn shown_node(node: &Node) -> String {
    plain(node, Layout::Proposed)
        .map(|value| shown(&value))
        .unwrap_or_else(|error| format!("<{error}>"))
}

/// How a rule's pattern over a form is made for the engine.
#[derive(Default)]
struct Made {
    /// How many set patterns were written as the list pattern that
    /// stands for them: the engine has no set pattern.
    sets: usize,
}

fn variable(name: &str) -> Term<Any> {
    Term::<Any>::var(name.to_string())
}

/// The engine's pattern for the form `node` under a layout: what a
/// premise takes the form's value apart by, and what a conclusion
/// builds. A word is the symbol it is, a variable the rule's variable.
fn pattern(node: &Node, layout: Layout, made: &mut Made) -> Result<Pattern> {
    let sequence = |items: &[Node], made: &mut Made| -> Result<ListPattern> {
        let run = items.iter().position(
            |item| matches!(item, Node::Apply(parts) if parts.first() == Some(&Node::Word("...".into()))),
        );
        let each = |items: &[Node], made: &mut Made| -> Result<Vec<Pattern>> {
            items
                .iter()
                .map(|item| pattern(item, layout, made))
                .collect()
        };
        let Some(at) = run else {
            return Ok(ListPattern::new(each(items, made)?));
        };
        let Node::Apply(parts) = &items[at] else {
            bail!("a run");
        };
        let [_, taken] = parts.as_slice() else {
            bail!("`...` takes one form");
        };
        let list = ListPattern::new(each(&items[..at], made)?);
        let list = match taken {
            Node::Variable(name) => list.with_run(variable(name)),
            Node::Blank => list.with_run(Term::blank()),
            other => list.with_each(pattern(other, layout, made)?),
        };
        Ok(match items[at + 1..].is_empty() {
            true => list,
            false => list.with_after(each(&items[at + 1..], made)?),
        })
    };
    let under = |key: Value, list: ListPattern| -> Result<Pattern> {
        Ok(MapPattern::new([(key, Pattern::from(list))])
            .map_err(|error| anyhow!("{error}"))?
            .into())
    };
    Ok(match node {
        Node::Constant(value) => value.clone().into(),
        Node::Word(name) => symbol(name)?.into(),
        Node::Variable(name) => variable(name).into(),
        Node::Blank => Term::<Any>::blank().into(),
        Node::List(items) => match layout {
            Layout::Proposed => sequence(items, made)?.into(),
            Layout::CallIsList => under(tuple_mark(), sequence(items, made)?)?,
        },
        Node::Apply(parts) => match layout {
            Layout::Proposed => under(mark(), sequence(parts, made)?)?,
            Layout::CallIsList => sequence(parts, made)?.into(),
        },
        Node::Set(members) => {
            made.sets += 1;
            sequence(members, made)?.into()
        }
        Node::Map(entries) => {
            let mut named = Vec::new();
            let mut rest = None;
            for (key, value) in entries {
                match (key, value) {
                    (Node::Word(word), Node::Variable(name)) if word == "..." => {
                        rest = Some(variable(name));
                    }
                    (Node::Word(word), Node::Blank) if word == "..." => {
                        rest = Some(Term::blank());
                    }
                    (Node::Constant(key), value) => {
                        named.push((key.clone(), pattern(value, layout, made)?));
                    }
                    _ => bail!("an entry the engine's map pattern has no place for: {key:?}"),
                }
            }
            let map = MapPattern::new(named).map_err(|error| anyhow!("{error}"))?;
            match rest {
                Some(rest) => map.with_rest(rest),
                None => map,
            }
            .into()
        }
    })
}

const CLAIMS: &str = "(claim (:thing/size integer) :xyz.thing/size)\n\
                      (claim (:thing/kind entity) :xyz.thing/kind)\n\
                      (claim (:thing/other entity) :xyz.thing/other)\n\
                      (claim (:thing/big boolean) :xyz.thing/big)\n\
                      (claim (:thing/code any) :xyz.thing/code)\n\
                      (claim (:thing/label text) :xyz.thing/label)\n";

/// The ordinary rule of the document's part 7.
const ORDINARY: &str = "(deduce (?x :thing/big true) (?x :thing/size ?n) (?x :thing/kind :small))";

/// What a document of [`CLAIMS`] and `text` compiles to.
fn checked(text: &str) -> Result<Vec<Step>> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&mut analyzer, &format!("{CLAIMS}{text}"));
    if let Some(refused) = checked.refusals().next() {
        bail!("refused: {}", refused.message);
    }
    Ok(checked.steps().to_vec())
}

/// The one rule `text` defines, as the engine compiled it.
fn rule(text: &str) -> Result<DeductiveRule> {
    checked(text)?
        .into_iter()
        .find_map(|step| match step {
            Step::Deduce(rule) => Some(*rule),
            _ => None,
        })
        .ok_or_else(|| anyhow!("{text} defines no rule"))
}

/// The entity of the one rule `text` defines.
fn entity(text: &str) -> Result<String> {
    Ok(rule(text)?.this().to_string())
}

/// Why `text` is refused.
fn refusal(text: &str) -> Result<String> {
    match checked(text) {
        Ok(_) => bail!("{text} is not refused"),
        Err(error) => Ok(error.to_string()),
    }
}

/// The value of the one fact `text` asserts.
fn asserted(text: &str) -> Result<Value> {
    checked(text)?
        .into_iter()
        .find_map(|step| match step {
            Step::Assert(statement) => statement.with.first().map(|held| held.is.clone()),
            _ => None,
        })
        .ok_or_else(|| anyhow!("{text} asserts no fact"))
}

/// A stored body as JSON, and the body a JSON text says.
fn json(body: &[u8]) -> Result<String> {
    let ipld: Ipld = serde_ipld_dagcbor::from_slice(body)?;
    Ok(serde_json::to_string(&ipld)?)
}

fn body_of(json: &str) -> Result<Vec<u8>> {
    let ipld: Ipld = serde_json::from_str(json)?;
    Ok(serde_ipld_dagcbor::to_vec(&ipld)?)
}

fn decoded(body: &[u8]) -> Result<DeductiveRule> {
    DeductiveRule::decode(body).map_err(|error| anyhow!("{error}"))
}

/// The proposed value of the form `text` reads as.
fn valued(text: &str) -> Result<Value> {
    plain(&form(text)?.0, Layout::Proposed)
}

fn bytes(value: &Value) -> Result<Vec<u8>> {
    match value {
        Value::Composite(composite) => Ok(composite.to_bytes().into_owned()),
        other => bail!("{other:?} is no composite"),
    }
}

fn list(items: impl IntoIterator<Item = Value>) -> Result<Value> {
    composite(Composite::list(items))
}

/// Part 1, the row "the value a form is": a quoted form where a value
/// stands is today's value of the form (`compile.rs`, "the form as
/// data"), so an ordinary rule that holds one stores that value in its
/// body, and its entity follows it. The same line is on
/// `feat/notation-integration`.
#[test]
fn a_quoted_form_in_an_ordinary_rule_is_todays_value_in_its_body_and_its_entity() -> Result<()> {
    let text = "(deduce (?x :thing/code '(f ?y)) (?x :thing/size ?n))";
    let body: Ipld = serde_ipld_dagcbor::from_slice(&rule(text)?.encode())?;
    let Ipld::Map(envelope) = &body else {
        bail!("a body is a map");
    };
    let Some(Ipld::Map(held)) = envelope.get("rule") else {
        bail!("a body holds a rule");
    };
    let Some(Ipld::List(writes)) = held.get("deduce") else {
        bail!("a rule holds its writes");
    };
    let Some(Ipld::Map(write)) = writes.first() else {
        bail!("a write");
    };
    let Some(Ipld::Map(constant)) = write.get("is") else {
        bail!("a write's value");
    };
    let Some(Ipld::Bytes(stored)) = constant.get("composite:map") else {
        bail!("the value is no composite: {constant:?}");
    };
    // The bytes the body holds are today's value of the form, the map
    // of `operator`, `operand`, `items` and `terms`.
    assert_eq!(*stored, bytes(&tree("(f ?y)")?.value()?)?);
    assert_ne!(*stored, bytes(&valued("(f ?y)")?)?);
    // And the rule is named by it: another form, another rule.
    assert_ne!(
        entity(text)?,
        entity("(deduce (?x :thing/code '(f ?z)) (?x :thing/size ?n))")?
    );
    Ok(())
}

/// The same of a fact: `(assert (e :a '(f ?y)))` writes today's value of
/// the form to the store, where a later release has to read it.
#[test]
fn a_quoted_form_asserted_is_todays_value_in_a_stored_fact() -> Result<()> {
    let stored = asserted("(assert (thing:1 :thing/code '(f ?y)))")?;
    assert_eq!(stored, tree("(f ?y)")?.value()?);
    assert_ne!(stored, valued("(f ?y)")?);
    Ok(())
}

/// And an ordinary rule takes such a value apart by the keys of today's
/// value, which its body then names: `operator`, `type`, `application:`.
#[test]
fn an_ordinary_rule_reads_todays_value_of_a_form_by_its_keys() -> Result<()> {
    let body = json(
        &rule(
            "(deduce (?x :thing/big true) \
             (?x :thing/code {:type :application :operator {:name ?n ... _} ... _}))",
        )?
        .encode(),
    )?;
    for held in [
        r#"{"text:":"operator"}"#,
        r#"{"text:":"type"}"#,
        r#"{"entity:":"application:"}"#,
    ] {
        assert!(body.contains(held), "{body} holds {held}");
    }
    Ok(())
}

/// Part 1's first sentence holds: the entity is of the rule's canonical
/// spelling and not of the bytes it was read from. Five bodies of one
/// rule, none of them the bytes the engine writes, are one entity and
/// encode to one body.
#[test]
fn one_rule_read_from_five_bodies_is_one_entity() -> Result<()> {
    let written = rule(ORDINARY)?;
    let canonical = json(&written.encode())?;
    let of = r#","type":{"type":{"entity":{}}}"#;
    let blank = r#"{"?":{"type":{"type":{"int":{}}}}}"#;
    assert!(canonical.contains(of) && canonical.contains(blank) && canonical.contains("~0"));
    let size = canonical
        .find(r#"{"assert":{"cardinality":"one","the":{"symbol:":"xyz.thing/size"}}"#)
        .ok_or_else(|| anyhow!("the premise over the size"))?;
    let kind = canonical
        .find(r#",{"assert":{"cardinality":"one","the":{"symbol:":"xyz.thing/kind"}}"#)
        .ok_or_else(|| anyhow!("the premise over the kind"))?;
    let end = canonical.len() - "]}}".len();
    let exchanged = format!(
        "{}{},{}{}",
        &canonical[..size],
        &canonical[kind + 1..end],
        &canonical[size..kind],
        &canonical[end..]
    );
    for (label, respelled) in [
        ("an author's name", canonical.replace("~0", "thing")),
        ("a plain number", canonical.replace("~0", "0")),
        ("the entity's type left out", canonical.replace(of, "")),
        (
            "a name for the variable used once",
            canonical.replace(blank, r#"{"?":{"name":"n","type":{"type":{"int":{}}}}}"#),
        ),
        ("the premises exchanged", exchanged),
    ] {
        let given = body_of(&respelled)?;
        assert_ne!(given, written.encode(), "{label}: other bytes");
        let read = decoded(&given)?;
        assert_eq!(read.this(), written.this(), "{label}: one entity");
        assert_eq!(read.encode(), written.encode(), "{label}: one body");
    }
    Ok(())
}

/// Missing from part 1's table: the type a claim gives a relation is in
/// the entity, and the engine cannot put it back. The same text under a
/// claim of `integer` and of `any` is two rules, and the body the
/// engine is given without the type is the second of them.
#[test]
fn the_type_a_claim_gives_is_in_the_entity_and_the_engine_does_not_derive_it() -> Result<()> {
    let typed = rule(ORDINARY)?;
    let untyped = {
        let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        let claims = CLAIMS.replace("(:thing/size integer)", "(:thing/size any)");
        let checked = check(&mut analyzer, &format!("{claims}{ORDINARY}"));
        checked
            .steps()
            .iter()
            .find_map(|step| match step {
                Step::Deduce(rule) => Some(rule.this().to_string()),
                _ => None,
            })
            .ok_or_else(|| anyhow!("a rule"))?
    };
    assert_ne!(typed.this().to_string(), untyped);
    let stripped =
        json(&typed.encode())?.replace(r#"{"?":{"type":{"type":{"int":{}}}}}"#, r#"{"?":{}}"#);
    let read = decoded(&body_of(&stripped)?)?;
    assert_eq!(read.this().to_string(), untyped);
    assert_eq!(
        json(&read.encode())?,
        stripped,
        "nothing puts the type back"
    );
    // A write's type is in it too.
    let unwritten = json(&typed.encode())?.replace(r#""as":"boolean:","#, "");
    assert_ne!(decoded(&body_of(&unwritten)?)?.this(), typed.this());
    Ok(())
}

/// Part 2 prints this and asserts nothing: given as stored bodies, with
/// no notation before the engine, a constant in the head and the same
/// constant tied to the head by an equality, either way round, are
/// three rules on this branch.
#[test]
fn the_engine_alone_given_a_constant_by_an_equality_names_three_rules_today() -> Result<()> {
    let body = |kind: &str, more: &str| {
        body_of(&format!(
            r#"{{"format":6,"rule":{{"deduce":[{{"attribute":{{"cardinality":"one","the":"xyz.thing/kind"}},"is":{kind},"of":{{"?":{{"name":"x"}}}}}}],"when":[{{"assert":{{"cardinality":"one","the":{{"symbol:":"xyz.thing/size"}}}},"where":{{"is":{{"?":{{"name":"n"}}}},"of":{{"?":{{"name":"x"}}}}}}}}{more}]}}}}"#
        ))
    };
    let small = r#"{"text:":"small"}"#;
    let k = r#"{"?":{"name":"k"}}"#;
    let equal =
        |this: &str, is: &str| format!(r#",{{"assert":"==","where":{{"is":{is},"this":{this}}}}}"#);
    let entities: BTreeSet<String> = [
        body(small, "")?,
        body(k, &equal(k, small))?,
        body(k, &equal(small, k))?,
    ]
    .iter()
    .map(|body| Ok(decoded(body)?.this().to_string()))
    .collect::<Result<_>>()?;
    assert_eq!(entities.len(), 3);
    Ok(())
}

/// Part 6's table, its rows of one entity, asserted (the prototype
/// prints them), with the spellings the brief asks about that it does
/// not list: a variable used once against a blank, at a premise and
/// inside a pattern; a premise written twice; premises under `unless`
/// exchanged; two variables tied by an equality against one; the entity
/// a constant by an equality; `this` for a name; the canonical names
/// themselves for names; a number written two ways.
#[test]
fn spellings_of_one_rule_that_are_one_entity_today() -> Result<()> {
    let one = |label: &str, spellings: &[&str]| -> Result<()> {
        let entities: BTreeSet<String> = spellings
            .iter()
            .map(|text| entity(text))
            .collect::<Result<_>>()?;
        assert_eq!(entities.len(), 1, "{label}: {entities:?}");
        Ok(())
    };
    one(
        "the ordinary rule",
        &[
            ORDINARY,
            "(deduce (?thing :thing/big true) (?thing :thing/kind :small) (?thing :thing/size ?size))",
            "(deduce {:when #{(?x :thing/size ?n) (?x :thing/kind :small)} :assert #{(?x :thing/big true)}})",
            "(deduce (?1 :thing/big true) (?1 :thing/size ?0) (?1 :thing/kind :small))",
            "(deduce (?~1 :thing/big true) (?~1 :thing/size ?~0) (?~1 :thing/kind :small))",
            "(deduce (?this :thing/big true) (?this :thing/size ?n) (?this :thing/kind :small))",
            "(deduce (?x :thing/big true) (?x :thing/size _) (?x :thing/kind :small))",
            "(deduce (?x :thing/big true) (?x :thing/size ?n) (?x :thing/size ?m) (?x :thing/kind :small))",
            "(deduce (?x :thing/big true) (?x :thing/size ?n) (?x :thing/kind ?k) (?k = :small))",
            "(deduce (?x :thing/big true) (?x :thing/size ?n) (?x :thing/kind ?k) (:small = ?k))",
            "(deduce (?x :thing/big ?b) (?x :thing/size ?n) (?x :thing/kind :small) (?b = true))",
        ],
    )?;
    one(
        "premises under `unless`, exchanged",
        &[
            "(deduce (?x :thing/big true) (?x :thing/size ?n) (unless (?x :thing/kind :small)) (unless (?x :thing/other :o)))",
            "(deduce (?y :thing/big true) (unless (?y :thing/other :o)) (unless (?y :thing/kind :small)) (?y :thing/size ?m))",
        ],
    )?;
    one(
        "two variables tied by an equality",
        &[
            "(deduce (?x :thing/big true) (?x :thing/kind ?k) (?x :thing/other ?k))",
            "(deduce (?x :thing/big true) (?x :thing/kind ?k) (?x :thing/other ?j) (?k = ?j))",
            "(deduce (?x :thing/big true) (?x :thing/kind ?k) (?x :thing/other ?j) (?j = ?k))",
        ],
    )?;
    one(
        "the entity a constant by an equality",
        &[
            "(deduce (thing:1 :thing/big true) (thing:1 :thing/size ?n) (?n > 3))",
            "(deduce (?x :thing/big true) (?x :thing/size ?n) (?n > 3) (?x = thing:1))",
        ],
    )?;
    one(
        "a number written two ways",
        &[
            "(deduce (?x :thing/big true) (?x :thing/size 1))",
            "(deduce (?x :thing/big true) (?x :thing/size 1.0))",
        ],
    )?;
    one(
        "inside a pattern: a variable used once, a rest, the order of fields",
        &[
            "(deduce (?x :thing/big true) (?x :thing/code {:a ?a :b 1 ... _}))",
            "(deduce (?x :thing/big true) (?x :thing/code {:b 1 :a _ ... ?rest}))",
            "(deduce (?x :thing/big true) (?x :thing/code {:a _ :b 1}))",
        ],
    )?;
    Ok(())
}

/// Spellings of one rule that are two entities today and that part 6
/// did not list at `d0d7ae71`. The first two say one thing with a
/// formula's sides exchanged. The third is a number tied by an
/// equality, which a `deduce` keeps and compares on purpose (#1145): the
/// review first read it as the lifting not reaching a variable inside a
/// pattern, which was wrong (see
/// `a_keyword_tied_inside_a_pattern_is_lifted_and_a_number_is_not`).
#[test]
fn spellings_of_one_rule_that_are_two_entities_today_and_the_document_does_not_list() -> Result<()>
{
    let two = |label: &str, one: &str, other: &str| -> Result<()> {
        assert_ne!(entity(one)?, entity(other)?, "{label}");
        Ok(())
    };
    two(
        "a comparison read from its other side",
        "(deduce (?x :thing/big true) (?x :thing/size ?n) (?n > 3))",
        "(deduce (?x :thing/big true) (?x :thing/size ?n) (3 < ?n))",
    )?;
    two(
        "the inputs of a sum exchanged",
        "(deduce (?x :thing/size ?m) (?x :thing/size ?n) ({:of ?n :with 1} math/sum ?m))",
        "(deduce (?x :thing/size ?m) (?x :thing/size ?n) ({:of 1 :with ?n} math/sum ?m))",
    )?;
    two(
        "a constant inside a pattern, written and tied by an equality",
        "(deduce (?x :thing/big true) (?x :thing/code {:a 1}))",
        "(deduce (?x :thing/big true) (?x :thing/code {:a ?a}) (?a = 1))",
    )?;
    Ok(())
}

/// Part 4, "the reader never reads `?t` as a word": it reads `/?t` as
/// the symbol the proposal makes the variable, and `/_` as the blank's.
/// So the data `[/?t /_]`, which the notation evaluates today, is the
/// proposed value of the form `[?t _]`, and reads back as it.
#[test]
fn data_an_author_can_write_is_the_proposed_value_of_a_variable_and_a_blank() -> Result<()> {
    let data = asserted("(assert (thing:1 :thing/code [/?t /_]))")?;
    assert_eq!(data, list([symbol("?t")?, symbol("_")?])?);
    assert_eq!(data, valued("[?t _]")?);
    assert_eq!(
        back(&data),
        Node::List(vec![Node::Variable("t".into()), Node::Blank])
    );
    Ok(())
}

/// Part 4, "a form that is data is its own value": not a symbol of no
/// domain. The notation writes one `/todo`; as data it is the symbol
/// `/todo`, and the prototype makes the form `/todo` the symbol
/// `//todo`, so that the word `todo` can be `/todo`. The form `[todo]`
/// has the value of the data `[/todo]`, and as data it is refused.
#[test]
fn a_symbol_of_no_domain_as_a_form_is_not_the_value_it_is_as_data() -> Result<()> {
    let data = asserted("(assert (thing:1 :thing/code [/todo]))")?;
    assert_eq!(data, list([Value::Symbol(Relation::from_str("/todo")?)])?);
    let form = valued("[/todo]")?;
    assert_eq!(form, list([Value::Symbol(Relation::from_str("//todo")?)])?);
    assert_ne!(form, data);
    assert_eq!(valued("[todo]")?, data);
    assert!(refusal("(assert (thing:1 :thing/code [todo]))")?.contains("is a name, not a value"));
    Ok(())
}

/// A rule about syntax is an ordinary rule, and an ordinary premise may
/// bind a variable of its template to a stored value (`Rules::read_by`
/// takes such a rule today). The template then builds the value into
/// the expansion as it is. Under the proposed value a datum is a form:
/// the author's `[/?t]` is read back as a variable, and a map a peer
/// wrote under the mark as a call.
#[test]
fn a_stored_value_built_into_an_expansion_reads_back_as_a_variable_and_as_a_call() -> Result<()> {
    // The engine takes a rule about syntax whose template variable is
    // bound by a premise over a stored fact, and builds the variable in.
    let rules = Rules::read_by(
        "(claim (:app/default any) :app.cfg/default)\n\
         (deduce (?f :syntax/expansion `(assert (thing:1 :app/default ?p))) :name :app/snapshot\n  \
         (?f :syntax/form `(app/snapshot)) (app:config :app/default ?p))",
        Eval::Engine,
    )
    .map_err(|error| anyhow!("{error}"))?;
    let stored: Vec<String> = rules
        .compiled()
        .map(|rule| json(&rule.encode()))
        .collect::<Result<_>>()?;
    assert!(
        stored
            .iter()
            .any(|body| body.contains(r#""symbol:":"app.cfg/default""#)),
        "the rule reads the stored fact"
    );

    let template = pattern(
        &form("(assert (thing:1 :app/default ?p))")?.0,
        Layout::Proposed,
        &mut Made::default(),
    )?;
    let built = |datum: &Value| -> Result<Node> {
        let mut row = Match::new();
        assert!(Pattern::Term(variable("p")).unify(datum, &mut row)?);
        let value = template
            .build(&row)
            .ok_or_else(|| anyhow!("the template builds a value"))?;
        Ok(back(&value))
    };
    // The data an author wrote, a list of one symbol.
    let written = asserted("(assert (thing:1 :thing/code [/?t]))")?;
    assert_eq!(
        built(&written)?,
        form("(assert (thing:1 :app/default [?t]))")?.0
    );
    // The data a peer wrote: no text of the notation gives it, a store does.
    let call = list([symbol("retract")?, symbol("?everything")?])?;
    let peer = composite(Composite::map([(mark(), call)]))?;
    assert_eq!(
        built(&peer)?,
        form("(assert (thing:1 :app/default (retract ?everything)))")?.0
    );
    Ok(())
}

/// A pattern for a form that holds a blank, or one variable and no
/// other, cannot be written: in a pattern `_` takes anything and `?x`
/// binds anything, a blank and another variable among them, and a quote
/// in a pattern is the call of `quote`. The engine can say it, a symbol
/// as a constant; no spelling of the prototype reaches that.
#[test]
fn no_pattern_takes_only_a_blank_or_only_one_variable() -> Result<()> {
    let made = |text: &str| pattern(&form(text)?.0, Layout::Proposed, &mut Made::default());
    let takes = |pattern: &Pattern, text: &str| -> Result<bool> {
        Ok(pattern.unify(&valued(text)?, &mut Match::new())?)
    };
    let blank = made("(f _)")?;
    assert!(takes(&blank, "(f _)")? && takes(&blank, "(f 1)")? && takes(&blank, "(f ?y)")?);
    let named = made("(f ?x)")?;
    assert!(takes(&named, "(f ?x)")? && takes(&named, "(f ?y)")? && takes(&named, "(f _)")?);
    let quoted = made("(f '_)")?;
    assert!(!takes(&quoted, "(f _)")?);
    assert!(takes(&quoted, "(f '_)")? && takes(&quoted, "(f '7)")?);

    let items = ListPattern::new(vec![symbol("f")?.into(), symbol("_")?.into()]);
    let literal: Pattern = MapPattern::new([(mark(), Pattern::from(items))])
        .map_err(|error| anyhow!("{error}"))?
        .into();
    assert!(takes(&literal, "(f _)")?);
    assert!(!takes(&literal, "(f 1)")? && !takes(&literal, "(f ?y)")?);
    Ok(())
}

/// Part 4, "a pattern for a call and one for a tuple never take each
/// other's forms": so of a tuple. The mark being a map, a struct
/// pattern with a rest takes every call and binds the rest to the whole
/// of it, which it builds again as the call. A struct pattern in an
/// ordinary premise is open with no rest written. Under choice 1's
/// other answer the same pattern takes every tuple.
#[test]
fn a_struct_pattern_with_a_rest_takes_every_call() -> Result<()> {
    let made = |text: &str, layout| pattern(&form(text)?.0, layout, &mut Made::default());
    let open = made("{... ?rest}", Layout::Proposed)?;
    let mut found = Match::new();
    assert!(open.unify(&valued("(f 1)")?, &mut found)?);
    assert_eq!(open.build(&found), Some(valued("(f 1)")?));
    assert!(open.unify(&valued("{:a 1}")?, &mut Match::new())?);
    assert!(!open.unify(&valued("[f 1]")?, &mut Match::new())?);

    let tuple = made("[... _]", Layout::Proposed)?;
    assert!(!tuple.unify(&valued("(f 1)")?, &mut Match::new())?);

    let other = made("{... _}", Layout::CallIsList)?;
    let listed = plain(&form("[1 2]")?.0, Layout::CallIsList)?;
    assert!(other.unify(&listed, &mut Match::new())?);
    Ok(())
}

/// Part 4, "`{:a 1}` and `{"a" 1}` are one value": a struct that says
/// the label and the text has a value today, of two keys. Its proposed
/// value is a map that holds the key `"a"` twice, which is written and
/// read back so, and of which the engine makes no pattern. A struct
/// with two `...` is the same; today's value refuses that one.
#[test]
fn a_struct_of_a_label_and_the_same_text_is_a_map_with_one_key_twice() -> Result<()> {
    let text = r#"{:a 1 "a" 2}"#;
    assert!(tree(text)?.value().is_ok(), "it has a value today");
    for (text, key) in [
        (text, Value::String("a".into())),
        ("{... ?a ... ?b}", symbol("...")?),
    ] {
        let node = form(text)?.0;
        let Value::Composite(proposed) = plain(&node, Layout::Proposed)? else {
            bail!("a struct is a composite");
        };
        let keys: Vec<Value> = proposed.entries().map(|(key, _)| key).collect();
        assert_eq!(keys, vec![key.clone(), key], "{text}");
        let read =
            Composite::from_bytes(&proposed.to_bytes()).map_err(|error| anyhow!("{error}"))?;
        assert_eq!(read.entries().count(), 2, "{text}: the bytes keep both");
    }
    let refused = pattern(&form(text)?.0, Layout::Proposed, &mut Made::default())
        .err()
        .ok_or_else(|| anyhow!("a pattern is made of {text}"))?;
    assert!(refused.to_string().contains("more than once"), "{refused}");
    assert!(tree("{... ?a ... ?b}")?.value().is_err());
    Ok(())
}

/// Where the notation tells `:a` from `"a"` in meaning today: a core
/// form's keys. `(deduce {:when … :assert …})` is a rule and the same
/// with text keys is refused, and the two are one proposed value, the
/// value part 7 stores. A call's one struct is the other place: with
/// labels it is the call's named parts, with text keys one part.
#[test]
fn a_core_form_with_text_keys_is_refused_today_and_is_the_value_of_the_rule() -> Result<()> {
    let labels = "(deduce {:when #{(?x :thing/size ?n)} :assert #{(?x :thing/big true)}})";
    let texts = r#"(deduce {"when" #{(?x :thing/size ?n)} "assert" #{(?x :thing/big true)}})"#;
    assert!(entity(labels)?.starts_with("rule:"));
    assert!(refusal(texts)?.contains("a key is a keyword"));
    assert_eq!(valued(labels)?, valued(texts)?);

    assert_ne!(tree("(f {:a 1})")?, tree(r#"(f {"a" 1})"#)?);
    assert_eq!(tree("(f {:a 1})")?.to_string(), "(f a: 1)");
    assert_eq!(valued("(f {:a 1})")?, valued(r#"(f {"a" 1})"#)?);
    Ok(())
}

/// What does not read back, beside what part 5 gives the source map. A
/// set that says a member twice is refused by today's value and is the
/// set of one under the proposal. A variable's name may be one byte
/// shorter than a word, where today it has no bound. And the read back
/// of a float that is whole is the natural, as in every value.
#[test]
fn what_the_proposed_value_drops_or_refuses_that_todays_does_not() -> Result<()> {
    assert!(tree("#{?a ?a}")?.value().is_err());
    assert_eq!(valued("#{?a ?a}")?, valued("#{?a}")?);

    let long = format!("?{}", "a".repeat(63));
    assert!(tree(&long)?.value().is_ok());
    assert!(valued(&long).is_err());
    assert!(valued(&"a".repeat(63)).is_ok());

    let node = form("[1.0]")?.0;
    assert_ne!(back(&plain(&node, Layout::Proposed)?), node);
    Ok(())
}

/// Choice 1 as the document puts it leaves this out of the second
/// answer: where a call is the plain list, every list of data is the
/// value of a call, `[1 2]` of `(1 2)`. Under the proposed answer it is
/// the value of the tuple, itself.
#[test]
fn under_the_call_as_the_plain_list_a_list_of_data_is_a_call() -> Result<()> {
    let data = asserted("(assert (thing:1 :thing/code [1 2]))")?;
    assert_eq!(plain(&form("(1 2)")?.0, Layout::CallIsList)?, data);
    assert_ne!(plain(&form("[1 2]")?.0, Layout::CallIsList)?, data);
    assert_eq!(valued("[1 2]")?, data);
    Ok(())
}

/// Choice 2's case, run. One form written at two places, a relation on
/// one of them: the value is one, so the entity `form:` is one, and a
/// relation about the form by content is about both. The two writings
/// differ only in what the prototype keeps beside the value.
#[test]
fn a_form_at_two_places_with_a_relation_on_one_is_one_entity_by_content() -> Result<()> {
    let (tagged, on_tagged) = form(r#"(note "x" @doc/tag :draft)"#)?;
    let (bare, on_bare) = form(r#"(note "x")"#)?;
    let tagged = plain(&tagged, Layout::Proposed)?;
    let bare = plain(&bare, Layout::Proposed)?;
    assert_eq!(Syntax::entity_of(&tagged)?, Syntax::entity_of(&bare)?);
    assert_eq!(on_tagged.len(), 1);
    assert!(on_bare.is_empty());
    Ok(())
}

/// A replica as `tests/election.rs` stands one: a branch of one
/// repository, a stack over it, and the analyzer of what was written.
struct Replica {
    operator:
        dialog_peer::Peer<dialog_storage::provider::storage::VolatileSpace, dialog_peer::Session>,
    branch: dialog_repository::Branch,
    stack: dialog_repository::Stack,
    analyzer: Analyzer,
}

impl Replica {
    /// A replica on each branch `names` names, each with `text` written.
    async fn open_many(names: &[&str], text: &str) -> Result<Vec<Self>> {
        let (operator, profile) = dialog_peer::helpers::test_session_with_peer().await;
        let repo = dialog_peer::helpers::test_repo(&operator, &profile).await;
        let mut opened = Vec::new();
        for name in names {
            let branch = repo.branch(*name).open().perform(&operator).await?;
            let stack = branch.stack().perform(&operator).await?;
            let mut replica = Replica {
                operator: operator.clone(),
                branch,
                stack,
                analyzer: Analyzer::new()?.with_policies(dialog_html::policies()),
            };
            replica.write(text).await?;
            opened.push(replica);
        }
        Ok(opened)
    }

    /// `text` checked and committed through the stack.
    async fn write(&mut self, text: &str) -> Result<()> {
        let checked = check(&mut self.analyzer, text);
        if let Some(refused) = checked.refusals().next() {
            bail!("{text}: {}", refused.message);
        }
        let (transaction, _) =
            dialog_notation::stage(self.stack.transaction(), &checked, &self.operator).await?;
        transaction
            .commit()
            .publish()
            .perform(&self.operator)
            .await?;
        self.branch.refresh(&self.operator).await?;
        self.stack = self.branch.stack().perform(&self.operator).await?;
        Ok(())
    }

    /// The rows `select` answers, sorted.
    async fn rows(&self, select: &str) -> Result<Vec<String>> {
        let checked = check(&mut self.analyzer.clone(), select);
        if let Some(refused) = checked.refusals().next() {
            bail!("{select}: {}", refused.message);
        }
        let mut rows = Vec::new();
        for form in dialog_notation::answer(&self.stack, &checked, &self.operator)
            .await
            .forms
        {
            rows.extend(form.answered?.iter().map(ToString::to_string));
        }
        rows.sort();
        Ok(rows)
    }

    /// This replica pulls `from`.
    async fn pull(&mut self, from: &Replica) -> Result<()> {
        self.branch
            .set_upstream(&from.branch)
            .perform(&self.operator)
            .await?;
        self.branch
            .pull(dialog_repository::Download::MinimalRanges)
            .perform(&self.operator)
            .await?;
        self.stack = self.branch.stack().perform(&self.operator).await?;
        Ok(())
    }
}

/// Part 6, the requirement as he put it, which part 9 says was not run:
/// "if I write rule in one replica and you wrote it in another and we
/// used different variable names and wrote premises in different order
/// stored rule should come out the same". Two branches of one
/// repository each write the ordinary rule its own way and pull the
/// other: each then stores one body under one entity, the same on
/// both, and the rule answers once. The second half, "our source maps
/// for that rule would differ", has nothing to run against: this branch
/// stores no source map of a rule.
#[dialog_common::test]
async fn one_rule_written_two_ways_on_two_replicas_is_one_stored_rule_after_a_sync() -> Result<()> {
    let claims = format!("{CLAIMS}(claim (:rule/source* any) :dialog.rule/source)\n");
    let mut replicas = Replica::open_many(&["here", "there"], &claims).await?;
    let (Some(mut there), Some(mut here)) = (replicas.pop(), replicas.pop()) else {
        bail!("two replicas");
    };
    here.write(ORDINARY).await?;
    there
        .write("(deduce (?thing :thing/big true) (?thing :thing/kind :small) (?thing :thing/size ?size))")
        .await?;
    here.pull(&there).await?;
    there.pull(&here).await?;

    let stored = "(select (?rule :rule/source* ?body))";
    let (on_here, on_there) = (here.rows(stored).await?, there.rows(stored).await?);
    assert_eq!(on_here.len(), 1, "{on_here:?}");
    assert_eq!(on_here, on_there);
    assert!(on_here[0].contains(&entity(ORDINARY)?), "{on_here:?}");

    here.write("(assert (thing:1 :thing/size 5))\n(assert (thing:1 :thing/kind :small))")
        .await?;
    there.pull(&here).await?;
    let big = "(select (?x :thing/big ?big))";
    assert_eq!(here.rows(big).await?.len(), 1);
    assert_eq!(here.rows(big).await?, there.rows(big).await?);
    Ok(())
}

// The helpers from here to [`canonical_core`] are the prototype's own, copied
// at `b86868e7`: the canonical core form made from the form alone.

/// `node` with its variables named by `names`.
fn renamed(node: &Node, names: &BTreeMap<String, String>) -> Node {
    match node {
        Node::Variable(name) => Node::Variable(names.get(name).cloned().unwrap_or(name.clone())),
        Node::List(items) => Node::List(items.iter().map(|item| renamed(item, names)).collect()),
        Node::Apply(parts) => Node::Apply(parts.iter().map(|part| renamed(part, names)).collect()),
        Node::Set(members) => Node::Set(
            members
                .iter()
                .map(|member| renamed(member, names))
                .collect(),
        ),
        Node::Map(entries) => Node::Map(
            entries
                .iter()
                .map(|(key, value)| (renamed(key, names), renamed(value, names)))
                .collect(),
        ),
        leaf => leaf.clone(),
    }
}

fn variables(node: &Node, into: &mut BTreeSet<String>) {
    match node {
        Node::Variable(name) => {
            into.insert(name.clone());
        }
        Node::List(items) | Node::Apply(items) | Node::Set(items) => {
            items.iter().for_each(|item| variables(item, into));
        }
        Node::Map(entries) => {
            for (key, value) in entries {
                variables(key, into);
                variables(value, into);
            }
        }
        _ => {}
    }
}

/// The atoms a form gives the engine's labelling. A part with a place
/// (an item of a list or of a call, an entry under a constant key)
/// names its variables by where they stand. A member of a set, and an
/// entry whose key holds a variable, has no place: it is an atom of its
/// own, tied to what holds it by a name no form can write.
struct Atoms {
    atoms: Vec<Atom>,
    ties: usize,
}

impl Atoms {
    fn tie(&mut self) -> String {
        self.ties += 1;
        format!("#{}", self.ties - 1)
    }

    fn member(&mut self, kind: &str, shape: String, mut slots: Vec<(String, String)>, tie: &str) {
        slots.push(("^".to_string(), tie.to_string()));
        slots.sort();
        self.atoms.push(Atom {
            shape: format!("{kind} {shape}").into_bytes(),
            slots,
        });
    }

    /// The shape of `node`: itself with every variable a hole. The
    /// variables it names at `path` are added to `slots`.
    fn shape(&mut self, node: &Node, path: &str, slots: &mut Vec<(String, String)>) -> String {
        match node {
            Node::Variable(name) => {
                slots.push((path.to_string(), name.clone()));
                "?".to_string()
            }
            Node::Blank => "_".to_string(),
            Node::Constant(value) => format!("{value:?}"),
            Node::Word(name) => format!("'{name}"),
            Node::List(items) | Node::Apply(items) => {
                let inside: Vec<String> = items
                    .iter()
                    .enumerate()
                    .map(|(at, item)| self.shape(item, &format!("{path}/{at}"), slots))
                    .collect();
                match node {
                    Node::List(_) => format!("[{}]", inside.join(" ")),
                    _ => format!("({})", inside.join(" ")),
                }
            }
            Node::Set(members) => {
                let tie = self.tie();
                slots.push((path.to_string(), tie.clone()));
                for member in members {
                    let mut own = Vec::new();
                    let shape = self.shape(member, "", &mut own);
                    self.member("member", shape, own, &tie);
                }
                "#{?}".to_string()
            }
            Node::Map(entries) => {
                let mut placed = Vec::new();
                let mut tie = None;
                for (key, value) in entries {
                    let mut named = BTreeSet::new();
                    variables(key, &mut named);
                    if named.is_empty() {
                        let key = shown_node(key);
                        let value = self.shape(value, &format!("{path}/{key}"), slots);
                        placed.push(format!("{key} {value}"));
                    } else {
                        let tie = tie.get_or_insert_with(|| self.tie()).clone();
                        let mut own = Vec::new();
                        let key = self.shape(key, "/key", &mut own);
                        let value = self.shape(value, "/value", &mut own);
                        self.member("entry", format!("{key} {value}"), own, &tie);
                    }
                }
                placed.sort();
                if let Some(tie) = tie {
                    slots.push((format!("{path}/#"), tie));
                }
                format!("{{{}}}", placed.join(" "))
            }
        }
    }
}

/// What the labelling made of a form.
struct Canonical {
    /// The form with its variables named by where they stand, or none
    /// where the labelling refused it.
    value: Option<Value>,
}

/// The canonical form of `node`: its variables named `0`, `1`, … by the
/// engine's labelling over [`Atoms`], and the whole as its proposed
/// value, which keeps a set and a struct in an order of its own.
fn canonical(node: &Node) -> Result<Canonical> {
    let mut atoms = Atoms {
        atoms: Vec::new(),
        ties: 0,
    };
    let mut slots = Vec::new();
    let shape = atoms.shape(node, "", &mut slots);
    slots.sort();
    atoms.atoms.push(Atom {
        shape: format!("form {shape}").into_bytes(),
        slots,
    });
    let mut named = BTreeSet::new();
    variables(node, &mut named);
    let mut locals: Vec<String> = named.into_iter().collect();
    locals.extend((0..atoms.ties).map(|tie| format!("#{tie}")));
    let spell = |names: &BTreeMap<String, String>| -> Result<Vec<u8>> {
        Ok(match plain(&renamed(node, names), Layout::Proposed)? {
            Value::Composite(composite) => composite.to_bytes().into_owned(),
            other => format!("{other:?}").into_bytes(),
        })
    };
    let names = labelling(
        &locals,
        &atoms.atoms,
        |classes: &[Vec<String>]| -> Result<BTreeMap<String, String>> {
            let mut names = BTreeMap::new();
            let mut next = 0;
            for local in classes.iter().flatten() {
                if !local.starts_with('#') {
                    names.insert(local.clone(), next.to_string());
                    next += 1;
                }
            }
            Ok(names)
        },
        spell,
    )?;
    Ok(Canonical {
        value: names
            .map(|names| plain(&renamed(node, &names), Layout::Proposed))
            .transpose()?,
    })
}

/// `node` with each node `change` answers for replaced by the answer,
/// and a set's repeated members dropped.
fn rewritten(node: &Node, change: &dyn Fn(&Node) -> Option<Node>) -> Node {
    if let Some(changed) = change(node) {
        return changed;
    }
    let each = |nodes: &[Node]| -> Vec<Node> {
        nodes.iter().map(|node| rewritten(node, change)).collect()
    };
    match node {
        Node::List(items) => Node::List(each(items)),
        Node::Apply(parts) => Node::Apply(each(parts)),
        Node::Set(members) => {
            let mut kept: Vec<Node> = Vec::new();
            for member in each(members) {
                if !kept.contains(&member) {
                    kept.push(member);
                }
            }
            Node::Set(kept)
        }
        Node::Map(entries) => Node::Map(
            entries
                .iter()
                .map(|(key, value)| (rewritten(key, change), rewritten(value, change)))
                .collect(),
        ),
        leaf => leaf.clone(),
    }
}

/// How often each variable is written in `node`.
fn uses(node: &Node, into: &mut BTreeMap<String, usize>) {
    match node {
        Node::Variable(name) => *into.entry(name.clone()).or_default() += 1,
        Node::List(items) | Node::Apply(items) | Node::Set(items) => {
            items.iter().for_each(|item| uses(item, into));
        }
        Node::Map(entries) => {
            for (key, value) in entries {
                uses(key, into);
                uses(value, into);
            }
        }
        _ => {}
    }
}

/// The variable and the constant a premise `(?v = c)` or `(c = ?v)`
/// ties.
fn tied(premise: &Node) -> Option<(String, Node)> {
    let Node::Apply(parts) = premise else {
        return None;
    };
    match parts.as_slice() {
        [
            Node::Variable(name),
            Node::Word(equal),
            constant @ Node::Constant(_),
        ]
        | [
            constant @ Node::Constant(_),
            Node::Word(equal),
            Node::Variable(name),
        ] if equal == "=" => Some((name.clone(), constant.clone())),
        _ => None,
    }
}

/// The canonical core form of a definition written in the core form's
/// shape, made from the form alone, with no engine rule: a constant an
/// equality ties to a variable is put where the variable stands; a
/// variable written once, and that among the premises, is a blank; a
/// set holds a member once; and the variables left are named `0`, `1`,
/// … by the labelling of [`canonical`]. Relations are as written: none
/// is resolved against a claim and no type is added.
fn canonical_core(text: &str) -> Result<Value> {
    let (node, _) = form(text)?;
    let Node::Apply(parts) = &node else {
        bail!("a definition is a form");
    };
    let [word @ Node::Word(_), Node::Map(entries)] = parts.as_slice() else {
        bail!("the core form is a word and one struct");
    };
    let premises = Node::Constant(Value::String("when".to_string()));
    let mut when = Vec::new();
    let mut rest = Vec::new();
    for (key, value) in entries {
        match value {
            Node::Set(members) if *key == premises => when = members.clone(),
            _ => rest.push((key.clone(), value.clone())),
        }
    }
    while let Some(at) = when.iter().position(|premise| tied(premise).is_some()) {
        let Some((name, constant)) = tied(&when.remove(at)) else {
            bail!("the premise found ties a constant");
        };
        let put = |node: &Node| {
            matches!(node, Node::Variable(found) if *found == name).then(|| constant.clone())
        };
        when = when
            .iter()
            .map(|premise| rewritten(premise, &put))
            .collect();
        rest = rest
            .iter()
            .map(|(key, value)| (key.clone(), rewritten(value, &put)))
            .collect();
    }
    loop {
        let Node::Set(distinct) = rewritten(&Node::Set(when), &|_| None) else {
            bail!("a set is rewritten as a set");
        };
        when = distinct;
        let mut inside = BTreeMap::new();
        when.iter().for_each(|premise| uses(premise, &mut inside));
        let mut outside = BTreeMap::new();
        rest.iter().for_each(|(_, value)| uses(value, &mut outside));
        let once: BTreeSet<String> = inside
            .into_iter()
            .filter(|(name, count)| *count == 1 && !outside.contains_key(name))
            .map(|(name, _)| name)
            .collect();
        if once.is_empty() {
            break;
        }
        let blank = |node: &Node| {
            matches!(node, Node::Variable(name) if once.contains(name)).then_some(Node::Blank)
        };
        when = when
            .iter()
            .map(|premise| rewritten(premise, &blank))
            .collect();
    }
    rest.push((premises, Node::Set(when)));
    let whole = Node::Apply(vec![word.clone(), Node::Map(rest)]);
    canonical(&whole)?
        .value
        .ok_or_else(|| anyhow!("the labelling refused {text}"))
}

/// The entity of the one rule the whole document `text` defines, with
/// no claims but its own.
fn entity_in(text: &str) -> Result<String> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&mut analyzer, text);
    if let Some(refused) = checked.refusals().next() {
        bail!("refused: {}", refused.message);
    }
    checked
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this().to_string()),
            _ => None,
        })
        .ok_or_else(|| anyhow!("{text} defines no rule"))
}

/// A rule in the core form's shape, concluding `(?x :thing/big true)`
/// from the premises `when`.
fn core(when: &str) -> String {
    format!("(deduce {{:assert #{{(?x :thing/big true)}} :when #{{{when}}}}})")
}

/// Part 7, "Made from the form alone", "in every case run, the value is
/// one where the engine's rule is one": spellings the engine names one
/// rule today and the four rules on the form leave two values. Several
/// pairs in one premise against a premise each, and in another order;
/// the premises under one `unless` exchanged; a struct pattern in an
/// ordinary premise with and without the rest it is open by. Each needs
/// a rule the four do not have, and each such rule is a reading of what
/// the form means.
#[test]
fn the_four_rules_on_the_form_give_two_values_where_the_engine_names_one_rule() -> Result<()> {
    for (label, one, other) in [
        (
            "two pairs in one premise, and a premise each",
            "(?x :thing/size ?n :thing/kind :small)",
            "(?x :thing/size ?n) (?x :thing/kind :small)",
        ),
        (
            "two pairs in one premise, exchanged",
            "(?x :thing/size ?n :thing/kind :small)",
            "(?x :thing/kind :small :thing/size ?n)",
        ),
        (
            "the premises under one `unless`, exchanged",
            "(?x :thing/size ?n) (unless (?x :thing/kind :small) (?x :thing/other :o))",
            "(?x :thing/size ?n) (unless (?x :thing/other :o) (?x :thing/kind :small))",
        ),
        (
            "a struct pattern and the same with its rest written",
            "(?x :thing/code {:a _ :b 1})",
            "(?x :thing/code {:a _ :b 1 ... _})",
        ),
    ] {
        let (one, other) = (core(one), core(other));
        assert_eq!(entity(&one)?, entity(&other)?, "{label}: one rule");
        assert_ne!(
            canonical_core(&one)?,
            canonical_core(&other)?,
            "{label}: two values"
        );
    }
    Ok(())
}

/// Part 2, "a rule written in the core form's shape is not lifted" and
/// "a number is not lifted in a `deduce`", the second read there and
/// not run. On this branch: a text tied by an equality is the rule
/// with the text in place; a number tied by an equality is another
/// rule, and a third with the equality's sides exchanged; in the core
/// form's shape a keyword is not lifted either, and two variables tied
/// by an equality are not made one. Run on `feat/notation-integration`
/// at `890e3395` the same holds, except that an equality's two sides
/// are one rule there (#1460): two entities where this branch has
/// three.
#[test]
fn a_constant_by_an_equality_is_lifted_for_a_text_and_not_for_a_number_or_in_the_core_form()
-> Result<()> {
    assert_eq!(
        entity(r#"(deduce (?x :thing/big true) (?x :thing/label "a"))"#)?,
        entity(r#"(deduce (?x :thing/big true) (?x :thing/label ?l) (?l = "a"))"#)?,
    );
    let number: BTreeSet<String> = [
        "(deduce (?x :thing/big true) (?x :thing/size 3))",
        "(deduce (?x :thing/big true) (?x :thing/size ?n) (?n = 3))",
        "(deduce (?x :thing/big true) (?x :thing/size ?n) (3 = ?n))",
    ]
    .iter()
    .map(|text| entity(text))
    .collect::<Result<_>>()?;
    assert_eq!(number.len(), 3, "{number:?}");
    let keyword: BTreeSet<String> = [
        "(?x :thing/size ?n) (?x :thing/kind :small)",
        "(?x :thing/size ?n) (?x :thing/kind ?k) (?k = :small)",
        "(?x :thing/size ?n) (?x :thing/kind ?k) (:small = ?k)",
    ]
    .iter()
    .map(|when| entity(&core(when)))
    .collect::<Result<_>>()?;
    assert_eq!(keyword.len(), 3, "{keyword:?}");
    assert!(keyword.contains(&entity(ORDINARY)?));

    let tied = "(?x :thing/kind ?k) (?x :thing/other ?j) (?k = ?j)";
    let once = "(?x :thing/kind ?k) (?x :thing/other ?k)";
    let row = |when: &str| format!("(deduce (?x :thing/big true) {when})");
    assert_eq!(entity(&row(tied))?, entity(&row(once))?);
    assert_eq!(entity(&row(once))?, entity(&core(once))?);
    assert_ne!(entity(&core(tied))?, entity(&core(once))?);
    Ok(())
}

/// `claim-stored-form.md`, "a stored rule holds the claim it was
/// checked against". It holds a scalar's type where a variable or a
/// blank stands (asserted above) and the type of each member of a
/// record a premise reads. It does not hold: a scalar's type where a
/// constant stands; anything of a record's type where the rule writes
/// the record; the members a premise does not read; the cases of an
/// enum, which is `entity` in the body whatever they are.
#[test]
fn what_a_stored_rule_does_not_hold_of_the_claim_it_was_checked_against() -> Result<()> {
    let big = "(claim (:thing/big boolean) :xyz.thing/big)\n";
    let constant = "(deduce (?x :thing/big true) (?x :thing/kind :small))";
    assert_eq!(
        entity_in(&format!(
            "{big}(claim (:thing/kind entity) :xyz.thing/kind)\n{constant}"
        ))?,
        entity_in(&format!(
            "{big}(claim (:thing/kind any) :xyz.thing/kind)\n{constant}"
        ))?,
        "a constant under a claim of `entity` and of `any`"
    );

    let size = "(claim (:thing/size integer) :xyz.thing/size)\n";
    let written = "(deduce (?c :thing/sized {:size ?n}) (?c :thing/size ?n))";
    let sized = |record: &str| format!("(claim (:thing/sized {record}) :xyz.thing/sized)\n");
    assert_eq!(
        entity_in(&format!("{size}{}{written}", sized("{:size integer}")))?,
        entity_in(&format!("{size}{}{written}", sized("{:size any}")))?,
        "a record written under two types of its member"
    );

    let read = "(deduce (?c :thing/big true) (?c :thing/sized {:size ?n}) (?n > 3))";
    let one = entity_in(&format!("{big}{}{read}", sized("{:size integer}")))?;
    assert_eq!(
        one,
        entity_in(&format!(
            "{big}{}{read}",
            sized("{:size integer :label text}")
        ))?,
        "a record read, with a member the premise does not read"
    );
    assert_ne!(
        one,
        entity_in(&format!("{big}{}{read}", sized("{:size any}")))?,
        "the type of a member read is held"
    );

    let cases = "(deduce (?x :thing/big true) (?x :thing/state ?s) (?y :thing/state ?s))";
    let state = |cases: &str| format!("(claim (:thing/state {cases}) :xyz.thing/state)\n");
    let listed = entity_in(&format!("{big}{}{cases}", state("[:todo :done]")))?;
    assert_eq!(
        listed,
        entity_in(&format!("{big}{}{cases}", state("[:done :todo]")))?
    );
    assert_eq!(
        listed,
        entity_in(&format!("{big}{}{cases}", state("[:open :shut :ajar]")))?,
        "an enum of other cases"
    );
    assert_eq!(
        listed,
        entity_in(&format!("{big}{}{cases}", state("entity")))?,
        "no enum at all"
    );
    Ok(())
}

/// R54's cases as the check answers them today, each beside what
/// `claim-stored-form.md` makes of it. Two types under one relation are
/// taken, under two short names, and under one short name the read is
/// refused until its value is typed. One short name over two relations
/// is refused at the second claim. One claim under two short names is
/// one rule by either. Many and one under one relation are refused
/// together today, and are two claims by the proposal, each good alone,
/// so two replicas can store both. A claim of one part, the proposal's
/// canonical spelling, is no claim today.
#[test]
fn r54s_cases_as_the_check_answers_them_today() -> Result<()> {
    let refused = |text: &str| -> Result<String> {
        match entity_in(text) {
            Ok(entity) => bail!("{text} is taken: {entity}"),
            Err(error) => Ok(error.to_string()),
        }
    };
    let big = "(claim (:thing/big boolean) :xyz.thing/big)\n";
    let size = "(claim (:thing/size integer) :xyz.thing/size)\n";

    entity_in(&format!(
        "{big}{size}(claim (:thing/len text) :xyz.thing/size)\n\
         (deduce (?x :thing/big true) (?x :thing/size ?n) (?x :thing/len ?l))"
    ))?;
    assert!(
        refused(&format!(
            "{big}{size}(claim (:thing/size text) :xyz.thing/size)\n\
             (deduce (?x :thing/big true) (?x :thing/size ?n))"
        ))?
        .contains("fits more than one definition")
    );
    assert!(
        refused(&format!(
            "{big}{size}(claim (:thing/size integer) :abc.thing/size)\n\
             (deduce (?x :thing/big true) (?x :thing/size ?n))"
        ))?
        .contains("would take the place of")
    );

    let two = format!("{big}{size}(claim (:thing/len integer) :xyz.thing/size)\n");
    assert_eq!(
        entity_in(&format!(
            "{two}(deduce (?x :thing/big true) (?x :thing/len ?n))"
        ))?,
        entity_in(&format!(
            "{two}(deduce (?x :thing/big true) (?x :thing/size ?n))"
        ))?,
    );

    assert!(
        refused(&format!(
            "{big}{size}(claim (:thing/sizes* integer) :xyz.thing/size)\n\
             (deduce (?x :thing/big true) (?x :thing/size ?n))"
        ))?
        .contains("declare it once")
    );
    let claim = |text: &str| -> Result<String> {
        Ok(Syntax::entity_of(&plain(&form(text)?.0, Layout::Proposed)?)?.to_string())
    };
    assert_ne!(
        claim("(claim (:xyz.thing/size integer))")?,
        claim("(claim (:xyz.thing/size* integer))")?
    );

    assert!(
        refused(&format!(
            "{big}(claim (:xyz.thing/size integer))\n\
             (deduce (?x :thing/big true) (?x :xyz.thing/size ?n))"
        ))?
        .contains("is no claim")
    );
    Ok(())
}

/// Whether every type a claim can write has a value of its own under
/// the proposal, on the prototype. An enum's cases in two orders are
/// two values, so two claims, where a stored rule is one (above). A
/// keyed collection `{text entity}` and a record of one member named
/// `text` are two trees today and two values alone, and one value
/// inside the claim's head, where the reader folds a call's one struct
/// into labels and the prototype folds them back as text: the claim's
/// value rests on the reader change of part 4 that is not built. An
/// optional member has a value.
#[test]
fn the_types_a_claim_can_write_as_proposed_values() -> Result<()> {
    let valued = |text: &str| plain(&form(text)?.0, Layout::Proposed);
    assert_ne!(
        valued("(claim (:xyz.t/state [:todo :done]))")?,
        valued("(claim (:xyz.t/state [:done :todo]))")?
    );
    assert_ne!(tree("{text entity}")?, tree("{:text entity}")?);
    assert_ne!(valued("{text entity}")?, valued("{:text entity}")?);
    assert_eq!(
        valued("(claim (:app.list.item {text entity}))")?,
        valued("(claim (:app.list.item {:text entity}))")?
    );
    valued("(claim (:xyz.t/a {:b? integer}))")?;
    Ok(())
}

/// Part 7's caveat, that naming the variables is a search with a bound
/// of 1,024 spellings: a rule of ten alike parts of three premises, a
/// case with ten factorial ways to exchange them, is labelled by the
/// engine and from the form alone. No legal rule the bound refuses was
/// found; that there is none is not shown.
#[test]
fn ten_alike_parts_are_labelled_by_the_engine_and_from_the_form_alone() -> Result<()> {
    let when: String = (0..10)
        .map(|at| {
            format!(
                "(?x :thing/other ?a{at}) (?a{at} :thing/other ?b{at}) (?b{at} :thing/other ?a{at}) "
            )
        })
        .collect();
    entity(&core(&when))?;
    canonical_core(&core(&when))?;
    Ok(())
}

/// Choice 2's third answer, a form told by its value and what is
/// written on it, where the form is a set. A tagged form and its bare
/// twin are one member of the set's value, so the set holds one where
/// two were written; and the prototype places a member by where it was
/// written, so the two orders of writing one set are two forms. By the
/// document's own rule for a path through a set, the member's value,
/// the tag would instead be on the one member and the bare twin tagged.
/// The pair is the prototype's (`a_form_told_by_its_value_and_what_is_written_on_it`).
#[test]
fn a_tagged_form_and_its_bare_twin_in_a_set_are_one_member_told_apart_by_the_order_written()
-> Result<()> {
    let told = |text: &str| -> Result<(Value, String)> {
        let (node, relations) = form(text)?;
        let value = plain(&node, Layout::Proposed)?;
        let written = relations
            .iter()
            .map(|(at, key, value)| {
                composite(Composite::list([
                    Value::String(at.clone()),
                    Value::String(key.clone()),
                    plain(value, Layout::Proposed)?,
                ]))
            })
            .collect::<Result<Vec<Value>>>()?;
        let pair = composite(Composite::list([
            value.clone(),
            composite(Composite::set(written))?,
        ]))?;
        Ok((value, Syntax::entity_of(&pair)?.to_string()))
    };
    let first = told(r#"#{(note "x" @doc/tag :draft) (note "x")}"#)?;
    let second = told(r#"#{(note "x") (note "x" @doc/tag :draft)}"#)?;
    let alone = told(r#"#{(note "x" @doc/tag :draft)}"#)?;
    assert_eq!(first.0, second.0);
    assert_eq!(first.0, alone.0, "the set's value holds one member");
    assert_eq!(first.1, alone.1, "the bare twin is not told from no twin");
    assert_ne!(first.1, second.1, "the order a set was written in tells");
    Ok(())
}

/// The second pass, of the document at `1c17e0aa`. Where the author
/// disagrees with the first review's finding 6, they are right: a
/// keyword or a text tied by an equality to a variable inside a pattern
/// is lifted, in a struct and in a list. The review's case was a number,
/// and a number is not lifted anywhere.
#[test]
fn a_keyword_tied_inside_a_pattern_is_lifted_and_a_number_is_not() -> Result<()> {
    let rule = |premises: &str| entity(&format!("(deduce (?x :thing/big true) {premises})"));
    for (written, tied) in [
        (
            "(?x :thing/code {:a :open})",
            "(?x :thing/code {:a ?a}) (?a = :open)",
        ),
        (
            r#"(?x :thing/code {:a "t"})"#,
            r#"(?x :thing/code {:a ?a}) (?a = "t")"#,
        ),
        (
            "(?x :thing/code [:open ?b])",
            "(?x :thing/code [?a ?b]) (?a = :open)",
        ),
    ] {
        assert_eq!(rule(written)?, rule(tied)?, "{written}");
    }
    assert_ne!(
        rule("(?x :thing/code {:a 1})")?,
        rule("(?x :thing/code {:a ?a}) (?a = 1)")?
    );
    Ok(())
}

/// The variables of `node` that stand outside every quote, as the
/// prototype's `free` counts them.
fn loose(node: &Node, into: &mut BTreeSet<String>) {
    match node {
        Node::Variable(name) => {
            into.insert(name.clone());
        }
        Node::Apply(parts) if parts.first() == Some(&Node::Word("quote".to_string())) => {}
        Node::List(items) | Node::Apply(items) | Node::Set(items) => {
            items.iter().for_each(|item| loose(item, into));
        }
        Node::Map(entries) => {
            for (key, value) in entries {
                loose(key, into);
                loose(value, into);
            }
        }
        _ => {}
    }
}

/// `template` with each variable `bound` does not hold put under a
/// quote: rule 1 of part 4 as the prototype's
/// `data_built_into_a_template_is_built_under_a_quote` applies it.
fn guarded(template: &str, bound: &BTreeSet<String>) -> Result<Node> {
    Ok(rewritten(&form(template)?.0, &|node| match node {
        Node::Variable(name) if !bound.contains(name) => Some(Node::Apply(vec![
            Node::Word("quote".to_string()),
            node.clone(),
        ])),
        _ => None,
    }))
}

/// Part 4's rule 1, "a variable of a template that no pattern over the
/// form binds is built under a quote", broken by an expansion expanded
/// again. A quote is a call like any other, so a second rule whose
/// pattern takes any call of one part takes the quote, binds what it
/// holds by a pattern over the form, and its template, which rule 1
/// leaves alone, builds the datum bare: the variable of the datum is the
/// second expansion's. The second rule's author wrote no `quote`.
#[test]
fn a_rule_that_takes_any_call_takes_a_quote_and_builds_what_it_holds_bare() -> Result<()> {
    let first = guarded("(assert (thing:1 :app/default ?p))", &BTreeSet::new())?;
    let first = pattern(&first, Layout::Proposed, &mut Made::default())?;
    let datum = list([symbol("?t")?])?;
    let mut row = Match::new();
    assert!(Pattern::Term(variable("p")).unify(&datum, &mut row)?);
    let expansion = first
        .build(&row)
        .ok_or_else(|| anyhow!("the first template builds a value"))?;
    assert_eq!(
        back(&expansion),
        form("(assert (thing:1 :app/default '[?t]))")?.0
    );
    let mut outside = BTreeSet::new();
    loose(&back(&expansion), &mut outside);
    assert!(outside.is_empty(), "rule 1 holds of the first expansion");

    let taken = form("(assert (?s ?r (?op ?x)))")?.0;
    let mut bound = BTreeSet::new();
    variables(&taken, &mut bound);
    let second = guarded("(assert (?s ?r ?x))", &bound)?;
    assert_eq!(
        second,
        form("(assert (?s ?r ?x))")?.0,
        "rule 1 adds no quote"
    );
    let taken = pattern(&taken, Layout::Proposed, &mut Made::default())?;
    let second = pattern(&second, Layout::Proposed, &mut Made::default())?;
    let mut row = Match::new();
    assert!(taken.unify(&expansion, &mut row)?);
    let again = second
        .build(&row)
        .ok_or_else(|| anyhow!("the second template builds a value"))?;
    assert_eq!(
        back(&again),
        form("(assert (thing:1 :app/default [?t]))")?.0
    );
    let mut outside = BTreeSet::new();
    loose(&back(&again), &mut outside);
    assert_eq!(outside, BTreeSet::from(["t".to_string()]));
    Ok(())
}

/// Rule 1 where the template's variable is a run and where it is a
/// struct's key. At a run it holds: each member is built under a quote
/// of its own. At a key it has no spelling: a quote is a call, a call is
/// a map, and no map is a key, so a datum built as a key is built bare
/// or the template is refused where it is defined.
#[test]
fn rule_one_holds_at_a_run_and_has_no_spelling_at_a_key() -> Result<()> {
    let run = guarded("(app/do ... ?ps)", &BTreeSet::new())?;
    let run = pattern(&run, Layout::Proposed, &mut Made::default())?;
    let mut row = Match::new();
    let data = list([symbol("?a")?, symbol("?b")?])?;
    assert!(Pattern::Term(variable("ps")).unify(&data, &mut row)?);
    let built = run
        .build(&row)
        .ok_or_else(|| anyhow!("the template builds a value"))?;
    assert_eq!(back(&built), form("(app/do '?a '?b)")?.0);

    let key = guarded("{?k 1}", &BTreeSet::new())?;
    let refused = plain(&key, Layout::Proposed)
        .err()
        .ok_or_else(|| anyhow!("a quote stands as a key"))?;
    assert!(
        refused.to_string().contains("no map holds one"),
        "{refused}"
    );
    Ok(())
}

/// Rule 1 where it holds: a datum inside a datum, and a datum that is
/// itself a quote (a map under `()` whose operator is `quote`, which a
/// peer can store). Each is built under one more quote, no variable of
/// it stands outside a quote, and what the outer quote holds is the
/// datum again.
#[test]
fn rule_one_holds_for_a_datum_inside_a_datum_and_a_datum_that_is_a_quote() -> Result<()> {
    let template = guarded("(assert (thing:1 :app/default ?p))", &BTreeSet::new())?;
    let template = pattern(&template, Layout::Proposed, &mut Made::default())?;
    let nested = list([
        list([symbol("?t")?])?,
        composite(Composite::map([(
            Value::from("k".to_string()),
            symbol("_")?,
        )]))?,
    ])?;
    let quote = composite(Composite::map([(
        mark(),
        list([symbol("quote")?, symbol("?t")?])?,
    )]))?;
    for datum in [nested, quote] {
        let mut row = Match::new();
        assert!(Pattern::Term(variable("p")).unify(&datum, &mut row)?);
        let built = template
            .build(&row)
            .ok_or_else(|| anyhow!("the template builds a value"))?;
        let expansion = back(&built);
        let mut outside = BTreeSet::new();
        loose(&expansion, &mut outside);
        assert!(outside.is_empty(), "{}", shown(&built));
        let Node::Apply(parts) = &expansion else {
            bail!("an expansion is a form");
        };
        let Some(Node::Apply(fact)) = parts.get(1) else {
            bail!("the expansion asserts a fact");
        };
        let Some(Node::Apply(held)) = fact.get(2) else {
            bail!("the fact's value is a quote");
        };
        let held = held.get(1).ok_or_else(|| anyhow!("a quote holds a form"))?;
        assert_eq!(plain(held, Layout::Proposed)?, datum);
    }
    Ok(())
}

/// What choice 3's leaning binds with it. The entity of a rule is to be
/// the hash of its canonical core form's value, and that value is laid
/// out by part 4: the ordinary rule's core form under the two layouts of
/// choice 2 is two values, so two entities. Choosing the leaning in 0.6
/// chooses the layout of a call for every rule, with or without a quote
/// in it.
#[test]
fn the_canonical_core_form_under_the_two_layouts_of_a_call_is_two_values() -> Result<()> {
    let proposed = canonical_core(&core("(?x :thing/size ?n) (?x :thing/kind :small)"))?;
    let other = plain(&back(&proposed), Layout::CallIsList)?;
    assert_ne!(Syntax::entity_of(&proposed)?, Syntax::entity_of(&other)?);
    assert!(bytes(&other)?.len() < bytes(&proposed)?.len());
    Ok(())
}
