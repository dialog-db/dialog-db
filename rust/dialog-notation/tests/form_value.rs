//! A prototype for `design/macros/form-value-design.md`: the value a
//! form is, and what identifies it.
//!
//! Nothing in the crates is changed. The proposed value is made here
//! from the tree the reader gives today ([`Syntax`]), so what the reader
//! conflates (`#{}` and `#{_}`, `{:a 1}` read as a call's named parts)
//! is conflated here too; the document says where.
//!
//! - `what_each_node_is` prints the proposed value of each kind of node.
//! - `bytes_of_the_forms` measures the three forms of the brief as
//!   written, as today's value ([`Syntax::value`]) and as the proposed
//!   value, with the other choice of mark beside it, and every form of
//!   the fixtures.
//! - `a_value_reads_back_as_its_form` shows the marks are enough: every
//!   form of the fixtures is read back from its proposed value.
//! - `a_form_that_is_data_is_its_own_value`.
//! - `a_relation_on_a_form_is_outside_its_value`.
//! - `what_identifies_a_form`: the canonical form, by the engine's own
//!   labelling (`dialog_query::rule::canonical::labelling`).
//! - `rules_a_and_b_as_stored`: the two rules of the brief as engine
//!   bodies over the proposed value, read and spelled again by the
//!   engine's decoder, with their bytes, and rule (a) run on a form.
//! - `a_constant_in_a_body_is_lifted_today`: a constant in the head and
//!   the same constant tied to the head by equalities of the body are
//!   one rule today.
//! - `the_engine_alone_given_a_constant_in_a_body`: the same spellings
//!   given to the engine as stored bodies, without the notation.
//! - `the_rule_as_written_beside_the_rule_compiled`: the rule as its
//!   author's form, as a canonical value, beside the compiled body, and
//!   what a replica does to run either.
//! - `one_rule_two_spellings_is_one_stored_rule`: the maintainer's
//!   requirement, run on what exists today, case by case.
//! - `the_core_form_of_a_definition_beside_its_body`: a definition as
//!   the canonical core form, a plain value, written from the engine's
//!   body and read back to the same rule, with bytes and times.
//! - `a_claim_as_a_canonical_form`: a claim as its form's value, for
//!   `design/macros/claim-stored-form.md`.
//! - `the_canonical_core_form_by_content_alone`: the canonical core
//!   form made from the form alone (a tied constant put in place, a
//!   variable used once a blank, sets, the labelling), and whether it is
//!   one value where the engine's body is one rule.
//! - `a_claim_as_plain_data`: a claim as a map of data, which holds no
//!   form, for the same document.
//! - `a_form_told_by_its_value_and_what_is_written_on_it`.
//! - `data_built_into_a_template_is_built_under_a_quote`: the rule that
//!   keeps a stored datum from being read as code.
//! - `a_symbol_and_a_key_have_one_spelling_as_a_form`.
//! - `a_pattern_that_writes_no_quote_does_not_take_one`: the rule that
//!   keeps an expansion expanded again from opening a quote.
//!
//! Every test prints lines that start `FORM`; the document cites them.
//!
//! Run: `cargo test -p dialog-notation --test form_value -- --nocapture --test-threads=1`
//!
//! Native only: these measure bytes, which do not differ in the browser.
//! No test here covers the browser: they are experiments for a design,
//! not tests of what the crates do.
#![cfg(not(target_arch = "wasm32"))]

use std::collections::{BTreeMap, BTreeSet};
use std::str::FromStr;
use std::time::Instant;

use anyhow::{Result, anyhow, bail};
use dialog_corpus::{Composite, Relation, Value};
use dialog_notation::phase::claim::Cardinality;
use dialog_notation::phase::{Claim, Type};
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
        // A symbol of no domain has one spelling as a form, the word:
        // `/todo` is `todo`. One spelled with the mark of a variable,
        // of the blank or of a run is that form as data, its quote.
        Syntax::Reference(name) => match name.strip_prefix('/') {
            Some(rest) if !rest.is_empty() && !rest.contains('/') => {
                let quoted = match rest {
                    "_" => Some(Node::Blank),
                    "..." => Some(Node::Word(rest.to_string())),
                    _ => rest
                        .strip_prefix('?')
                        .map(|name| Node::Variable(name.to_string())),
                };
                match quoted {
                    Some(quoted) => Node::Apply(vec![Node::Word("quote".to_string()), quoted]),
                    None => Node::Word(rest.to_string()),
                }
            }
            _ => Node::Word(name.clone()),
        },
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
                if held.iter().any(|(other, _)| *other == key) {
                    bail!("a struct that holds one key twice: {key:?}");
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

fn bytes_of(value: &Value) -> usize {
    match value {
        Value::Composite(composite) => composite.to_bytes().len(),
        _ => 0,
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

const OVERDUE: &str = "(app/overdue ?t)";
const OVERDUE_EXPANSION: &str = "(?t :todo/overdue true)";
/// The port's rule `:assert-each` (`tests/fixtures/core-form.clj`), its
/// pattern and its template.
const EACH_PATTERN: &str = "(app/assert-each #{... ?fact} ... {?key ?value} ... ?premise)";
const EACH_TEMPLATE: &str =
    "(app/do {:effect #{... (assert ?fact)} :when #{... ?premise} ... {?key ?value}})";
/// The same without the keyword pairs, which a relation on a form
/// replaces (the record, 2026-12-24, "Use at sign"): rule (b).
const EACH_PATTERN_B: &str = "(app/assert-each #{... ?fact} ... ?premise)";
const EACH_TEMPLATE_B: &str = "(app/do {:effect #{... (assert ?fact)} :when #{... ?premise}})";

#[test]
fn what_each_node_is() -> Result<()> {
    for text in [
        r#""text""#,
        "42",
        "true",
        ":open",
        "todo:1",
        "app/overdue",
        "deduce",
        "?t",
        "_",
        "[1 ?x]",
        "{:a 1 \"b\" ?x}",
        "{:a ?a ... ?rest}",
        "{?key ?value}",
        "#{1 2}",
        "#{}",
        "(f 1)",
        "[?first ... ?rest]",
        "#{... (assert ?a) ... (?op ?x)}",
        "'(a b)",
        "`(a ?b)",
        "(effect (:greet/member! ?name) @name :hello/world (p))",
    ] {
        let (node, relations) = form(text)?;
        let value = plain(&node, Layout::Proposed)?;
        println!(
            "FORM node {text}  =>  {}{}",
            shown(&value),
            relations
                .iter()
                .map(|(at, key, value)| format!(
                    "  with (<node at \"{at}\"> {key} {})",
                    shown_node(value)
                ))
                .collect::<String>()
        );
    }
    // A struct's key that is itself a list or a form has no place in a
    // map: the reader takes it today and the proposed value cannot.
    for text in ["{[1 2] 3}", "{(f x) 3}"] {
        let (node, _) = form(text)?;
        let refused = plain(&node, Layout::Proposed)
            .err()
            .ok_or_else(|| anyhow!("{text} has a value"))?;
        println!("FORM node {text}  =>  no value: {refused}");
    }
    Ok(())
}

/// How many nodes of each kind `node` holds.
#[derive(Default, Debug)]
struct Kinds {
    applications: usize,
    lists: usize,
    maps: usize,
    sets: usize,
    leaves: usize,
}

fn kinds(node: &Node, into: &mut Kinds) {
    match node {
        Node::Apply(parts) => {
            into.applications += 1;
            parts.iter().for_each(|part| kinds(part, into));
        }
        Node::List(items) => {
            into.lists += 1;
            items.iter().for_each(|item| kinds(item, into));
        }
        Node::Set(members) => {
            into.sets += 1;
            members.iter().for_each(|member| kinds(member, into));
        }
        Node::Map(entries) => {
            into.maps += 1;
            for (key, value) in entries {
                kinds(key, into);
                kinds(value, into);
            }
        }
        _ => into.leaves += 1,
    }
}

const FIXTURES: [(&str, &str); 13] = [
    ("core-form", include_str!("fixtures/core-form.clj")),
    (
        "core-form-keys",
        include_str!("fixtures/core-form-keys.clj"),
    ),
    ("core", include_str!("fixtures/core.clj")),
    ("grocery", include_str!("fixtures/grocery.clj")),
    ("haiku-todo", include_str!("fixtures/haiku-todo.clj")),
    ("todo", include_str!("fixtures/todo.clj")),
    ("done", include_str!("fixtures/done.clj")),
    ("notebook", include_str!("fixtures/notebook.clj")),
    (
        "notebook-views",
        include_str!("fixtures/notebook-views.clj"),
    ),
    ("table", include_str!("fixtures/table.clj")),
    ("table-views", include_str!("fixtures/table-views.clj")),
    ("chat", include_str!("fixtures/chat.clj")),
    ("layered-todo", include_str!("fixtures/layered-todo.clj")),
];

/// Every top form of the fixtures that reads and has a value both ways.
fn fixture_forms() -> Vec<(&'static str, Syntax, Node)> {
    let mut forms = Vec::new();
    for (name, text) in FIXTURES {
        let Ok(read) = read(text) else { continue };
        for form in &read {
            let Ok(syntax) = Syntax::try_from(form) else {
                continue;
            };
            let node = node(&syntax, "", &mut Vec::new());
            forms.push((name, syntax, node));
        }
    }
    forms
}

#[test]
fn bytes_of_the_forms() -> Result<()> {
    for (label, text) in [
        ("(a) pattern", OVERDUE),
        ("(a) template", OVERDUE_EXPANSION),
        ("port assert-each pattern", EACH_PATTERN),
        ("port assert-each template", EACH_TEMPLATE),
        ("(b) pattern", EACH_PATTERN_B),
        ("(b) template", EACH_TEMPLATE_B),
    ] {
        let today = tree(text)?.value()?;
        println!("FORM today {label}: {}", shown(&today));
        let today = bytes_of(&today);
        let (node, _) = form(text)?;
        let proposed = plain(&node, Layout::Proposed)?;
        let other = plain(&node, Layout::CallIsList)?;
        println!(
            "FORM bytes {label}: {} as written; {today} as today's value; {} proposed; {} with \
             the call as the plain list",
            text.len(),
            bytes_of(&proposed),
            bytes_of(&other),
        );
        println!("FORM value {label}: {}", shown(&proposed));
        println!("FORM value {label}, call as list: {}", shown(&other));
    }
    let mut totals: BTreeMap<&str, (usize, usize, usize, usize, usize)> = BTreeMap::new();
    let mut all = Kinds::default();
    let mut unvalued = 0;
    for (name, syntax, node) in fixture_forms() {
        let (Ok(today), Ok(proposed), Ok(other)) = (
            syntax.value(),
            plain(&node, Layout::Proposed),
            plain(&node, Layout::CallIsList),
        ) else {
            unvalued += 1;
            continue;
        };
        kinds(&node, &mut all);
        let total = totals.entry(name).or_default();
        total.0 += 1;
        total.1 += syntax.to_string().len();
        total.2 += bytes_of(&today);
        total.3 += bytes_of(&proposed);
        total.4 += bytes_of(&other);
    }
    let mut sum = (0, 0, 0, 0, 0);
    for (name, total) in &totals {
        println!(
            "FORM fixture {name}: {} forms; {} bytes printed; {} as today's value; {} proposed; \
             {} with the call as the plain list",
            total.0, total.1, total.2, total.3, total.4
        );
        sum = (
            sum.0 + total.0,
            sum.1 + total.1,
            sum.2 + total.2,
            sum.3 + total.3,
            sum.4 + total.4,
        );
    }
    println!(
        "FORM fixtures together: {} forms; {} bytes printed; {} as today's value; {} proposed; \
         {} with the call as the plain list; {unvalued} forms with no value one way or the other",
        sum.0, sum.1, sum.2, sum.3, sum.4
    );
    println!("FORM fixtures hold {all:?}");
    Ok(())
}

/// `node` with every set's members and every struct's entries in the
/// order their values keep them: two nodes that differ only in the
/// order such parts were written in are then equal.
fn ordered(node: &Node) -> Result<Node> {
    let key = |node: &Node| -> Result<Vec<u8>> {
        Ok(match plain(node, Layout::Proposed)? {
            Value::Composite(composite) => composite.to_bytes().into_owned(),
            other => format!("{other:?}").into_bytes(),
        })
    };
    Ok(match node {
        Node::List(items) => Node::List(items.iter().map(ordered).collect::<Result<_>>()?),
        Node::Apply(parts) => Node::Apply(parts.iter().map(ordered).collect::<Result<_>>()?),
        Node::Set(members) => {
            let mut members: Vec<Node> = members.iter().map(ordered).collect::<Result<_>>()?;
            let mut keyed: Vec<(Vec<u8>, Node)> = Vec::new();
            for member in members.drain(..) {
                keyed.push((key(&member)?, member));
            }
            keyed.sort_by(|one, other| one.0.cmp(&other.0));
            Node::Set(keyed.into_iter().map(|(_, member)| member).collect())
        }
        Node::Map(entries) => {
            let mut keyed: Vec<(Vec<u8>, (Node, Node))> = Vec::new();
            for (at, value) in entries {
                keyed.push((key(at)?, (at.clone(), ordered(value)?)));
            }
            keyed.sort_by(|one, other| one.0.cmp(&other.0));
            Node::Map(keyed.into_iter().map(|(_, entry)| entry).collect())
        }
        leaf => leaf.clone(),
    })
}

/// The marks are enough: a form's proposed value reads back as the
/// form, for every form of the fixtures, so nothing a rule needs of a
/// form is lost in the value.
#[test]
fn a_value_reads_back_as_its_form() -> Result<()> {
    // Nothing of the fixtures is passed over: every top form reads and
    // every one has a proposed value.
    let mut written = 0;
    for (name, text) in FIXTURES {
        let forms = read(text).map_err(|error| anyhow!("{name}: {error}"))?;
        for form in &forms {
            Syntax::try_from(form).map_err(|error| anyhow!("{name}: {error}"))?;
        }
        written += forms.len();
    }
    let mut read = 0;
    for (name, syntax, node) in fixture_forms() {
        let value = plain(&node, Layout::Proposed)
            .map_err(|error| anyhow!("{name}: {syntax} has no value: {error}"))?;
        let again = back(&value);
        assert_eq!(
            plain(&again, Layout::Proposed)?,
            value,
            "{name}: {syntax} is one value read back"
        );
        // A set and a struct come back in the order the value keeps.
        assert_eq!(
            ordered(&again)?,
            ordered(&node)?,
            "{name}: {syntax} reads back as itself"
        );
        read += 1;
    }
    println!("FORM read back: {read} forms of the fixtures, each from its proposed value");
    assert_eq!((written, read), (351, 351));
    Ok(())
}

/// A form that holds no word, variable or call is data, and its value
/// is that data: the list, the map and the set the notation's own
/// evaluation gives for it.
#[test]
fn a_form_that_is_data_is_its_own_value() -> Result<()> {
    let (node, _) = form(r#"[1 "a" {:k [true :open]} #{1 2}]"#)?;
    let natural = |n: u128| Value::UnsignedInt(n);
    let open = Value::Entity(dialog_corpus::Entity::from_str("open:")?);
    let inner = composite(Composite::list([Value::Boolean(true), open]))?;
    let record = composite(Composite::map([(Value::String("k".into()), inner)]))?;
    let set = composite(Composite::set([natural(1), natural(2)]))?;
    let data = composite(Composite::list([
        natural(1),
        Value::String("a".into()),
        record,
        set,
    ]))?;
    let value = plain(&node, Layout::Proposed)?;
    assert_eq!(value, data);
    let today = tree(r#"[1 "a" {:k [true :open]} #{1 2}]"#)?.value()?;
    println!(
        "FORM data: the form is the value it says, {} bytes; today's value of the same form is \
         {} bytes and is not that value: {}",
        bytes_of(&value),
        bytes_of(&today),
        today != data
    );
    Ok(())
}

/// `@key value` is taken out of the form's parts: the value, and so
/// whatever names it, is the same with and without it.
#[test]
fn a_relation_on_a_form_is_outside_its_value() -> Result<()> {
    let (with, relations) = form("(effect (:greet/member! ?name) @name :hello/world (p ?name))")?;
    let (without, none) = form("(effect (:greet/member! ?name) (p ?name))")?;
    assert_eq!(
        plain(&with, Layout::Proposed)?,
        plain(&without, Layout::Proposed)?
    );
    assert!(none.is_empty());
    assert_eq!(relations.len(), 1);
    let (at, key, value) = &relations[0];
    println!(
        "FORM relation: one value with and without `@name :hello/world`; beside it (<node at \
         \"{at}\"> {key} {}), the value a constant as itself",
        shown_node(value)
    );
    // Today the reader takes `@name` for a word, a part like any other.
    let today_with = tree("(effect (:greet/member! ?name) @name :hello/world (p ?name))")?;
    let today_without = tree("(effect (:greet/member! ?name) (p ?name))")?;
    assert_ne!(today_with.value()?, today_without.value()?);
    Ok(())
}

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
    atoms: usize,
    /// How many spellings the search compared.
    spelled: usize,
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
    let mut spelled = 0;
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
        |names| {
            spelled += 1;
            spell(names)
        },
    )?;
    Ok(Canonical {
        value: names
            .map(|names| plain(&renamed(node, &names), Layout::Proposed))
            .transpose()?,
        atoms: atoms.atoms.len(),
        spelled,
    })
}

/// The entity the canonical form of `text` gives, as `form:` and the
/// reference of the value.
fn identity(text: &str) -> Result<String> {
    let (node, _) = form(text)?;
    let value = canonical(&node)?
        .value
        .ok_or_else(|| anyhow!("the labelling refused {text}"))?;
    Ok(Syntax::entity_of(&value)?.to_string())
}

#[test]
fn what_identifies_a_form() -> Result<()> {
    let same = |label: &str, one: &str, other: &str| -> Result<()> {
        let (a, b) = (identity(one)?, identity(other)?);
        let today = tree(one)?.entity()? == tree(other)?.entity()?;
        println!(
            "FORM identity {label}: one entity {}; today one entity {today}",
            a == b
        );
        assert_eq!(a, b, "{label}: {one} and {other}");
        Ok(())
    };
    let apart = |label: &str, one: &str, other: &str| -> Result<()> {
        let (a, b) = (identity(one)?, identity(other)?);
        println!("FORM identity {label}: two entities {}", a != b);
        assert_ne!(a, b, "{label}: {one} and {other}");
        Ok(())
    };
    same(
        "other names",
        "(deduce (?t :todo/loud ?x) (?t :todo/text ?x))",
        "(deduce (?todo :todo/loud ?text) (?todo :todo/text ?text))",
    )?;
    same(
        "names exchanged",
        "(app/both #{(p ?a) (q ?b)} ?a ?b)",
        "(app/both #{(p ?b) (q ?a)} ?b ?a)",
    )?;
    same(
        "members of a set in another order",
        "(deduce {:when #{(?t :todo/text ?x) (?t :todo/state :open)} :assert #{(?t :todo/loud ?x)}})",
        "(deduce {:assert #{(?t :todo/loud ?x)} :when #{(?t :todo/state :open) (?t :todo/text ?x)}})",
    )?;
    same(
        "alike members a use tells apart",
        "(app/both #{(item ?a) (item ?b)} ?a [?b])",
        "(app/both #{(item ?y) (item ?x)} ?x [?y])",
    )?;
    same(
        "alike members nothing tells apart",
        "(app/both #{(item ?a) (item ?b)})",
        "(app/both #{(item ?b) (item ?a)})",
    )?;
    same(
        "a rule about syntax, respelled",
        "(deduce (?f :syntax/expansion `(app/do {:effect #{... (assert ?fact)} :when #{... ?premise}})) (?f :syntax/form `(app/assert-each #{... ?fact} ... ?premise)))",
        "(deduce (?form :syntax/expansion `(app/do {:when #{... ?p} :effect #{... (assert ?each)}})) (?form :syntax/form `(app/assert-each #{... ?each} ... ?p)))",
    )?;
    apart(
        "a use exchanged, which is another form",
        "(app/both #{(item ?a) (other ?b)} ?a ?b)",
        "(app/both #{(item ?a) (other ?b)} ?b ?a)",
    )?;
    apart("the empty set and a set of one", "(f #{})", "(f #{?m})")?;
    apart("a variable and a blank", "(f ?x)", "(f _)")?;
    apart(
        "premises written in order, exchanged",
        "(deduce (?t :todo/loud ?x) (?t :todo/text ?x) (?t :todo/state :open))",
        "(deduce (?t :todo/loud ?x) (?t :todo/state :open) (?t :todo/text ?x))",
    )?;
    apart("a tuple and a call", "(f [a b])", "(f (a b))")?;

    // What it costs, and where it stops: sets of members nothing tells
    // apart, nested.
    for (label, text) in [
        (
            "(a) as a rule",
            "(deduce (?f :syntax/expansion `(?t :todo/overdue true)) (?f :syntax/form `(app/overdue ?t)))",
        ),
        (
            "one set of four alike",
            "(f #{(m ?a) (m ?b) (m ?c) (m ?d)})",
        ),
        (
            "one set of six alike",
            "(f #{(m ?a) (m ?b) (m ?c) (m ?d) (m ?e) (m ?g)})",
        ),
        (
            "three sets of four alike",
            "(f #{(m ?a) (m ?b) (m ?c) (m ?d)} #{(n ?e) (n ?g) (n ?h) (n ?i)} #{(o ?j) (o ?k) (o ?l) (o ?m)})",
        ),
    ] {
        let (node, _) = form(text)?;
        let started = Instant::now();
        let made = canonical(&node)?;
        println!(
            "FORM canonical {label}: {} atoms; {} spellings compared; {:?}; refused: {}",
            made.atoms,
            made.spelled,
            started.elapsed(),
            made.value.is_none()
        );
    }
    Ok(())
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

fn map(entries: impl IntoIterator<Item = (&'static str, Ipld)>) -> Ipld {
    Ipld::Map(
        entries
            .into_iter()
            .map(|(key, value)| (key.to_string(), value))
            .collect(),
    )
}

/// The body of the ordinary rule a rule about syntax is over the
/// proposed value, in the engine's format 6: one conclusion that builds
/// the expansion's value, one premise that takes the form's value apart,
/// and, where `word` is given, the premise over the form's word that the
/// lowering writes today.
fn body(template: &Pattern, taken: &Pattern, word: Option<&str>) -> Result<Vec<u8>> {
    let entity = map([("type", map([("entity", map([]))]))]);
    let form = map([(
        "?",
        map([("name", Ipld::String("f".into())), ("type", entity)]),
    )]);
    let relation = |name: &str| {
        map([
            ("cardinality", Ipld::String("one".into())),
            ("the", map([("symbol:", Ipld::String(name.into()))])),
        ])
    };
    let mut when = vec![map([
        ("assert", relation("syntax.form/value")),
        (
            "where",
            map([
                ("is", ipld_core::serde::to_ipld(taken)?),
                ("of", form.clone()),
            ]),
        ),
    ])];
    if let Some(word) = word {
        when.push(map([
            ("assert", relation("syntax.form/operator")),
            (
                "where",
                map([
                    ("is", map([("text:", Ipld::String(word.into()))])),
                    ("of", form.clone()),
                ]),
            ),
        ]));
    }
    let rule = map([
        (
            "deduce",
            Ipld::List(vec![map([
                (
                    "attribute",
                    map([
                        ("cardinality", Ipld::String("many".into())),
                        ("the", Ipld::String("syntax.rule/expansion".into())),
                    ]),
                ),
                ("is", ipld_core::serde::to_ipld(template)?),
                (
                    "of",
                    map([("?", map([("name", Ipld::String("f".into()))]))]),
                ),
            ])]),
        ),
        ("when", Ipld::List(when)),
    ]);
    Ok(serde_ipld_dagcbor::to_vec(&map([
        ("format", Ipld::Integer(6)),
        ("rule", rule),
    ]))?)
}

/// A part of a stored body as the notation would write it: a variable
/// by its stored name, a symbol quoted, an application's map under its
/// mark.
fn spelled(part: &Ipld) -> String {
    let Ipld::Map(held) = part else {
        return format!("{part:?}");
    };
    let list = |items: &Ipld| match items {
        Ipld::List(items) => items.iter().map(spelled).collect::<Vec<_>>(),
        _ => Vec::new(),
    };
    if let Some(within) = held.get("match") {
        return spelled(within);
    }
    if let Some(Ipld::Map(variable)) = held.get("?") {
        return match variable.get("name") {
            Some(Ipld::String(name)) => format!("?{}", name.trim_start_matches('~')),
            _ => "_".to_string(),
        };
    }
    if let Some(items) = held.get("list") {
        let mut parts = list(items);
        if let Some(rest) = held.get("...") {
            parts.push(format!("... {}", spelled(rest)));
        }
        if let Some(each) = held.get("each") {
            parts.push(format!("... {}", spelled(each)));
        }
        if let Some(after) = held.get("after") {
            parts.extend(list(after));
        }
        return format!("[{}]", parts.join(" "));
    }
    if let Some(Ipld::List(entries)) = held.get("map") {
        let mut parts = Vec::new();
        for entry in entries {
            if let Ipld::List(pair) = entry
                && let [key, value] = pair.as_slice()
            {
                let key = match key {
                    Ipld::Map(key) => match key.get("text:") {
                        Some(Ipld::String(text)) => format!(":{text}"),
                        _ => spelled(&Ipld::Map(key.clone())),
                    },
                    other => spelled(other),
                };
                parts.push(format!("{key} {}", spelled(value)));
            }
        }
        if let Some(rest) = held.get("...") {
            parts.push(format!("... {}", spelled(rest)));
        }
        return format!("{{{}}}", parts.join(" "));
    }
    match held.iter().next() {
        Some((kind, Ipld::String(text))) if kind == "symbol:" => {
            format!("'{}", text.strip_prefix('/').unwrap_or(text))
        }
        Some((kind, Ipld::String(text))) if kind == "entity:" => match text.strip_suffix(':') {
            Some(name) => format!(":{name}"),
            None => text.clone(),
        },
        Some((kind, Ipld::String(text))) if kind == "text:" => format!("{text:?}"),
        Some((_, Ipld::Bool(flag))) => flag.to_string(),
        Some((_, Ipld::Integer(number))) => number.to_string(),
        _ => format!("{part:?}"),
    }
}

fn held<'a>(ipld: &'a Ipld, key: &str) -> Result<&'a Ipld> {
    match ipld {
        Ipld::Map(map) => map.get(key).ok_or_else(|| anyhow!("no `{key}`")),
        _ => bail!("not a map where `{key}` was looked for"),
    }
}

/// A canonical body as the rule it is, printed.
fn printed(body: &[u8]) -> Result<String> {
    let ipld: Ipld = serde_ipld_dagcbor::from_slice(body)?;
    let rule = held(&ipld, "rule")?;
    let (Ipld::List(writes), Ipld::List(premises)) = (held(rule, "deduce")?, held(rule, "when")?)
    else {
        bail!("a body whose writes or premises are not lists");
    };
    let mut lines = Vec::new();
    for write in writes {
        let Ipld::String(the) = held(held(write, "attribute")?, "the")? else {
            bail!("a relation that is not text");
        };
        lines.push(format!(
            "(deduce ({} :{the}* {})",
            spelled(held(write, "of")?),
            spelled(held(write, "is")?)
        ));
    }
    for premise in premises {
        let Ipld::String(the) = held(held(held(premise, "assert")?, "the")?, "symbol:")? else {
            bail!("a relation that is not text");
        };
        let within = held(premise, "where")?;
        lines.push(format!(
            "  ({} :{the} {})",
            spelled(held(within, "of")?),
            spelled(held(within, "is")?)
        ));
    }
    Ok(format!("{})", lines.join("\n")))
}

/// What the engine makes of a body built here: the canonical bytes, the
/// entity, and that it is stored as that entity and encodes to itself.
fn stored(body: &[u8]) -> Result<(Vec<u8>, String)> {
    let read = DeductiveRule::decode(body).map_err(|error| anyhow!("{error}"))?;
    let canonical = read.encode();
    let again = DeductiveRule::decode(&canonical).map_err(|error| anyhow!("{error}"))?;
    assert!(
        again.stored_as(&read.this()),
        "a body is stored as its entity"
    );
    assert_eq!(
        again.encode(),
        canonical,
        "a body decoded encodes to itself"
    );
    Ok((canonical, read.this().to_string()))
}

const PORT_CLAIMS: &str = r#"
(claim (:app.do/assert* any) :app.do.form/assert)
(claim (:app.do/retract* any) :app.do.form/retract)
(claim (:app.do/derive* any) :app.do.form/derive)
(claim (:app.do/writes* boolean) :app.do.form/writes)
(claim (:app.do/derives* boolean) :app.do.form/derives)
"#;

/// The bytes of the rules today's lowering compiles `text` to.
fn today(text: &str) -> Result<Vec<usize>> {
    let rules = Rules::read_by(&format!("{PORT_CLAIMS}\n{text}"), Eval::Engine)
        .map_err(|error| anyhow!("{error}"))?;
    Ok(rules.compiled().map(|rule| rule.encode().len()).collect())
}

#[test]
fn rules_a_and_b_as_stored() -> Result<()> {
    let compiled = |taken: &str, template: &str, layout: Layout, word: Option<&str>| {
        let (taken, _) = form(taken)?;
        let (template, _) = form(template)?;
        let mut made = Made::default();
        let taken = pattern(&taken, layout, &mut made)?;
        let template = pattern(&template, layout, &mut made)?;
        let (canonical, entity) = stored(&body(&template, &taken, word)?)?;
        Ok::<_, anyhow::Error>((canonical, entity, made.sets, taken, template))
    };

    // Rule (a).
    let (a, entity, _, taken, template) =
        compiled(OVERDUE, OVERDUE_EXPANSION, Layout::Proposed, None)?;
    println!(
        "FORM stored (a): {} bytes, {entity}, read and spelled again by the engine's decoder; \
         as the lowering writes it today {:?}",
        a.len(),
        today(
            "(deduce (?f :syntax/expansion `(?t :todo/overdue true)) :name :app/overdue\n  \
             (?f :syntax/form `(app/overdue ?t)))"
        )?
    );
    println!("FORM stored (a) printed:\n{}", printed(&a)?);
    let (with_word, _, _, _, _) = compiled(
        OVERDUE,
        OVERDUE_EXPANSION,
        Layout::Proposed,
        Some("app/overdue"),
    )?;
    let (call_list, _, _, _, _) = compiled(OVERDUE, OVERDUE_EXPANSION, Layout::CallIsList, None)?;
    println!(
        "FORM stored (a): {} bytes with the premise over the form's word kept; {} with the call \
         as the plain list",
        with_word.len(),
        call_list.len()
    );
    println!(
        "FORM stored (a), call as list, printed:\n{}",
        printed(&call_list)?
    );

    // The same rule under other names is the same body.
    let (other, other_entity, _, _, _) = {
        let (taken, _) = form("(app/overdue ?todo)")?;
        let (template, _) = form("(?todo :todo/overdue true)")?;
        let mut made = Made::default();
        let taken = pattern(&taken, Layout::Proposed, &mut made)?;
        let template = pattern(&template, Layout::Proposed, &mut made)?;
        let (canonical, entity) = stored(&body(&template, &taken, None)?)?;
        (canonical, entity, 0, taken, template)
    };
    assert_eq!(other, a, "names are no part of the body");
    assert_eq!(other_entity, entity);

    // Rule (a) run by the engine's own pattern: the form's value taken
    // apart, the expansion's value built.
    let (written, _) = form("(app/overdue thing:1)")?;
    let mut row = Match::new();
    assert!(taken.unify(&plain(&written, Layout::Proposed)?, &mut row)?);
    let built = template
        .build(&row)
        .ok_or_else(|| anyhow!("the template builds a value"))?;
    let (expected, _) = form("(thing:1 :todo/overdue true)")?;
    assert_eq!(built, plain(&expected, Layout::Proposed)?);
    println!(
        "FORM run (a): (app/overdue thing:1) gives {}, the value of (thing:1 :todo/overdue true)",
        shown(&built)
    );
    // It takes no form of another word, no tuple, and no call of two.
    for text in [
        "(app/other thing:1)",
        "[app/overdue thing:1]",
        "(app/overdue thing:1 2)",
    ] {
        let (written, _) = form(text)?;
        assert!(
            !taken.unify(&plain(&written, Layout::Proposed)?, &mut Match::new())?,
            "{text} is not taken"
        );
    }

    // Rule (b). The engine has no set pattern, so each set is written
    // as the list pattern that stands for it, which the engine reads.
    // A body with `set` where this has `list` is one byte shorter for
    // each, and no engine reads it yet.
    let (b, entity, sets, taken, template) =
        compiled(EACH_PATTERN_B, EACH_TEMPLATE_B, Layout::Proposed, None)?;
    println!(
        "FORM stored (b): one rule, {} bytes with its {sets} set patterns written as list \
         patterns, {entity}; {} with `set` in their place, which no engine reads; as the \
         lowering writes it today {:?}",
        b.len(),
        b.len() - sets,
        today(
            "(deduce (?f :syntax/expansion `(app/do {:effect #{... (assert ?fact)} :when #{... ?premise}}))\n  \
             :name :app/assert-each\n  (?f :syntax/form `(app/assert-each #{... ?fact} ... ?premise)))"
        )?
    );
    println!(
        "FORM stored (b) printed, a set pattern shown as a list:\n{}",
        printed(&b)?
    );
    let (with_word, _, _, _, _) = compiled(
        EACH_PATTERN_B,
        EACH_TEMPLATE_B,
        Layout::Proposed,
        Some("app/assert-each"),
    )?;
    let (call_list, _, _, _, _) =
        compiled(EACH_PATTERN_B, EACH_TEMPLATE_B, Layout::CallIsList, None)?;
    println!(
        "FORM stored (b): {} bytes with the premise over the form's word kept; {} with the call \
         as the plain list",
        with_word.len(),
        call_list.len()
    );
    // Respelled, it is the same body.
    let (respelled, _, _, _, _) = compiled(
        "(app/assert-each #{... ?each} ... ?p)",
        "(app/do {:when #{... ?p} :effect #{... (assert ?each)}})",
        Layout::Proposed,
        None,
    )?;
    assert_eq!(
        respelled, b,
        "names and the order of a struct are no part of the body"
    );

    // (b) run with tuples where the sets stand, which is what the list
    // patterns read: no member, and two.
    for (written, expected) in [
        (
            "(app/assert-each [] (p ?x))",
            "(app/do {:effect [] :when [(p ?x)]})",
        ),
        (
            "(app/assert-each [(?x :a 1) (?x :b 2)] (p ?x) (q ?x))",
            "(app/do {:effect [(assert (?x :a 1)) (assert (?x :b 2))] :when [(p ?x) (q ?x)]})",
        ),
    ] {
        let (written_node, _) = form(written)?;
        let mut row = Match::new();
        assert!(taken.unify(&plain(&written_node, Layout::Proposed)?, &mut row)?);
        let built = template
            .build(&row)
            .ok_or_else(|| anyhow!("the template builds a value"))?;
        let (expected, _) = form(expected)?;
        assert_eq!(built, plain(&expected, Layout::Proposed)?, "{written}");
    }
    println!(
        "FORM run (b): one rule takes a form with no fact and a form with two, with tuples where \
         its sets stand"
    );
    Ok(())
}

/// The entities of the rules `text` compiles to, or what refused it.
fn identities(text: &str) -> Result<Vec<String>> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&mut analyzer, text);
    if let Some(refused) = checked.refusals().next() {
        return Ok(vec![format!("refused: {}", refused.message)]);
    }
    Ok(checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this().to_string()),
            _ => None,
        })
        .collect())
}

/// The requirement of 2026-12-02: "query / rule where body has
/// `(= ?display :tui)` or `(= :tui ?display)` should lift `:tui` into a
/// head so different spelling does not affect identity or cause
/// override". It is built, in the notation's document phase
/// (`phase/closure.rs`), before the engine canonicalizes the rule: the
/// four spellings are one entity, and another constant is another.
#[test]
fn a_constant_in_a_body_is_lifted_today() -> Result<()> {
    const CLAIMS: &str = "(claim (:thing/size integer) :xyz.thing/size)\n\
                          (claim (:thing/kind entity) :xyz.thing/kind)\n";
    let spellings = [
        (
            "in the head",
            "(deduce (?x :thing/kind :small) (?x :thing/size ?n))",
        ),
        (
            "equal in the body",
            "(deduce (?x :thing/kind ?k) (?x :thing/size ?n) (?k = :small))",
        ),
        (
            "equal the other way",
            "(deduce (?x :thing/kind ?k) (?x :thing/size ?n) (:small = ?k))",
        ),
        (
            "through a second variable",
            "(deduce (?x :thing/kind ?k) (?x :thing/size ?n) (?j = :small) (?k = ?j))",
        ),
    ];
    let mut entities = Vec::new();
    for (label, text) in spellings {
        let given = identities(&format!("{CLAIMS}{text}"))?;
        println!("FORM lifted {label}: {given:?}");
        entities.push(given);
    }
    let distinct: BTreeSet<&Vec<String>> = entities.iter().collect();
    println!(
        "FORM lifted: {} spellings of one rule are {} entities today",
        entities.len(),
        distinct.len()
    );
    assert_eq!(distinct.len(), 1, "every spelling is one rule");
    assert_eq!(entities[0].len(), 1, "and it is one rule, not several");
    assert!(entities[0][0].starts_with("rule:"), "accepted, not refused");

    let other = identities(&format!(
        "{CLAIMS}(deduce (?x :thing/kind ?k) (?x :thing/size ?n) (?k = :large))"
    ))?;
    println!("FORM lifted another constant: {other:?}");
    assert_ne!(other, entities[0], "another constant is another rule");
    Ok(())
}

/// The engine alone, given the two spellings as stored bodies, without
/// the notation's document phase before it: does its canonical spelling
/// make them one? This records the answer; nothing here asserts which.
#[test]
fn the_engine_alone_given_a_constant_in_a_body() -> Result<()> {
    let variable = |name: &str| map([("?", map([("name", Ipld::String(name.into()))]))]);
    let small = || map([("text:", Ipld::String("small".into()))]);
    let size = || {
        map([
            (
                "assert",
                map([
                    ("cardinality", Ipld::String("one".into())),
                    (
                        "the",
                        map([("symbol:", Ipld::String("xyz.thing/size".into()))]),
                    ),
                ]),
            ),
            ("where", map([("is", variable("n")), ("of", variable("x"))])),
        ])
    };
    let rule = |kind: Ipld, more: Vec<Ipld>| -> Result<Vec<u8>> {
        let mut when = vec![size()];
        when.extend(more);
        Ok(serde_ipld_dagcbor::to_vec(&map([
            ("format", Ipld::Integer(6)),
            (
                "rule",
                map([
                    (
                        "deduce",
                        Ipld::List(vec![map([
                            (
                                "attribute",
                                map([
                                    ("cardinality", Ipld::String("one".into())),
                                    ("the", Ipld::String("xyz.thing/kind".into())),
                                ]),
                            ),
                            ("is", kind),
                            ("of", variable("x")),
                        ])]),
                    ),
                    ("when", Ipld::List(when)),
                ]),
            ),
        ]))?)
    };
    let equal = |this: Ipld, is: Ipld| {
        map([
            ("assert", Ipld::String("==".into())),
            ("where", map([("is", is), ("this", this)])),
        ])
    };
    let spellings = [
        ("in the head", rule(small(), Vec::new())?),
        (
            "equal in the body",
            rule(variable("k"), vec![equal(variable("k"), small())])?,
        ),
        (
            "equal the other way",
            rule(variable("k"), vec![equal(small(), variable("k"))])?,
        ),
    ];
    let mut entities = BTreeSet::new();
    for (label, body) in spellings {
        let given = match DeductiveRule::decode(&body) {
            Ok(read) => format!("{} ({} bytes)", read.this(), read.encode().len()),
            Err(error) => format!("refused: {error}"),
        };
        println!("FORM engine alone, {label}: {given}");
        entities.insert(given);
    }
    println!(
        "FORM engine alone: 3 spellings are {} answers",
        entities.len()
    );
    assert_eq!(entities.len(), 3, "the engine alone lifts nothing");
    assert!(entities.iter().all(|given| given.starts_with("rule:")));
    Ok(())
}

/// The two quoted forms of a rule about syntax read back from its value:
/// what it concludes and what it takes.
fn quoted(rule: &Node) -> Result<(Node, Node)> {
    let part = |premise: &Node| -> Result<Node> {
        let Node::Apply(parts) = premise else {
            bail!("a part of a rule about syntax is a form");
        };
        let Some(Node::Apply(quote)) = parts.get(2) else {
            bail!("a part of a rule about syntax holds a quoted form");
        };
        quote
            .get(1)
            .cloned()
            .ok_or_else(|| anyhow!("a quote holds a form"))
    };
    let Node::Apply(parts) = rule else {
        bail!("a rule is a form");
    };
    match parts.as_slice() {
        [_, concluded, taken] => Ok((part(concluded)?, part(taken)?)),
        _ => bail!("a rule about syntax of one premise"),
    }
}

/// The other answer to what is stored: the rule as its author's form,
/// as a canonical value, compiled by each replica. Its bytes beside the
/// compiled rule's, and what a replica does to run either: decode the
/// stored body, or read the value back, make the two patterns and
/// decode the body they give.
#[test]
fn the_rule_as_written_beside_the_rule_compiled() -> Result<()> {
    let whole = Pattern::Term(variable("v"));
    println!(
        "FORM frame: a rule that concludes the value it takes, its two patterns one variable, is \
         {} bytes as a stored body",
        stored(&body(&whole, &whole, None)?)?.0.len()
    );
    for (label, taken, template) in [
        ("(a)", OVERDUE, OVERDUE_EXPANSION),
        ("(b)", EACH_PATTERN_B, EACH_TEMPLATE_B),
    ] {
        let text =
            format!("(deduce (?f :syntax/expansion `{template}) (?f :syntax/form `{taken}))");
        let (node, _) = form(&text)?;
        let value = plain(&node, Layout::Proposed)?;
        let listed = plain(&node, Layout::CallIsList)?;
        let named = canonical(&node)?
            .value
            .ok_or_else(|| anyhow!("the labelling refused {text}"))?;
        println!(
            "FORM written {label}: {} bytes of text; {} as its value; {} as its canonical value; \
             {} with the call as the plain list",
            text.len(),
            bytes_of(&value),
            bytes_of(&named),
            bytes_of(&listed)
        );
        println!("FORM written {label} canonical: {}", shown(&named));

        let compile = |value: &Value| -> Result<Vec<u8>> {
            let (template, taken) = quoted(&back(value))?;
            let mut made = Made::default();
            let taken = pattern(&taken, Layout::Proposed, &mut made)?;
            let template = pattern(&template, Layout::Proposed, &mut made)?;
            body(&template, &taken, None)
        };
        let compiled = stored(&compile(&named)?)?.0;
        let from_names = stored(&compile(&value)?)?.0;
        assert_eq!(
            compiled, from_names,
            "the canonical value and the value as written compile to one body"
        );

        const TIMES: u32 = 200;
        let start = Instant::now();
        for _ in 0..TIMES {
            DeductiveRule::decode(&compiled).map_err(|error| anyhow!("{error}"))?;
        }
        let decode = start.elapsed() / TIMES;
        let start = Instant::now();
        for _ in 0..TIMES {
            DeductiveRule::decode(&compile(&named)?).map_err(|error| anyhow!("{error}"))?;
        }
        let both = start.elapsed() / TIMES;
        println!(
            "FORM written {label}: the compiled body is {} bytes; to have the rule a replica \
             takes {decode:?} from the stored body, {both:?} from the canonical value",
            compiled.len()
        );
    }
    Ok(())
}

/// The bodies of the rules a document defines, as the engine encodes
/// them, or the refusal.
fn bodies(text: &str) -> Result<Vec<Vec<u8>>> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&mut analyzer, text);
    if let Some(refused) = checked.refusals().next() {
        bail!("refused: {}", refused.message);
    }
    Ok(checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some(rule.encode()),
            _ => None,
        })
        .collect())
}

/// A stored body as JSON, to be read.
fn json(body: &[u8]) -> Result<String> {
    let ipld: Ipld = serde_ipld_dagcbor::from_slice(body)?;
    Ok(serde_json::to_string(&ipld)?)
}

const THING_CLAIMS: &str = "(claim (:thing/size integer) :xyz.thing/size)\n\
                            (claim (:thing/kind entity) :xyz.thing/kind)\n\
                            (claim (:thing/code any) :xyz.thing/code)\n\
                            (claim (:thing/big boolean) :xyz.thing/big)\n";

/// A term of a stored body as the notation writes it.
fn termed(term: &Ipld) -> Result<String> {
    let Ipld::Map(held) = term else {
        bail!("a term that is no map: {term:?}");
    };
    if let Some(Ipld::Map(variable)) = held.get("?") {
        return Ok(match variable.get("name") {
            Some(Ipld::String(name)) => format!("?{}", name.trim_start_matches('~')),
            _ => "_".into(),
        });
    }
    match held.iter().next() {
        Some((tag, Ipld::Bool(value))) if tag == "boolean:" => Ok(value.to_string()),
        Some((tag, Ipld::String(name))) if tag == "entity:" => Ok(match name.strip_suffix(':') {
            Some(keyword) => format!(":{keyword}"),
            None => name.clone(),
        }),
        Some((tag, Ipld::String(name))) if tag == "symbol:" => {
            Ok(name.trim_start_matches('/').to_string())
        }
        _ => bail!("a term this prototype does not write: {term:?}"),
    }
}

/// A pattern of a stored body as the form it takes, under
/// [`Layout::Proposed`]: the map under the mark is a call.
fn formed(pattern: &Ipld) -> Result<String> {
    let Ipld::Map(held) = pattern else {
        bail!("a pattern that is no map");
    };
    // The items of a list pattern, with its run where it stands.
    let items = |held: &BTreeMap<String, Ipld>| -> Result<Option<Vec<String>>> {
        let Some(Ipld::List(items)) = held.get("list") else {
            return Ok(None);
        };
        let mut parts = items.iter().map(formed).collect::<Result<Vec<_>>>()?;
        if let Some(rest) = held.get("...") {
            parts.push(format!("... {}", termed(rest)?));
        }
        if let Some(each) = held.get("each") {
            parts.push(format!("... {}", formed(each)?));
        }
        if let Some(Ipld::List(after)) = held.get("after") {
            for item in after {
                parts.push(formed(item)?);
            }
        }
        Ok(Some(parts))
    };
    if let Some(parts) = items(held)? {
        return Ok(format!("[{}]", parts.join(" ")));
    }
    if let Some(Ipld::List(entries)) = held.get("map") {
        if let [Ipld::List(entry)] = entries.as_slice()
            && let [key, Ipld::Map(parts)] = entry.as_slice()
            && termed(key).is_ok_and(|key| key == "()")
            && let Some(parts) = items(parts)?
        {
            return Ok(format!("({})", parts.join(" ")));
        }
        let mut fields = Vec::new();
        for entry in entries {
            let Ipld::List(entry) = entry else {
                bail!("an entry of a map pattern is a pair");
            };
            let [Ipld::Map(key), value] = entry.as_slice() else {
                bail!("an entry of a map pattern is a pair");
            };
            let Some(Ipld::String(name)) = key.get("text:") else {
                bail!("a key this prototype does not write");
            };
            fields.push(format!(":{name} {}", formed(value)?));
        }
        return Ok(format!("{{{}}}", fields.join(" ")));
    }
    termed(pattern)
}

/// The relation of a premise or a write as a claim's head writes it:
/// the name, starred where it holds many, with its type where the body
/// says one.
fn related(the: &str, many: bool, kind: Option<&str>) -> String {
    let name = format!(":{the}{}", if many { "*" } else { "" });
    match kind {
        Some(kind) => format!("({name} {kind})"),
        None => name,
    }
}

/// The canonical core form of a stored body, as text: its writes and
/// its premises sets of `(of relation is)`, a pattern a quoted form.
/// Only what the two rules measured here hold is written.
fn core_text(body: &[u8]) -> Result<String> {
    let ipld: Ipld = serde_ipld_dagcbor::from_slice(body)?;
    let rule = held(&ipld, "rule")?;
    let (Ipld::List(writes), Ipld::List(premises)) = (held(rule, "deduce")?, held(rule, "when")?)
    else {
        bail!("a body whose writes or premises are not lists");
    };
    let is = |term: &Ipld| -> Result<String> {
        match term {
            Ipld::Map(held) if held.contains_key("match") => {
                Ok(format!("`{}", formed(&held["match"])?))
            }
            _ => termed(term),
        }
    };
    let mut asserted = Vec::new();
    for write in writes {
        let attribute = held(write, "attribute")?;
        let Ipld::String(the) = held(attribute, "the")? else {
            bail!("a relation that is not text");
        };
        let many =
            matches!(held(attribute, "cardinality"), Ok(Ipld::String(many)) if many == "many");
        let kind = match held(attribute, "as") {
            Ok(Ipld::String(kind)) => Some(kind.trim_end_matches(':').to_string()),
            _ => None,
        };
        asserted.push(format!(
            "({} {} {})",
            termed(held(write, "of")?)?,
            related(the, many, kind.as_deref()),
            is(held(write, "is")?)?
        ));
    }
    let mut when = Vec::new();
    for premise in premises {
        let relation = held(premise, "assert")?;
        let Ipld::String(the) = held(held(relation, "the")?, "symbol:")? else {
            bail!("a relation that is not text");
        };
        let many = matches!(held(relation, "cardinality")?, Ipld::String(many) if many == "many");
        let within = held(premise, "where")?;
        let value = held(within, "is")?;
        let kind = match value {
            Ipld::Map(term) => match term.get("?") {
                Some(Ipld::Map(variable)) => match variable.get("type") {
                    Some(typed) => match held(typed, "type")? {
                        Ipld::Map(kinds) => kinds.keys().next().cloned(),
                        _ => None,
                    },
                    None => None,
                },
                _ => None,
            },
            _ => None,
        };
        when.push(format!(
            "({} {} {})",
            termed(held(within, "of")?)?,
            related(the, many, kind.as_deref()),
            is(value)?
        ));
    }
    Ok(format!(
        "(deduce {{:assert #{{{}}} :when #{{{}}}}})",
        asserted.join(" "),
        when.join(" ")
    ))
}

/// The stored body a canonical core form says, read from its node: the
/// other way of [`core_text`].
fn core_body(rule: &Node) -> Result<Vec<u8>> {
    let Node::Apply(parts) = rule else {
        bail!("a rule is a form");
    };
    let [Node::Word(_), Node::Map(fields)] = parts.as_slice() else {
        bail!("a core form is its word and one struct");
    };
    let field = |name: &str| -> Result<&[Node]> {
        fields
            .iter()
            .find_map(|(key, value)| match (key, value) {
                (Node::Constant(Value::String(key)), Node::Set(members)) if key == name => {
                    Some(members.as_slice())
                }
                _ => None,
            })
            .ok_or_else(|| anyhow!("a core form holds a set under {name}"))
    };
    // The relation's name, whether it holds many, and its type.
    let relation = |node: &Node| -> Result<(String, bool, Option<String>)> {
        let (name, kind) = match node {
            Node::Apply(parts) => match parts.as_slice() {
                [name, Node::Word(kind)] => (name, Some(kind.clone())),
                _ => bail!("a relation with its type is `(name type)`"),
            },
            name => (name, None),
        };
        let Node::Constant(Value::Entity(entity)) = name else {
            bail!("a relation is a keyword");
        };
        let spelled = entity.to_string();
        let spelled = spelled.trim_end_matches(':');
        Ok(match spelled.strip_suffix('*') {
            Some(the) => (the.to_string(), true, kind),
            None => (spelled.to_string(), false, kind),
        })
    };
    let term = |node: &Node, kind: Option<Ipld>| -> Result<Ipld> {
        let typed = |mut variable: Vec<(&'static str, Ipld)>| {
            if let Some(kind) = &kind {
                variable.push(("type", map([("type", kind.clone())])));
            }
            map([("?", map(variable))])
        };
        Ok(match node {
            Node::Variable(name) => typed(vec![("name", Ipld::String(name.clone()))]),
            Node::Blank => typed(Vec::new()),
            Node::Constant(value) => ipld_core::serde::to_ipld(value)?,
            Node::Apply(quote) => match quote.as_slice() {
                [Node::Word(_), form] => {
                    let mut made = Made::default();
                    ipld_core::serde::to_ipld(pattern(form, Layout::Proposed, &mut made)?)?
                }
                _ => bail!("a quoted form holds one form"),
            },
            other => bail!("a term this prototype does not read: {other:?}"),
        })
    };
    let triple = |node: &Node| -> Result<(Node, Node, Node)> {
        match node {
            Node::Apply(parts) if parts.len() == 3 => {
                Ok((parts[0].clone(), parts[1].clone(), parts[2].clone()))
            }
            _ => bail!("a premise or a write is `(of relation is)`"),
        }
    };
    let kinded = |kind: &str| Ipld::Map([(kind.to_string(), map([]))].into_iter().collect());
    let mut writes = Vec::new();
    for write in field("assert")? {
        let (of, related, is) = triple(write)?;
        let (the, many, kind) = relation(&related)?;
        let mut attribute = vec![("the", Ipld::String(the))];
        if many {
            attribute.push(("cardinality", Ipld::String("many".into())));
        }
        if let Some(kind) = kind {
            attribute.push(("as", Ipld::String(format!("{kind}:"))));
        }
        writes.push(map([
            ("attribute", map(attribute)),
            ("is", term(&is, None)?),
            ("of", term(&of, None)?),
        ]));
    }
    let mut when = Vec::new();
    for premise in field("when")? {
        let (of, related, is) = triple(premise)?;
        let (the, many, kind) = relation(&related)?;
        let cardinality = if many { "many" } else { "one" };
        when.push(map([
            (
                "assert",
                map([
                    ("cardinality", Ipld::String(cardinality.into())),
                    ("the", map([("symbol:", Ipld::String(the))])),
                ]),
            ),
            (
                "where",
                map([
                    ("is", term(&is, kind.as_deref().map(kinded))?),
                    ("of", term(&of, Some(kinded("entity")))?),
                ]),
            ),
        ]));
    }
    Ok(serde_ipld_dagcbor::to_vec(&map([
        ("format", Ipld::Integer(6)),
        (
            "rule",
            map([("deduce", Ipld::List(writes)), ("when", Ipld::List(when))]),
        ),
    ]))?)
}

/// The entities of the rules today's lowering compiles a rule about
/// syntax to.
fn lowered(text: &str) -> Result<Vec<String>> {
    let rules = Rules::read_by(&format!("{PORT_CLAIMS}\n{text}"), Eval::Engine)
        .map_err(|error| anyhow!("{error}"))?;
    Ok(rules
        .compiled()
        .map(|rule| rule.this().to_string())
        .collect())
}

const ORDINARY: &str = "(deduce (?x :thing/big true) (?x :thing/size ?n) (?x :thing/kind :small))";

/// The maintainer's requirement of 2026-12-24: "if I write rule in one
/// replica and you wrote it in another and we used different variable
/// names and wrote premises in different order stored rule should come
/// out the same". Each case is run on what exists today; what is not
/// one stored rule today is printed and not asserted.
#[test]
fn one_rule_two_spellings_is_one_stored_rule() -> Result<()> {
    let ordinary = |text: &str| -> Result<Vec<String>> {
        bodies(&format!("{THING_CLAIMS}{text}"))?
            .iter()
            .map(|body| {
                DeductiveRule::decode(body)
                    .map(|rule| rule.this().to_string())
                    .map_err(|error| anyhow!("{error}"))
            })
            .collect()
    };
    let first = ordinary(ORDINARY)?;
    for (label, text) in [
        (
            "other names, premises exchanged",
            "(deduce (?thing :thing/big true) (?thing :thing/kind :small) (?thing :thing/size ?size))",
        ),
        (
            "the core form",
            "(deduce {:when #{(?x :thing/size ?n) (?x :thing/kind :small)} \
             :assert #{(?x :thing/big true)}})",
        ),
        (
            "the core form, other names and order",
            "(deduce {:assert #{(?t :thing/big true)} \
             :when #{(?t :thing/kind :small) (?t :thing/size ?s)}})",
        ),
        (
            "numbers for names, exchanged",
            "(deduce (?1 :thing/big true) (?1 :thing/size ?0) (?1 :thing/kind :small))",
        ),
        (
            "the constant by an equality",
            "(deduce (?x :thing/big true) (?x :thing/size ?n) (?x :thing/kind ?k) (?k = :small))",
        ),
        (
            "the equality the other way",
            "(deduce (?x :thing/big true) (?x :thing/size ?n) (?x :thing/kind ?k) (:small = ?k))",
        ),
    ] {
        let found = ordinary(text);
        let one = matches!(&found, Ok(found) if *found == first);
        println!("FORM conformance, an ordinary rule, {label}: one stored rule {one}");
        assert!(one, "{label}: {found:?}");
    }

    // Found by the review of this design: spellings of one rule that
    // are two stored rules today. The third is two for its number, which
    // a `deduce` keeps and compares (#1145), and not for standing inside
    // a pattern: with a keyword there it is one rule.
    for (label, one, other, same) in [
        (
            "a comparison read from its other side",
            "(deduce (?x :thing/big true) (?x :thing/size ?n) (?n > 3))",
            "(deduce (?x :thing/big true) (?x :thing/size ?n) (3 < ?n))",
            false,
        ),
        (
            "the inputs of a sum exchanged",
            "(deduce (?x :thing/size ?m) (?x :thing/size ?n) ({:of ?n :with 1} math/sum ?m))",
            "(deduce (?x :thing/size ?m) (?x :thing/size ?n) ({:of 1 :with ?n} math/sum ?m))",
            false,
        ),
        (
            "a number inside a pattern, written and tied by an equality",
            "(deduce (?x :thing/big true) (?x :thing/code {:a 1}))",
            "(deduce (?x :thing/big true) (?x :thing/code {:a ?a}) (?a = 1))",
            false,
        ),
        (
            "a keyword inside a pattern, written and tied by an equality",
            "(deduce (?x :thing/big true) (?x :thing/code {:a :open}))",
            "(deduce (?x :thing/big true) (?x :thing/code {:a ?a}) (?a = :open))",
            true,
        ),
    ] {
        let (one, other) = (ordinary(one)?, ordinary(other)?);
        println!(
            "FORM conformance, an ordinary rule, {label}: one stored rule {}",
            one == other
        );
        assert!(
            one.iter()
                .chain(&other)
                .all(|found| found.starts_with("rule:"))
        );
        assert_eq!(one == other, same, "{label}");
    }

    let pairs = [
        (
            "rule (a) with a name, other names",
            "(deduce (?f :syntax/expansion `(?t :todo/overdue true)) :name :app/overdue\n  \
             (?f :syntax/form `(app/overdue ?t)))",
            "(deduce (?form :syntax/expansion `(?todo :todo/overdue true)) :name :app/overdue\n  \
             (?form :syntax/form `(app/overdue ?todo)))",
        ),
        (
            "rule (a) with no name, other names",
            "(deduce (?f :syntax/expansion `(?t :todo/overdue true))\n  \
             (?f :syntax/form `(app/overdue ?t)))",
            "(deduce (?form :syntax/expansion `(?todo :todo/overdue true))\n  \
             (?form :syntax/form `(app/overdue ?todo)))",
        ),
        (
            "rule (b) with a name, other names and its struct in another order",
            "(deduce (?f :syntax/expansion `(app/do {:effect #{... (assert ?fact)} \
             :when #{... ?premise}})) :name :app/assert-each\n  \
             (?f :syntax/form `(app/assert-each #{... ?fact} ... ?premise)))",
            "(deduce (?g :syntax/expansion `(app/do {:when #{... ?p} \
             :effect #{... (assert ?each)}})) :name :app/assert-each\n  \
             (?g :syntax/form `(app/assert-each #{... ?each} ... ?p)))",
        ),
        (
            "a set pattern naming two members, in two orders",
            "(deduce (?f :syntax/expansion `(app/both ?a ?b)) :name :app/pair\n  \
             (?f :syntax/form `(app/pair #{(first ?a) (second ?b)})))",
            "(deduce (?f :syntax/expansion `(app/both ?a ?b)) :name :app/pair\n  \
             (?f :syntax/form `(app/pair #{(second ?b) (first ?a)})))",
        ),
    ];
    for ((label, one, other), expected) in pairs.into_iter().zip([true, false, true, false]) {
        let (one, other) = (lowered(one)?, lowered(other)?);
        let same = one == other;
        println!("FORM conformance, {label}: one stored rule today {same}");
        assert!(
            !one.is_empty() && !other.is_empty(),
            "{label}: rules are defined"
        );
        assert_eq!(same, expected, "{label}");
    }
    Ok(())
}

/// The canonical form of a definition in the core form's shape, as a
/// plain value, beside the engine's body: whether the two hold the same
/// (a body is written as the form, the form read back as a body, and
/// the engine names the same rule), their bytes, and what a replica
/// does to have the rule from each.
#[test]
fn the_core_form_of_a_definition_beside_its_body() -> Result<()> {
    let ordinary = bodies(&format!("{THING_CLAIMS}{ORDINARY}"))?
        .into_iter()
        .next()
        .ok_or_else(|| anyhow!("a rule"))?;
    let (taken, _) = form(OVERDUE)?;
    let (template, _) = form(OVERDUE_EXPANSION)?;
    let mut made = Made::default();
    let taken = pattern(&taken, Layout::Proposed, &mut made)?;
    let template = pattern(&template, Layout::Proposed, &mut made)?;
    let (a, _) = stored(&body(&template, &taken, None)?)?;
    let (taken, _) = form(EACH_PATTERN_B)?;
    let (template, _) = form(EACH_TEMPLATE_B)?;
    let taken = pattern(&taken, Layout::Proposed, &mut made)?;
    let template = pattern(&template, Layout::Proposed, &mut made)?;
    let (b, _) = stored(&body(&template, &taken, None)?)?;

    for (label, stored_body) in [
        ("an ordinary rule", ordinary),
        ("rule (a)", a),
        ("rule (b), lists where its sets stand", b),
    ] {
        let entity = DeductiveRule::decode(&stored_body)
            .map_err(|error| anyhow!("{error}"))?
            .this()
            .to_string();
        println!(
            "FORM core {label}, the engine's body: {}",
            json(&stored_body)?
        );
        let text = core_text(&stored_body)?;
        println!("FORM core {label}, the core form: {text}");
        let (node, _) = form(&text)?;
        let value = plain(&node, Layout::Proposed)?;
        let listed = plain(&node, Layout::CallIsList)?;
        println!("FORM core {label}, its value: {}", shown(&value));

        // Back: the value's bytes, read, are the body of the same rule.
        let bytes = match &value {
            Value::Composite(composite) => composite.to_bytes().into_owned(),
            _ => bail!("a core form is a composite"),
        };
        let read = |bytes: &[u8]| -> Result<Vec<u8>> {
            let composite = Composite::from_bytes(bytes).map_err(|error| anyhow!("{error}"))?;
            core_body(&back(&Value::from(composite)))
        };
        let again = DeductiveRule::decode(&read(&bytes)?).map_err(|error| anyhow!("{error}"))?;
        assert_eq!(again.this().to_string(), entity, "{label}: one rule");
        assert_eq!(again.encode(), stored_body, "{label}: one body");

        const TIMES: u32 = 300;
        let start = Instant::now();
        for _ in 0..TIMES {
            DeductiveRule::decode(&stored_body).map_err(|error| anyhow!("{error}"))?;
        }
        let decode = start.elapsed() / TIMES;
        let start = Instant::now();
        for _ in 0..TIMES {
            read(&bytes)?;
        }
        let walk = start.elapsed() / TIMES;
        let rule = DeductiveRule::decode(&stored_body).map_err(|error| anyhow!("{error}"))?;
        let start = Instant::now();
        for _ in 0..TIMES {
            rule.encode();
        }
        let encode = start.elapsed() / TIMES;
        let start = Instant::now();
        for _ in 0..TIMES {
            let (node, _) = form(&core_text(&stored_body)?)?;
            plain(&node, Layout::Proposed)?;
        }
        let write = start.elapsed() / TIMES;
        println!(
            "FORM core {label}: {entity}; the body {} bytes, the core form {} as its value, {} \
             with the call as the plain list, {} as text",
            stored_body.len(),
            bytes.len(),
            bytes_of(&listed),
            text.len()
        );
        println!(
            "FORM core {label}: to have the rule, {decode:?} from the body; from the value that \
             and {walk:?} to read the value into a body. To store it, {encode:?} to encode the \
             body; for the value that and {write:?} through text"
        );
    }
    Ok(())
}

/// A claim as a canonical form in the proposed value, for
/// `design/macros/claim-stored-form.md`: the relation in full with its
/// type, the short name left out as a fact beside it. What two claims
/// are one, and that a rule's core form writes a typed relation as the
/// same value.
#[test]
fn a_claim_as_a_canonical_form() -> Result<()> {
    let claim = |text: &str| -> Result<(Value, String)> {
        let (node, _) = form(text)?;
        let value = plain(&node, Layout::Proposed)?;
        let entity = Syntax::entity_of(&value)?.to_string();
        Ok((value, entity))
    };
    let record = "(claim (:xyz.chat/say {:text text :at natural}))";
    for text in [
        record,
        "(claim (:xyz.chat/say {:text natural}))",
        "(claim (:xyz.badge/tag* keyword))",
        "(claim (:xyz.badge/tag* entity))",
        "(claim (:xyz.thing/size integer))",
    ] {
        let (value, entity) = claim(text)?;
        println!(
            "FORM claim {text}: {} bytes written, {} as its value, {entity}; {}",
            text.len(),
            bytes_of(&value),
            shown(&value)
        );
    }
    let same = |one: &str, other: &str| -> Result<bool> { Ok(claim(one)?.1 == claim(other)?.1) };
    assert!(
        same(record, "(claim (:xyz.chat/say {:at natural :text text}))")?,
        "a record's members in another order are one claim"
    );
    assert!(
        !same(record, "(claim (:xyz.chat/say {:text natural}))")?,
        "another type under one relation is another claim"
    );
    assert!(
        !same(
            "(claim (:xyz.badge/tag* keyword))",
            "(claim (:xyz.badge/tag keyword))"
        )?,
        "one and many are two claims"
    );
    println!(
        "FORM claim: members reordered are one claim; another type, or many for one, is another"
    );

    // As the reader takes it today, with its short name inside.
    let (written, relations) = form("(claim (:chat/say {:text text :at natural}) :xyz.chat/say)")?;
    println!(
        "FORM claim as written today: {} bytes as its value, {} relations beside it; {}",
        bytes_of(&plain(&written, Layout::Proposed)?),
        relations.len(),
        shown(&plain(&written, Layout::Proposed)?)
    );

    // A typed relation in a rule's core form is the claim's own head.
    let (head, _) = form("(:xyz.thing/size integer)")?;
    let (Node::Apply(parts), _) = form("(claim (:xyz.thing/size integer))")? else {
        bail!("a claim is a form");
    };
    assert_eq!(
        Some(&head),
        parts.get(1),
        "a claim holds the head a rule's core form writes for a typed relation"
    );
    Ok(())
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

/// Whether the canonical core form, a plain value, is one value for the
/// spellings the engine's canonical body is one rule for, with nothing
/// of the engine but its labelling. Each case is a second spelling of
/// the rule before it, or another rule; the engine's verdict on the
/// ordinary rule's cases is printed beside the value's.
#[test]
fn the_canonical_core_form_by_content_alone() -> Result<()> {
    let entity = |text: &str| -> Result<String> {
        Ok(Syntax::entity_of(&canonical_core(text)?)?.to_string())
    };
    let engine = |text: &str| -> Vec<String> {
        match bodies(&format!("{THING_CLAIMS}{text}")) {
            Ok(bodies) => bodies
                .iter()
                .map(|body| match DeductiveRule::decode(body) {
                    Ok(rule) => rule.this().to_string(),
                    Err(error) => format!("refused: {error}"),
                })
                .collect(),
            Err(error) => vec![format!("refused: {error}")],
        }
    };
    let ordinary = "(deduce {:assert #{(?x :thing/big true)} \
                    :when #{(?x :thing/size ?n) (?x :thing/kind :small)}})";
    let overdue = "(deduce {:assert #{(?f :syntax/expansion `(?t :todo/overdue true))} \
                   :when #{(?f :syntax/form `(app/overdue ?t))}})";
    let each = "(deduce {:assert #{(?f :syntax/expansion `(app/do {:effect #{... (assert ?fact)} \
                :when #{... ?premise}}))} \
                :when #{(?f :syntax/form `(app/assert-each #{... ?fact} ... ?premise))}})";
    let pair = "(deduce {:assert #{(?f :syntax/expansion `(app/both ?a ?b))} \
                :when #{(?f :syntax/form `(app/pair #{(first ?a) (second ?b)}))}})";
    let cases: [(&str, &str, &str, bool, bool); 17] = [
        (
            "an ordinary rule, other names and premises exchanged",
            ordinary,
            "(deduce {:when #{(?t :thing/kind :small) (?t :thing/size ?s)} \
             :assert #{(?t :thing/big true)}})",
            true,
            true,
        ),
        (
            "an ordinary rule, a premise written twice",
            ordinary,
            "(deduce {:assert #{(?x :thing/big true)} \
             :when #{(?x :thing/size ?n) (?x :thing/size ?n) (?x :thing/kind :small)}})",
            true,
            true,
        ),
        (
            "an ordinary rule, a premise twice under two names",
            ordinary,
            "(deduce {:assert #{(?x :thing/big true)} \
             :when #{(?x :thing/size ?n) (?x :thing/size ?m) (?x :thing/kind :small)}})",
            true,
            true,
        ),
        (
            "an ordinary rule, the constant by an equality",
            ordinary,
            "(deduce {:assert #{(?x :thing/big true)} \
             :when #{(?x :thing/size ?n) (?x :thing/kind ?k) (?k = :small)}})",
            true,
            true,
        ),
        (
            "an ordinary rule, the equality the other way",
            ordinary,
            "(deduce {:assert #{(?x :thing/big true)} \
             :when #{(?x :thing/size ?n) (:small = ?k) (?x :thing/kind ?k)}})",
            true,
            true,
        ),
        (
            "an ordinary rule, a blank for the variable used once",
            ordinary,
            "(deduce {:assert #{(?x :thing/big true)} \
             :when #{(?x :thing/size _) (?x :thing/kind :small)}})",
            true,
            true,
        ),
        (
            "an ordinary rule, another constant",
            ordinary,
            "(deduce {:assert #{(?x :thing/big true)} \
             :when #{(?x :thing/size ?n) (?x :thing/kind :large)}})",
            false,
            true,
        ),
        (
            "an ordinary rule, the variable used once now used twice",
            ordinary,
            "(deduce {:assert #{(?x :thing/big true)} \
             :when #{(?x :thing/size ?n) (?x :thing/kind :small) (?y :thing/size ?n)}})",
            false,
            true,
        ),
        (
            "a constant inside a pattern, written and tied by an equality",
            "(deduce {:assert #{(?x :thing/big true)} :when #{(?x :thing/code {:a :open})}})",
            "(deduce {:assert #{(?x :thing/big true)} \
             :when #{(?x :thing/code {:a ?a}) (?a = :open)}})",
            true,
            false,
        ),
        (
            "a comparison read from its other side",
            "(deduce {:assert #{(?x :thing/big true)} :when #{(?x :thing/size ?n) (?n > 3)}})",
            "(deduce {:assert #{(?x :thing/big true)} :when #{(?x :thing/size ?n) (3 < ?n)}})",
            false,
            false,
        ),
        (
            "the inputs of a sum exchanged",
            "(deduce {:assert #{(?x :thing/size ?m)} \
             :when #{(?x :thing/size ?n) ({:of ?n :with 1} math/sum ?m)}})",
            "(deduce {:assert #{(?x :thing/size ?m)} \
             :when #{(?x :thing/size ?n) ({:of 1 :with ?n} math/sum ?m)}})",
            false,
            false,
        ),
        (
            "rule (a), other names",
            overdue,
            "(deduce {:when #{(?form :syntax/form `(app/overdue ?todo))} \
             :assert #{(?form :syntax/expansion `(?todo :todo/overdue true))}})",
            true,
            false,
        ),
        (
            "rule (a), another word",
            overdue,
            "(deduce {:assert #{(?f :syntax/expansion `(?t :todo/overdue true))} \
             :when #{(?f :syntax/form `(app/late ?t))}})",
            false,
            false,
        ),
        (
            "rule (b), other names and its struct in another order",
            each,
            "(deduce {:assert #{(?g :syntax/expansion `(app/do {:when #{... ?p} \
             :effect #{... (assert ?each)}}))} \
             :when #{(?g :syntax/form `(app/assert-each #{... ?each} ... ?p))}})",
            true,
            false,
        ),
        (
            "a set pattern naming two members, in two orders",
            pair,
            "(deduce {:assert #{(?f :syntax/expansion `(app/both ?a ?b))} \
             :when #{(?f :syntax/form `(app/pair #{(second ?b) (first ?a)}))}})",
            true,
            false,
        ),
        (
            "a set pattern, its two members' variables exchanged",
            pair,
            "(deduce {:assert #{(?f :syntax/expansion `(app/both ?a ?b))} \
             :when #{(?f :syntax/form `(app/pair #{(first ?b) (second ?a)}))}})",
            false,
            false,
        ),
        (
            "a pattern's variable the template leaves out, and a blank",
            "(deduce {:assert #{(?f :syntax/expansion `(app/seen))} \
             :when #{(?f :syntax/form `(app/see ?t))}})",
            "(deduce {:assert #{(?f :syntax/expansion `(app/seen))} \
             :when #{(?f :syntax/form `(app/see _))}})",
            true,
            false,
        ),
    ];
    for (label, one, other, same, ordinary) in cases {
        let by_value = entity(one)? == entity(other)?;
        let by_engine = if ordinary {
            let (one, other) = (engine(one), engine(other));
            let refused = one
                .iter()
                .chain(&other)
                .any(|found| found.starts_with("refused"));
            match (refused, one == other) {
                (true, _) => format!("refused {other:?}"),
                (false, same) => format!("{same}"),
            }
        } else {
            "not asked".to_string()
        };
        println!("FORM core, {label}: one value {by_value}; one rule in the engine: {by_engine}");
        assert_eq!(by_value, same, "{label}");
        if ordinary {
            // Today the engine agrees, but where a constant is tied by an
            // equality in the core form's shape, which nothing lifts.
            let lifted = !label.contains("equality");
            assert_eq!(by_engine, format!("{}", same && lifted), "{label}");
        }
    }

    for (label, text) in [("ordinary", ordinary), ("(a)", overdue), ("(b)", each)] {
        let value = canonical_core(text)?;
        let listed = plain(&back(&value), Layout::CallIsList)?;
        const TIMES: u32 = 50;
        let start = Instant::now();
        for _ in 0..TIMES {
            canonical_core(text)?;
        }
        println!(
            "FORM core {label}: {} bytes of text; {} as its canonical value, {} with the call as \
             the plain list; made from the text in {:?}; {}",
            text.len(),
            bytes_of(&value),
            bytes_of(&listed),
            start.elapsed() / TIMES,
            shown(&value)
        );
    }
    Ok(())
}

/// A third answer to what a rule about syntax reads: a form told by its
/// value and by what is written on it with `@key value`, where the
/// value alone leaves the relations out. The entity is of the pair of
/// the value and the set of `[place key value]`.
#[test]
fn a_form_told_by_its_value_and_what_is_written_on_it() -> Result<()> {
    let told = |text: &str| -> Result<(String, String)> {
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
        Ok((
            Syntax::entity_of(&value)?.to_string(),
            Syntax::entity_of(&pair)?.to_string(),
        ))
    };
    let plain_note = told("(note \"x\")")?;
    let tagged = told("(note \"x\" @doc/tag :draft)")?;
    let two = told("(note \"x\" @doc/tag :draft @doc/by :me)")?;
    let two_exchanged = told("(note \"x\" @doc/by :me @doc/tag :draft)")?;
    let inside = told("(page (note \"x\" @doc/tag :draft))")?;
    let inside_plain = told("(page (note \"x\"))")?;
    assert_eq!(plain_note.0, tagged.0, "the value leaves the relation out");
    assert_ne!(plain_note.1, tagged.1, "the pair holds it");
    assert_eq!(
        two.1, two_exchanged.1,
        "two relations in two orders are one"
    );
    assert_eq!(inside.0, inside_plain.0);
    assert_ne!(
        inside.1, inside_plain.1,
        "a relation on a form inside tells the whole apart"
    );
    // What it costs (the review's finding 11): the relations are beside
    // the value, so a template that carries the tagged form builds the
    // form without them.
    let (note, written) = form("(note \"x\" @doc/tag :draft)")?;
    assert_eq!(written.len(), 1);
    let mut row = Match::new();
    assert!(Pattern::Term(variable("n")).unify(&plain(&note, Layout::Proposed)?, &mut row)?);
    let carried = pattern(
        &form("(page ?n)")?.0,
        Layout::Proposed,
        &mut Made::default(),
    )?
    .build(&row)
    .ok_or_else(|| anyhow!("the template builds a value"))?;
    assert_eq!(
        carried,
        plain(&form("(page (note \"x\"))")?.0, Layout::Proposed)?
    );
    println!(
        "FORM told: (note \"x\") with and without `@doc/tag :draft` is one form by its value and \
         two by its value and what is written on it; two relations in two orders are one; a \
         relation on a form inside tells the form around it apart; a template that carries the \
         tagged form builds it without the relation"
    );
    Ok(())
}

/// The variables of `node` that stand outside every quote.
fn free(node: &Node, into: &mut BTreeSet<String>) {
    match node {
        Node::Variable(name) => {
            into.insert(name.clone());
        }
        Node::Apply(parts) if parts.first() == Some(&Node::Word("quote".to_string())) => {}
        Node::List(items) | Node::Apply(items) | Node::Set(items) => {
            items.iter().for_each(|item| free(item, into));
        }
        Node::Map(entries) => {
            for (key, value) in entries {
                free(key, into);
                free(value, into);
            }
        }
        _ => {}
    }
}

/// The review's finding 4: a value cannot tell a form from data, so a
/// datum a template builds into an expansion is read as code. The rule
/// that closes it: a variable of a template that no pattern over the
/// form binds is bound by another premise, to data, and is built under
/// a quote. What the quote holds, read where a value stands, is the
/// datum again, so nothing is lost; and no variable or call a datum
/// holds stands in the expansion outside a quote.
#[test]
fn data_built_into_a_template_is_built_under_a_quote() -> Result<()> {
    let (taken, _) = form("(app/snapshot)")?;
    let (template, _) = form("(assert (thing:1 :app/default ?p))")?;
    let mut bound = BTreeSet::new();
    variables(&taken, &mut bound);
    let guarded = rewritten(&template, &|node| match node {
        Node::Variable(name) if !bound.contains(name) => Some(Node::Apply(vec![
            Node::Word("quote".to_string()),
            node.clone(),
        ])),
        _ => None,
    });
    let direct = pattern(&template, Layout::Proposed, &mut Made::default())?;
    let guarded = pattern(&guarded, Layout::Proposed, &mut Made::default())?;
    let built = |template: &Pattern, datum: &Value| -> Result<Node> {
        let mut row = Match::new();
        assert!(Pattern::Term(variable("p")).unify(datum, &mut row)?);
        let value = template
            .build(&row)
            .ok_or_else(|| anyhow!("the template builds a value"))?;
        Ok(back(&value))
    };
    // Data an author can write, `[/?t]`, and data only a peer can: a map
    // under the mark of a call.
    let written = composite(Composite::list([symbol("?t")?]))?;
    let call = composite(Composite::list([
        symbol("retract")?,
        symbol("?everything")?,
    ]))?;
    let peer = composite(Composite::map([(mark(), call)]))?;
    for (datum, as_code, held) in [
        (&written, "(assert (thing:1 :app/default [?t]))", "[?t]"),
        (
            &peer,
            "(assert (thing:1 :app/default (retract ?everything)))",
            "(retract ?everything)",
        ),
    ] {
        // Without the rule the datum is a part of the expansion: a
        // variable, a call.
        let unguarded = built(&direct, datum)?;
        assert_eq!(unguarded, form(as_code)?.0);
        let mut loose = BTreeSet::new();
        free(&unguarded, &mut loose);
        assert_eq!(loose.len(), 1);

        // With it the expansion holds the datum behind a quote.
        let expansion = built(&guarded, datum)?;
        assert_eq!(
            expansion,
            form(&format!("(assert (thing:1 :app/default '{held}))"))?.0
        );
        let mut loose = BTreeSet::new();
        free(&expansion, &mut loose);
        assert!(
            loose.is_empty(),
            "no variable of a datum is the expansion's"
        );
        let Node::Apply(parts) = &expansion else {
            bail!("an expansion is a form");
        };
        let Some(Node::Apply(fact)) = parts.get(1) else {
            bail!("the expansion asserts a fact");
        };
        let Some(Node::Apply(quote)) = fact.get(2) else {
            bail!("the fact's value is a quote");
        };
        let Some(quoted) = quote.get(1) else {
            bail!("a quote holds a form");
        };
        assert_eq!(
            plain(quoted, Layout::Proposed)?,
            *datum,
            "what the quote holds is the datum"
        );
    }
    println!(
        "FORM data: built into a template as it is, a datum is a variable or a call of the \
         expansion; built under a quote it is the datum again where a value stands"
    );
    Ok(())
}

/// The review's finding 7, and what closes it. A symbol of no domain has
/// one spelling as a form, so `[/todo]` as a form is the value it is as
/// data. A symbol spelled with the mark of a variable or of the blank
/// is, as a form, the quote of it, so the form `[/?t /_]` is not the
/// form `[?t _]`, and what its quotes hold is the data. A struct that
/// holds one key twice, as a label and as text or as two `...`, has no
/// value.
#[test]
fn a_symbol_and_a_key_have_one_spelling_as_a_form() -> Result<()> {
    let valued = |text: &str| -> Result<Value> { plain(&form(text)?.0, Layout::Proposed) };
    let data = composite(Composite::list([symbol("todo")?]))?;
    assert_eq!(valued("[/todo]")?, data);
    assert_eq!(valued("[todo]")?, data);
    assert_eq!(form("[/todo]")?.0, back(&data));

    assert_ne!(valued("[/?t /_]")?, valued("[?t _]")?);
    assert_eq!(form("[/?t /_]")?.0, form("['?t '_]")?.0);
    let marks = composite(Composite::list([symbol("?t")?, symbol("_")?]))?;
    assert_eq!(
        valued("[?t _]")?,
        marks,
        "the form of a variable and a blank"
    );
    let Node::List(items) = form("[/?t /_]")?.0 else {
        bail!("a tuple");
    };
    let held = items
        .iter()
        .map(|item| match item {
            Node::Apply(quote) if quote.len() == 2 => plain(&quote[1], Layout::Proposed),
            other => bail!("{other:?} is no quote"),
        })
        .collect::<Result<Vec<Value>>>()?;
    assert_eq!(composite(Composite::list(held))?, marks);

    for text in [r#"{:a 1 "a" 2}"#, "{... ?a ... ?b}"] {
        let refused = valued(text)
            .err()
            .ok_or_else(|| anyhow!("{text} has a value"))?;
        assert!(refused.to_string().contains("one key twice"), "{refused}");
    }
    println!(
        "FORM spelling: `/todo` and `todo` are one form; `/?t` is the form `'?t`; a struct of \
         one key twice has no value"
    );
    Ok(())
}

/// The type of a claim as plain data: a type word as its text, an enum
/// as the set of its cases, a record as a map of its members under
/// `record`, an optional member under `option`, and a keyed collection
/// as its key's word and its value's type.
fn type_as_data(kind: &Type) -> Result<Value> {
    let text = |word: &str| Value::String(word.to_string());
    match kind {
        Type::Any => Ok(text("any")),
        Type::Keyword => Ok(text("keyword")),
        Type::Word(word) => Ok(text(word)),
        Type::Enum(_) => {
            let Syntax::Tuple(cases) = kind.form() else {
                bail!("an enum is written as a tuple");
            };
            let cases = cases.iter().map(|case| match case {
                Syntax::Constant(value) => Ok(value.clone()),
                other => bail!("a case that is no keyword: {other}"),
            });
            composite(Composite::set(cases.collect::<Result<Vec<_>>>()?))
        }
        Type::Record(members) => {
            let mut held = Vec::with_capacity(members.len());
            for (name, field) in members {
                let kind = type_as_data(&field.kind)?;
                let kind = match field.optional {
                    true => composite(Composite::map([(text("option"), kind)]))?,
                    false => kind,
                };
                held.push((text(name), kind));
            }
            let members = composite(Composite::map(held))?;
            composite(Composite::map([(text("record"), members)]))
        }
        Type::Keyed { key, value } => composite(Composite::map([
            (text("key"), text(key)),
            (text("value"), type_as_data(value)?),
        ])),
    }
}

/// A claim as plain data: the relation in full, whether it holds many,
/// and its type. Read by the notation's own `Claim::read`, so it is of
/// the claim as the check takes it today, its short name left out.
fn claim_as_data(text: &str) -> Result<Value> {
    let forms = read(text)?;
    let syntax = Syntax::try_from(forms.first().ok_or_else(|| anyhow!("a form"))?)?;
    let claim = Claim::read(&syntax).map_err(|(_, error)| anyhow!("{error}"))?;
    composite(Composite::map([
        (Value::String("the".into()), symbol(&claim.the)?),
        (
            Value::String("many".into()),
            Value::Boolean(claim.cardinality == Cardinality::Many),
        ),
        (Value::String("type".into()), type_as_data(&claim.value)?),
    ]))
}

/// A claim stored as plain data, for `design/macros/claim-stored-form.md`.
/// It is one value whichever of `( )` and `[ ]` is the plain list and
/// whatever a field's name is in a form, since it holds no form: no
/// list and neither mark. What two claims are one: a record's members
/// and an enum's cases in any order, and any short name. What are two:
/// another type, a keyed collection against a record of a member of
/// that name, and one against many.
#[test]
fn a_claim_as_plain_data() -> Result<()> {
    let entity = |text: &str| -> Result<String> {
        Ok(Syntax::entity_of(&claim_as_data(text)?)?.to_string())
    };
    let record = "(claim (:chat/say {:text text :at natural}) :xyz.chat/say)";
    for text in [
        record,
        "(claim (:chat/say {:text natural}) :xyz.chat/say)",
        "(claim (:badge/tag* keyword) :xyz.badge/tag)",
        "(claim (:thing/size integer) :xyz.thing/size)",
        "(claim (:t/state [:todo :done]) :xyz.t/state)",
        "(claim (:list/item {text entity}) :app.list.item)",
        "(claim (:t/a {:b (option integer)}) :xyz.t/a)",
    ] {
        let value = claim_as_data(text)?;
        let shown = shown(&value);
        println!(
            "FORM claim as data {text}: {} bytes, {}; {shown}",
            bytes_of(&value),
            entity(text)?
        );
        assert!(
            !shown.contains('[') && !shown.contains("()"),
            "a claim as data holds no list and no mark of a form: {shown}"
        );
    }
    let same = |one: &str, other: &str| -> Result<bool> { Ok(entity(one)? == entity(other)?) };
    assert!(
        same(
            record,
            "(claim (:chat/say {:at natural :text text}) :xyz.chat/say)"
        )?,
        "a record's members in another order are one claim"
    );
    assert!(
        same(
            record,
            "(claim (:talk/say {:text text :at natural}) :xyz.chat/say)"
        )?,
        "another short name is the same claim"
    );
    assert!(
        same(
            "(claim (:t/state [:todo :done]) :xyz.t/state)",
            "(claim (:t/state [:done :todo]) :xyz.t/state)"
        )?,
        "an enum's cases in another order are one claim"
    );
    assert!(
        !same(record, "(claim (:chat/say {:text natural}) :xyz.chat/say)")?,
        "another type under one relation is another claim"
    );
    // A collection is kept under a domain and a record under an
    // attribute, so the two types are compared as types.
    let typed = |text: &str| -> Result<Value> {
        let forms = read(text)?;
        let syntax = Syntax::try_from(forms.first().ok_or_else(|| anyhow!("a form"))?)?;
        type_as_data(&Type::read(&syntax).map_err(|error| anyhow!("{error}"))?)
    };
    assert_ne!(
        typed("{text entity}")?,
        typed("{:text entity}")?,
        "a keyed collection and a record of a member of that name are two types"
    );
    assert!(
        !same(
            "(claim (:badge/tag* keyword) :xyz.badge/tag)",
            "(claim (:badge/tag keyword) :xyz.badge/tag)"
        )?,
        "one and many are two claims of one relation"
    );
    println!(
        "FORM claim as data: members, cases and short names aside it is one claim; another \
         type, a collection for a record, or many for one, is another"
    );
    Ok(())
}

/// Whether `node` is a quote: the call of `quote`.
fn is_quote(node: &Node) -> bool {
    matches!(node, Node::Apply(parts)
        if matches!(parts.first(), Some(Node::Word(word)) if word == "quote"))
}

/// Rule 3 of part 4: whether `pattern`, taking `form`, would open a
/// quote it does not write. A pattern for a call takes a quote only
/// where its operator is written `quote`; a variable takes a quote
/// whole, which opens nothing. Parts are paired by place, so this reads
/// no pattern that has a run before the part in question.
fn opens_a_quote(pattern: &Node, form: &Node) -> bool {
    match (pattern, form) {
        (Node::Apply(parts), Node::Apply(held)) => {
            (is_quote(form) && !is_quote(pattern))
                || parts
                    .iter()
                    .zip(held)
                    .any(|(part, held)| opens_a_quote(part, held))
        }
        (Node::List(parts), Node::List(held)) => parts
            .iter()
            .zip(held)
            .any(|(part, held)| opens_a_quote(part, held)),
        _ => false,
    }
}

/// The variables `node` writes inside a quote.
fn within_a_quote(node: &Node, inside: bool, into: &mut BTreeSet<String>) {
    match node {
        Node::Variable(name) if inside => {
            into.insert(name.clone());
        }
        Node::Apply(parts) => {
            let inside = inside || is_quote(node);
            for part in parts {
                within_a_quote(part, inside, into);
            }
        }
        Node::List(parts) | Node::Set(parts) => {
            for part in parts {
                within_a_quote(part, inside, into);
            }
        }
        Node::Map(entries) => {
            for (key, value) in entries {
                within_a_quote(key, inside, into);
                within_a_quote(value, inside, into);
            }
        }
        _ => {}
    }
}

/// `template` with each variable that is not in `code` put under a
/// quote: rule 1 of part 4.
fn guarded(template: &Node, code: &BTreeSet<String>) -> Node {
    rewritten(template, &|node| match node {
        Node::Variable(name) if !code.contains(name) => Some(Node::Apply(vec![
            Node::Word("quote".to_string()),
            node.clone(),
        ])),
        _ => None,
    })
}

/// The review's second pass: rule 1 is broken by an expansion expanded
/// again, since a quote is a call and a pattern that takes any call
/// takes it apart. The rule that closes it, rule 3: a pattern that does
/// not write `quote` does not take a quote. A variable takes a quote
/// whole and builds it whole. A pattern that does write `quote` binds
/// what the quote holds, and that is data still: it is built under a
/// quote, as rule 1 builds a datum. And at a struct's key rule 1 has no
/// spelling, a quote being a map, so such a template is refused.
#[test]
fn a_pattern_that_writes_no_quote_does_not_take_one() -> Result<()> {
    let expand = |taken: &Node, template: &Node, form: &Value| -> Result<Option<Node>> {
        let taken = pattern(taken, Layout::Proposed, &mut Made::default())?;
        let template = pattern(template, Layout::Proposed, &mut Made::default())?;
        let mut row = Match::new();
        if !taken.unify(form, &mut row)? {
            return Ok(None);
        }
        let built = template
            .build(&row)
            .ok_or_else(|| anyhow!("the template builds a value"))?;
        Ok(Some(back(&built)))
    };
    let loose = |node: &Node| {
        let mut loose = BTreeSet::new();
        free(node, &mut loose);
        loose
    };
    let bound = |taken: &Node| {
        let mut all = BTreeSet::new();
        variables(taken, &mut all);
        let mut quoted = BTreeSet::new();
        within_a_quote(taken, false, &mut quoted);
        all.difference(&quoted).cloned().collect::<BTreeSet<_>>()
    };

    // The first expansion, by rule 1: a datum behind a quote.
    let first = guarded(
        &form("(assert (thing:1 :app/default ?p))")?.0,
        &BTreeSet::new(),
    );
    let first = pattern(&first, Layout::Proposed, &mut Made::default())?;
    let mut row = Match::new();
    let datum = composite(Composite::list([symbol("?t")?]))?;
    assert!(Pattern::Term(variable("p")).unify(&datum, &mut row)?);
    let expansion = first
        .build(&row)
        .ok_or_else(|| anyhow!("the first template builds a value"))?;
    let quoted = form("(assert (thing:1 :app/default '[?t]))")?.0;
    assert_eq!(back(&expansion), quoted);

    // The breach: a pattern that takes any call takes the quote apart,
    // and the template builds what it held as code.
    let (template, _) = form("(assert (?s ?r ?x))")?;
    for text in ["(assert (?s ?r (?op ?x)))", "(assert (?s ?r (?op ... ?x)))"] {
        let (taken, _) = form(text)?;
        assert!(
            opens_a_quote(&taken, &quoted),
            "{text} opens a quote it does not write, so rule 3 refuses the match"
        );
    }
    let (any_call, _) = form("(assert (?s ?r (?op ?x)))")?;
    let breach = expand(
        &any_call,
        &guarded(&template, &bound(&any_call)),
        &expansion,
    )?
    .ok_or_else(|| anyhow!("the engine's pattern takes a quote as any call today"))?;
    assert_eq!(loose(&breach), BTreeSet::from(["t".to_string()]));

    // A variable takes the quote whole and builds it whole.
    let (whole, _) = form("(assert (?s ?r ?x))")?;
    assert!(!opens_a_quote(&whole, &quoted));
    let carried = expand(&whole, &guarded(&template, &bound(&whole)), &expansion)?
        .ok_or_else(|| anyhow!("a variable takes a quote"))?;
    assert_eq!(carried, quoted);
    assert!(loose(&carried).is_empty());

    // A pattern that writes the quote binds what it holds, which stays
    // data: built under a quote again.
    let (written, _) = form("(assert (?s ?r '?x))")?;
    assert!(!opens_a_quote(&written, &quoted));
    assert!(!bound(&written).contains("x"));
    let again = expand(&written, &guarded(&template, &bound(&written)), &expansion)?
        .ok_or_else(|| anyhow!("a pattern that writes a quote takes one"))?;
    assert_eq!(again, quoted);
    assert!(loose(&again).is_empty());

    // At a key a datum has no spelling under a quote.
    let key = guarded(&form("{?k 1}")?.0, &BTreeSet::new());
    let refused = plain(&key, Layout::Proposed)
        .err()
        .ok_or_else(|| anyhow!("a quote stands as a key"))?;
    assert!(
        refused.to_string().contains("no map holds one"),
        "{refused}"
    );
    println!(
        "FORM quote: a pattern that takes any call would open a quote and build `[?t]` as code; \
         a variable carries the quote whole; a pattern that writes `'?x` builds it quoted again; \
         a datum at a key is refused"
    );
    Ok(())
}

/// How many quotes `node` holds.
fn quotes(node: &Node) -> usize {
    let own = usize::from(is_quote(node));
    own + match node {
        Node::Apply(parts) | Node::List(parts) | Node::Set(parts) => parts.iter().map(quotes).sum(),
        Node::Map(entries) => entries
            .iter()
            .map(|(key, value)| quotes(key) + quotes(value))
            .sum(),
        _ => 0,
    }
}

/// What refusing a quote where a value stands would take from the
/// fixtures: nothing. None of their forms holds a quote, where a value
/// stands or anywhere else.
#[test]
fn no_fixture_holds_a_quote() -> Result<()> {
    let forms = fixture_forms();
    let held: usize = forms.iter().map(|(_, _, node)| quotes(node)).sum();
    println!("FORM quotes in {} fixture forms: {held}", forms.len());
    assert_eq!((forms.len(), held), (351, 0));
    assert_eq!(
        quotes(&form("(assert (thing:1 :thing/code '(f ?y)))")?.0),
        1
    );
    Ok(())
}
