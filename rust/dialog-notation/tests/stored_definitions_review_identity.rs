//! Experiments for the review of `design/macros/stored-definitions-design.md`
//! under the lens of the engine and identity
//! (`design/macros/stored-definitions/review-identity.md`).
//!
//! Two kinds of test:
//!
//! - what the driver that exists gives for a rule about syntax
//!   (`dialog_notation::syntax_rules`), where the design's canonical
//!   spelling depends on what a pattern means;
//! - what the design's own prototype of the stored body gives for shapes
//!   its tests did not try. The prototype (the part of this file between
//!   the two marks) is copied without change from
//!   `tests/stored_definitions_design.rs`, since a test file exports
//!   nothing. Those lines are the same at `8d96808f` and at `4a39d6d0`.
//!
//! Every test prints lines that start `REVIEW`; the review cites them.
//!
//! Run: `cargo test -p dialog-notation --test stored_definitions_review_identity -- --nocapture --test-threads=1`.
//!
//! Native only, as the test it copies from: it measures bytes and what a
//! search does, which do not differ in the browser.
#![cfg(not(target_arch = "wasm32"))]
#![allow(deprecated)]

use std::collections::BTreeMap;
use std::time::Instant;

use anyhow::{Result, anyhow, bail};
use dialog_corpus::Value;
use dialog_notation::syntax_rules::{Eval, Rules};
use dialog_notation::{Syntax, read};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::rule::canonical::{Atom, labelling};
use dialog_query::{Any, Term};
use ipld_core::ipld::Ipld;
use merkle_reference::{Reference, Type};

// The prototype, copied from `tests/stored_definitions_design.rs`.

/// A form as the proposed body says it: what the reader read, with no
/// layout of a value in it.
#[derive(Clone, Debug)]
enum Node {
    Variable(String),
    Blank,
    Constant(Value),
    Word(String),
    Apply {
        operator: Box<Node>,
        items: Vec<Node>,
        terms: BTreeMap<String, Node>,
    },
    Tuple(Vec<Node>),
    Set(Vec<Node>),
    Struct {
        entries: Vec<(Node, Node)>,
        rest: Option<Box<Node>>,
    },
    Rest(Box<Node>),
}

fn word(syntax: &Syntax, name: &str) -> bool {
    matches!(syntax, Syntax::Reference(word) if word == name)
}

/// The node `syntax` is: `... form` is one node, a struct whose keys are
/// all the empty label is a set, and `...` among a struct's keys is its
/// rest.
fn node(syntax: &Syntax) -> Node {
    match syntax {
        Syntax::Variable(name) => Node::Variable(name.clone()),
        Syntax::Blank => Node::Blank,
        Syntax::Constant(value) => Node::Constant(value.clone()),
        Syntax::Reference(name) => Node::Word(name.clone()),
        Syntax::Tuple(items) => Node::Tuple(items.iter().map(node).collect()),
        Syntax::Application(operator, operand) => {
            if word(operator, "...") && operand.terms.is_empty() && operand.items.len() == 1 {
                Node::Rest(Box::new(node(&operand.items[0])))
            } else {
                Node::Apply {
                    operator: Box::new(node(operator)),
                    items: operand.items.iter().map(node).collect(),
                    terms: operand
                        .terms
                        .iter()
                        .map(|(name, term)| (name.clone(), node(term)))
                        .collect(),
                }
            }
        }
        Syntax::Map(entries) => {
            if !entries.is_empty() && entries.iter().all(|(key, _)| word(key, "")) {
                Node::Set(entries.iter().map(|(_, member)| node(member)).collect())
            } else {
                let mut rest = None;
                let mut kept = Vec::new();
                for (key, value) in entries {
                    if word(key, "...") {
                        rest = Some(Box::new(node(value)));
                    } else {
                        kept.push((node(key), node(value)));
                    }
                }
                Node::Struct {
                    entries: kept,
                    rest,
                }
            }
        }
    }
}

/// What a clause says of its entity: a form, written with a backtick,
/// or a term.
#[derive(Clone, Debug)]
enum Is {
    Form(Node),
    Term(Node),
}

/// `(?of :the is)`.
#[derive(Clone, Debug)]
struct Clause {
    of: Node,
    the: String,
    is: Is,
}
/// A rule as read: its conclusion, its premises and its name.
#[derive(Clone, Debug)]
struct Rule {
    head: Clause,
    premises: Vec<Clause>,
    name: Option<String>,
}

fn relation(syntax: &Syntax) -> Result<String> {
    match syntax {
        Syntax::Constant(Value::Entity(entity)) => {
            Ok(entity.to_string().trim_end_matches(':').to_string())
        }
        other => bail!("not a relation: {other:?}"),
    }
}

/// The clauses `(?of :the is :the is ...)` says, one for each pair.
fn clauses(syntax: &Syntax) -> Result<Vec<Clause>> {
    let Syntax::Application(of, operand) = syntax else {
        bail!("not a clause: {syntax:?}");
    };
    let mut clauses = Vec::new();
    for pair in operand.items.chunks(2) {
        let [the, is] = pair else {
            bail!("a relation with no value: {syntax:?}");
        };
        let is = match is {
            Syntax::Application(operator, operand)
                if word(operator, "quasiquote") && operand.items.len() == 1 =>
            {
                Is::Form(node(&operand.items[0]))
            }
            other => Is::Term(node(other)),
        };
        clauses.push(Clause {
            of: node(of),
            the: relation(the)?,
            is,
        });
    }
    Ok(clauses)
}

/// `(deduce head :name name premise ...)` as a rule.
fn rule(text: &str) -> Result<Rule> {
    let syntax = Syntax::try_from(&read(text)?[0])?;
    let Syntax::Application(_, operand) = &syntax else {
        bail!("not a rule: {text}");
    };
    let mut items = operand.items.iter();
    let head = clauses(items.next().ok_or_else(|| anyhow!("no conclusion"))?)?
        .pop()
        .ok_or_else(|| anyhow!("no conclusion"))?;
    let mut name = None;
    let mut premises = Vec::new();
    while let Some(item) = items.next() {
        if matches!(item, Syntax::Constant(Value::Entity(key)) if key.to_string() == "name:") {
            name = Some(relation(items.next().ok_or_else(|| anyhow!("no name"))?)?);
        } else {
            premises.extend(clauses(item)?);
        }
    }
    Ok(Rule {
        head,
        premises,
        name,
    })
}

fn each_variable(node: &Node, visit: &mut impl FnMut(&str)) {
    match node {
        Node::Variable(name) => visit(name),
        Node::Blank | Node::Constant(_) | Node::Word(_) => {}
        Node::Apply {
            operator,
            items,
            terms,
        } => {
            each_variable(operator, visit);
            items.iter().for_each(|item| each_variable(item, visit));
            terms.values().for_each(|term| each_variable(term, visit));
        }
        Node::Tuple(items) | Node::Set(items) => {
            items.iter().for_each(|item| each_variable(item, visit))
        }
        Node::Struct { entries, rest } => {
            for (key, value) in entries {
                each_variable(key, visit);
                each_variable(value, visit);
            }
            if let Some(rest) = rest {
                each_variable(rest, visit);
            }
        }
        Node::Rest(form) => each_variable(form, visit),
    }
}

fn each_clause(rule: &Rule, mut visit: impl FnMut(&Clause)) {
    visit(&rule.head);
    rule.premises.iter().for_each(visit);
}

/// How often each variable is written in the rule.
fn uses(rule: &Rule) -> BTreeMap<String, usize> {
    let mut uses = BTreeMap::new();
    each_clause(rule, |clause| {
        let mut count = |name: &str| *uses.entry(name.to_string()).or_insert(0) += 1;
        each_variable(&clause.of, &mut count);
        match &clause.is {
            Is::Form(node) | Is::Term(node) => each_variable(node, &mut count),
        }
    });
    uses
}

/// `node` with each variable written once in the rule as a blank: it
/// binds nothing anything reads, as the engine spells a premise's.
fn blanked(node: &Node, uses: &BTreeMap<String, usize>) -> Node {
    let again = |node: &Node| blanked(node, uses);
    match node {
        Node::Variable(name) if uses.get(name) == Some(&1) => Node::Blank,
        Node::Variable(_) | Node::Blank | Node::Constant(_) | Node::Word(_) => node.clone(),
        Node::Apply {
            operator,
            items,
            terms,
        } => Node::Apply {
            operator: Box::new(again(operator)),
            items: items.iter().map(again).collect(),
            terms: terms
                .iter()
                .map(|(name, term)| (name.clone(), again(term)))
                .collect(),
        },
        Node::Tuple(items) => Node::Tuple(items.iter().map(again).collect()),
        Node::Set(items) => Node::Set(items.iter().map(again).collect()),
        Node::Struct { entries, rest } => Node::Struct {
            entries: entries
                .iter()
                .map(|(key, value)| (again(key), again(value)))
                .collect(),
            rest: rest.as_ref().map(|rest| Box::new(again(rest))),
        },
        Node::Rest(form) => Node::Rest(Box::new(again(form))),
    }
}

fn blank_once_used(rule: &Rule) -> Rule {
    let uses = uses(rule);
    let clause = |clause: &Clause| Clause {
        of: blanked(&clause.of, &uses),
        the: clause.the.clone(),
        is: match &clause.is {
            Is::Form(node) => Is::Form(blanked(node, &uses)),
            Is::Term(node) => Is::Term(blanked(node, &uses)),
        },
    };
    Rule {
        head: clause(&rule.head),
        premises: rule.premises.iter().map(clause).collect(),
        name: rule.name.clone(),
    }
}

fn map(entries: impl IntoIterator<Item = (&'static str, Ipld)>) -> Ipld {
    Ipld::Map(
        entries
            .into_iter()
            .map(|(key, value)| (key.to_string(), value))
            .collect(),
    )
}

fn bytes(ipld: &Ipld) -> Vec<u8> {
    serde_ipld_dagcbor::to_vec(ipld).expect("dag-cbor of a value built here")
}

/// A constant as the engine's bodies say one (`{"text:": "x"}`).
fn constant(value: &Value) -> Ipld {
    let encoded = serde_ipld_dagcbor::to_vec(&Term::<Any>::Constant(value.clone()))
        .expect("a constant has a wire form");
    serde_ipld_dagcbor::from_slice(&encoded).expect("the wire form of a constant reads")
}

/// A variable as the engine's bodies say one.
fn variable(name: &str) -> Ipld {
    map([("?", map([("name", Ipld::String(name.to_string()))]))])
}

fn blank() -> Ipld {
    map([("?", map([]))])
}

/// What names a variable while a body is spelled: the canonical names,
/// or the hole a shape has where a variable stands.
enum Naming<'a> {
    Names(&'a BTreeMap<String, String>),
    Holes,
}

impl Naming<'_> {
    fn of(&self, name: &str) -> Ipld {
        match self {
            Naming::Names(names) => variable(names.get(name).map_or(name, String::as_str)),
            Naming::Holes => variable("?"),
        }
    }
}

/// The form `node` in the proposed encoding: one map for each node, its
/// one or two keys saying what it is. A set's members and a struct's
/// entries are in the order of their bytes, so the order they were
/// written in is not kept.
fn spell(node: &Node, naming: &Naming<'_>) -> Ipld {
    let again = |node: &Node| spell(node, naming);
    match node {
        Node::Variable(name) => naming.of(name),
        Node::Blank => blank(),
        Node::Constant(value) => constant(value),
        Node::Word(name) => map([("word", Ipld::String(name.clone()))]),
        Node::Apply {
            operator,
            items,
            terms,
        } => {
            let mut entries = vec![("apply", again(operator))];
            if !items.is_empty() {
                entries.push(("items", Ipld::List(items.iter().map(again).collect())));
            }
            if !terms.is_empty() {
                entries.push((
                    "terms",
                    Ipld::Map(
                        terms
                            .iter()
                            .map(|(name, term)| (name.clone(), again(term)))
                            .collect(),
                    ),
                ));
            }
            map(entries)
        }
        Node::Tuple(items) => map([("tuple", Ipld::List(items.iter().map(again).collect()))]),
        Node::Set(members) => {
            let mut members: Vec<Ipld> = members.iter().map(again).collect();
            members.sort_by_key(bytes);
            map([("set", Ipld::List(members))])
        }
        Node::Struct { entries, rest } => {
            let mut pairs: Vec<Ipld> = entries
                .iter()
                .map(|(key, value)| Ipld::List(vec![again(key), again(value)]))
                .collect();
            pairs.sort_by_key(bytes);
            let mut entries = vec![("struct", Ipld::List(pairs))];
            if let Some(rest) = rest {
                entries.push(("...", again(rest)));
            }
            map(entries)
        }
        Node::Rest(form) => map([("...", again(form))]),
    }
}

fn is(is: &Is, naming: &Naming<'_>) -> Ipld {
    match is {
        Is::Form(node) => map([("match", map([("form", spell(node, naming))]))]),
        Is::Term(node) => spell(node, naming),
    }
}

fn cardinality(the: &str) -> Ipld {
    Ipld::String(if the.ends_with('*') { "many" } else { "one" }.to_string())
}

/// The conclusion as a write of the body, as format 6 says one.
fn write(clause: &Clause, naming: &Naming<'_>) -> Ipld {
    map([
        (
            "attribute",
            map([
                ("cardinality", cardinality(&clause.the)),
                ("the", Ipld::String(clause.the.clone())),
            ]),
        ),
        ("is", is(&clause.is, naming)),
        ("of", spell(&clause.of, naming)),
    ])
}

/// A premise of the body, as format 6 says one.
fn premise(clause: &Clause, naming: &Naming<'_>) -> Ipld {
    map([
        (
            "assert",
            map([
                ("cardinality", cardinality(&clause.the)),
                ("the", map([("symbol:", Ipld::String(clause.the.clone()))])),
            ]),
        ),
        (
            "where",
            map([
                ("is", is(&clause.is, naming)),
                ("of", spell(&clause.of, naming)),
            ]),
        ),
    ])
}

/// The proposed body of `rule` under `names`: format 7, its premises in
/// the order of their bytes, one of each.
fn body(rule: &Rule, names: &BTreeMap<String, String>) -> Vec<u8> {
    let naming = Naming::Names(names);
    let mut premises: Vec<Ipld> = rule
        .premises
        .iter()
        .map(|clause| premise(clause, &naming))
        .collect();
    premises.sort_by_key(bytes);
    premises.dedup();
    bytes(&map([
        ("format", Ipld::Integer(7)),
        (
            "rule",
            map([
                ("deduce", Ipld::List(vec![write(&rule.head, &naming)])),
                ("when", Ipld::List(premises)),
            ]),
        ),
    ]))
}

/// The atoms a form gives the labelling. A node whose parts have an
/// order (an application, a tuple, a struct by its constant keys) names
/// its variables by where they stand. A member of a set, and an entry of
/// a struct whose key has a variable in it, has no place: it is an atom
/// of its own, tied to its set by a variable no rule can write, so the
/// order the members were written in is nowhere the labelling looks.
struct Atoms {
    atoms: Vec<Atom>,
    ties: usize,
}

impl Atoms {
    fn tie(&mut self) -> String {
        self.ties += 1;
        format!("#{}", self.ties - 1)
    }

    /// The shape of `node`, with the variables it names at `path` added
    /// to `slots`.
    fn shape(&mut self, node: &Node, path: &str, slots: &mut Vec<(String, String)>) -> Ipld {
        match node {
            Node::Variable(name) => {
                slots.push((path.to_string(), name.clone()));
                Naming::Holes.of(name)
            }
            Node::Blank => blank(),
            Node::Constant(value) => constant(value),
            Node::Word(name) => map([("word", Ipld::String(name.clone()))]),
            Node::Apply {
                operator,
                items,
                terms,
            } => {
                let mut entries =
                    vec![("apply", self.shape(operator, &format!("{path}/@"), slots))];
                if !items.is_empty() {
                    entries.push((
                        "items",
                        Ipld::List(
                            items
                                .iter()
                                .enumerate()
                                .map(|(at, item)| self.shape(item, &format!("{path}/{at}"), slots))
                                .collect(),
                        ),
                    ));
                }
                if !terms.is_empty() {
                    entries.push((
                        "terms",
                        Ipld::Map(
                            terms
                                .iter()
                                .map(|(name, term)| {
                                    (
                                        name.clone(),
                                        self.shape(term, &format!("{path}/{name}:"), slots),
                                    )
                                })
                                .collect(),
                        ),
                    ));
                }
                map(entries)
            }
            Node::Tuple(items) => map([(
                "tuple",
                Ipld::List(
                    items
                        .iter()
                        .enumerate()
                        .map(|(at, item)| self.shape(item, &format!("{path}/{at}"), slots))
                        .collect(),
                ),
            )]),
            Node::Set(members) => {
                let tie = self.tie();
                slots.push((path.to_string(), tie.clone()));
                for member in members {
                    let mut own = Vec::new();
                    let shape = self.shape(member, "", &mut own);
                    self.member("member", shape, own, &tie);
                }
                map([("set", Ipld::String("?".into()))])
            }
            Node::Struct { entries, rest } => {
                let mut placed = Vec::new();
                let mut tie = None;
                for (key, value) in entries {
                    let mut named = false;
                    each_variable(key, &mut |_| named = true);
                    if named {
                        let tie = tie.get_or_insert_with(|| self.tie()).clone();
                        let mut own = Vec::new();
                        let shape = Ipld::List(vec![
                            self.shape(key, "/key", &mut own),
                            self.shape(value, "/value", &mut own),
                        ]);
                        self.member("entry", shape, own, &tie);
                    } else {
                        let key = spell(key, &Naming::Holes);
                        let at = format!("{path}/{}", hex(&bytes(&key)));
                        placed.push(Ipld::List(vec![key, self.shape(value, &at, slots)]));
                    }
                }
                placed.sort_by_key(bytes);
                let mut shaped = vec![("struct", Ipld::List(placed))];
                if let Some(tie) = tie {
                    slots.push((format!("{path}/#"), tie));
                }
                if let Some(rest) = rest {
                    shaped.push(("...", self.shape(rest, &format!("{path}/..."), slots)));
                }
                map(shaped)
            }
            Node::Rest(form) => map([("...", self.shape(form, &format!("{path}/..."), slots))]),
        }
    }

    fn member(&mut self, kind: &str, shape: Ipld, mut slots: Vec<(String, String)>, tie: &str) {
        slots.push(("^".to_string(), tie.to_string()));
        self.push(
            Ipld::List(vec![Ipld::String(kind.to_string()), shape]),
            slots,
        );
    }

    fn push(&mut self, shape: Ipld, mut slots: Vec<(String, String)>) {
        slots.sort();
        self.atoms.push(Atom {
            shape: bytes(&shape),
            slots,
        });
    }

    fn clause(&mut self, kind: &str, clause: &Clause) {
        let mut slots = Vec::new();
        let of = self.shape(&clause.of, "of", &mut slots);
        let said = match &clause.is {
            Is::Form(node) => map([("form", self.shape(node, "is", &mut slots))]),
            Is::Term(node) => self.shape(node, "is", &mut slots),
        };
        let shape = Ipld::List(vec![
            Ipld::String(kind.to_string()),
            Ipld::String(clause.the.clone()),
            of,
            said,
        ]);
        self.push(shape, slots);
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// What the labelling made of a rule.
struct Labelled {
    /// The proposed body, or none where the labelling refused the rule.
    body: Option<Vec<u8>>,
    atoms: usize,
    spelled: usize,
}

/// The proposed body of `text`: variables written once made blanks, the
/// rest named by the engine's labelling over the atoms above, and the
/// whole spelled under those names.
fn labelled(text: &str) -> Result<Labelled> {
    let rule = blank_once_used(&rule(text)?);
    let mut atoms = Atoms {
        atoms: Vec::new(),
        ties: 0,
    };
    atoms.clause("conclude", &rule.head);
    for clause in &rule.premises {
        atoms.clause("premise", clause);
    }
    let mut locals: Vec<String> = uses(&rule).into_keys().collect();
    locals.extend((0..atoms.ties).map(|tie| format!("#{tie}")));
    let mut spelled = 0;
    let names = labelling(
        &locals,
        &atoms.atoms,
        |classes: &[Vec<String>]| -> Result<BTreeMap<String, String>> {
            let mut names = BTreeMap::new();
            let mut next = 0;
            for local in classes.iter().flatten() {
                if !local.starts_with('#') {
                    names.insert(local.clone(), format!("~{next}"));
                    next += 1;
                }
            }
            Ok(names)
        },
        |names| {
            spelled += 1;
            Ok(body(&rule, names))
        },
    )?;
    Ok(Labelled {
        body: names.map(|names| body(&rule, &names)),
        atoms: atoms.atoms.len(),
        spelled,
    })
}

/// A dag-cbor body said as the data it is.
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
        Ipld::String(text) => out.push_str(&format!("{text:?}")),
        Ipld::Bool(flag) => out.push_str(&format!("{flag}")),
        Ipld::Integer(integer) => out.push_str(&format!("{integer}")),
        other => out.push_str(&format!("{other:?}")),
    }
}

// The end of the prototype.

fn trees(text: &str) -> Result<Vec<Syntax>> {
    Ok(read(text)?
        .iter()
        .map(Syntax::try_from)
        .collect::<Result<_, _>>()?)
}

/// What the driver gives for each of `forms` under `rules`, in words.
async fn gives(rules: &str, eval: Eval, forms: &[&str]) -> Result<Vec<String>> {
    let written = trees(rules)?;
    let read = match Rules::of_by(&written, eval) {
        Ok(read) => read,
        Err(error) => return Ok(vec![format!("the rules are refused: {error}")]),
    };
    let mut asked = Vec::new();
    for form in forms {
        asked.extend(trees(form)?);
    }
    let (operator, _profile) = test_session_with_peer().await;
    let expanded = read
        .expand(&asked, &operator)
        .await
        .map_err(|error| anyhow!("the engine failed: {error}"))?;
    Ok(expanded
        .into_iter()
        .map(|expanded| match expanded {
            Err(error) => format!("refused: {error}"),
            Ok(expanded) => format!(
                "{:?}",
                expanded
                    .forms
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
            ),
        })
        .collect())
}

/// The node at `path` of a body: keys of maps and places of lists.
fn at<'a>(ipld: &'a Ipld, path: &[&str]) -> Result<&'a Ipld> {
    let mut here = ipld;
    for step in path {
        here = match here {
            Ipld::Map(map) => map.get(*step),
            Ipld::List(list) => step.parse::<usize>().ok().and_then(|at| list.get(at)),
            _ => None,
        }
        .ok_or_else(|| anyhow!("no {step} in {here:?}"))?;
    }
    Ok(here)
}

/// A pattern of two members alike, each of whose variables is written
/// once, and a pattern of one such member.
const TWO_ONCE: &str = r#"(deduce (?f :syntax/expansion `(app/hit))
  (?f :syntax/form `(app/alike #{(item ?a) (item ?b)})))"#;
const ONE_ONCE: &str = r#"(deduce (?f :syntax/expansion `(app/hit))
  (?f :syntax/form `(app/alike #{(item ?a)})))"#;

/// The design spells a variable written once as a blank (part 2.5, rule
/// 1) and references a set's members "as a set" (part 2.4). Two members
/// alike but for variables written once are then two equal members, and
/// a set of references holds an equal member once
/// (`merkle_reference::Type::set` sorts and dedups). So the pattern of
/// two members and the pattern of one have one identity, while their
/// bodies differ, and they do not match the same forms.
#[tokio::test]
async fn two_members_named_once_are_one_member_to_a_set_of_references() -> Result<()> {
    let two = labelled(TWO_ONCE)?.body.ok_or_else(|| anyhow!("refused"))?;
    let one = labelled(ONE_ONCE)?.body.ok_or_else(|| anyhow!("refused"))?;
    let members = |body: &[u8]| -> Result<Vec<Ipld>> {
        let ipld: Ipld = serde_ipld_dagcbor::from_slice(body)?;
        let set = at(
            &ipld,
            &[
                "rule", "when", "0", "where", "is", "match", "form", "items", "0", "set",
            ],
        )?;
        match set {
            Ipld::List(members) => Ok(members.clone()),
            other => bail!("not a set: {other:?}"),
        }
    };
    let (two_members, one_member) = (members(&two)?, members(&one)?);
    let mut said = String::new();
    shown(&Ipld::List(two_members.clone()), &mut said);
    println!("REVIEW once two members, stored set: {said}");
    assert_eq!(two_members.len(), 2);
    assert_eq!(one_member.len(), 1);
    assert_eq!(
        two_members[0], two_members[1],
        "the two members are equal once their variables are blanks"
    );
    assert_eq!(two_members[0], one_member[0]);
    assert_ne!(two, one, "the two rules have two bodies");
    // Any reference of a member that is a function of the member gives
    // equal members equal references. The hash of its bytes stands for
    // the design's "node by node".
    let reference = |member: &Ipld| Reference::hash(&bytes(member));
    let as_set = |members: &[Ipld]| Type::SET.set(members.iter().map(reference));
    let as_list = |members: &[Ipld]| Type::LIST.list(members.iter().map(reference));
    println!(
        "REVIEW once bodies {} and {} bytes; members as a set of references equal: {}; as a list: {}",
        two.len(),
        one.len(),
        as_set(&two_members) == as_set(&one_member),
        as_list(&two_members) == as_list(&one_member)
    );
    assert_eq!(
        as_set(&two_members),
        as_set(&one_member),
        "a set of references holds the two equal members once"
    );
    assert_ne!(as_list(&two_members), as_list(&one_member));

    // What the two rules mean, by the driver that exists.
    let forms = [
        "(app/alike #{(item 1) (item 2)})",
        "(app/alike #{(item 1)})",
    ];
    for (label, eval) in [("inverted", Eval::Inverted), ("engine", Eval::Engine)] {
        let by_two = gives(TWO_ONCE, eval, &forms).await?;
        let by_one = gives(ONE_ONCE, eval, &forms).await?;
        println!("REVIEW once {label} two-member pattern: {by_two:?}");
        println!("REVIEW once {label} one-member pattern: {by_one:?}");
    }
    let by_two = gives(TWO_ONCE, Eval::Inverted, &forms).await?;
    let by_one = gives(ONE_ONCE, Eval::Inverted, &forms).await?;
    assert_ne!(by_two, by_one, "the two rules match different forms");
    Ok(())
}

/// The body of the two-member rule printed back from the body alone is
/// `#{(item _) (item _)}`. Whether the reader reads that.
#[test]
fn the_canonical_spelling_of_two_members_named_once_is_read_back_or_not() -> Result<()> {
    for text in [
        "(deduce (?f :syntax/expansion `(app/hit)) (?f :syntax/form `(app/alike #{(item _) (item _)})))",
        "(deduce (?f :syntax/expansion `(app/hit)) (?f :syntax/form `(app/alike #{_ _})))",
        "(deduce (?f :syntax/expansion `(app/hit)) (?f :syntax/form `(app/alike #{... _ ... _})))",
    ] {
        let said = match read(text) {
            Err(error) => format!("the reader refuses: {error}"),
            Ok(forms) => match Syntax::try_from(&forms[0]) {
                Err(error) => format!("no tree: {error}"),
                Ok(syntax) => match Rules::of_by(&[syntax], Eval::Inverted) {
                    Ok(_) => "read and accepted as a rule".to_string(),
                    Err(error) => format!("read; refused as a rule: {error}"),
                },
            },
        };
        println!("REVIEW read-back {text} => {said}");
    }
    Ok(())
}

/// A negated pattern. Specification 001, "Premises beside the pattern":
/// "A variable of this pattern is its own, and binds nothing in the
/// rule." The engine joins a variable an `unless` shares with a positive
/// premise. The two readings differ on `(app/pair 1 2)`: with `?a ?b`
/// the pattern's own, the negated pattern matches every pair and the
/// rule matches none; joined, it matches only a pair of two equal parts.
const UNLESS_SHARED: &str = r#"(deduce (?f :syntax/expansion `(app/kept ?a ?b))
  (?f :syntax/form `(app/pair ?a ?b))
  (unless (?f :syntax/form `(app/pair ?b ?a))))"#;
const UNLESS_OWN: &str = r#"(deduce (?f :syntax/expansion `(app/kept ?a ?b))
  (?f :syntax/form `(app/pair ?a ?b))
  (unless (?f :syntax/form `(app/pair ?x ?y))))"#;

#[tokio::test]
async fn what_a_variable_of_a_negated_pattern_is() -> Result<()> {
    let forms = ["(app/pair 1 2)", "(app/pair 1 1)"];
    for (label, eval) in [("inverted", Eval::Inverted), ("engine", Eval::Engine)] {
        let shared = gives(UNLESS_SHARED, eval, &forms).await?;
        let own = gives(UNLESS_OWN, eval, &forms).await?;
        println!("REVIEW unless {label} names shared with the pattern: {shared:?}");
        println!("REVIEW unless {label} names of its own: {own:?}");
    }
    Ok(())
}

/// `count` sets of `size` members each, the members bare variables, in
/// a set, and a template of the same shape: nothing tells any two
/// members of one set apart, nor any two sets.
fn nested(count: usize, size: usize, reversed: bool) -> String {
    let sets = |reversed: bool| -> String {
        (0..count)
            .map(|set| {
                let set = if reversed { count - 1 - set } else { set };
                let members: Vec<String> = (0..size)
                    .map(|member| {
                        let member = if reversed { size - 1 - member } else { member };
                        format!("?v{set}x{member}")
                    })
                    .collect();
                format!("#{{{}}}", members.join(" "))
            })
            .collect::<Vec<_>>()
            .join(" ")
    };
    format!(
        "(deduce (?f :syntax/expansion `(app/out #{{{}}})) (?f :syntax/form `(app/nest #{{{}}})))",
        sets(false),
        sets(reversed)
    )
}

/// [`labelled`], but for one thing: the naming gives every local a name,
/// the ties of sets among them (the body does not read those). The
/// engine's search finds a symmetry at a leaf only from two namings that
/// "name every local" (`permutation`, `canonical.rs:1540-1556`), so the
/// prototype's naming, which leaves the ties out, finds none.
fn labelled_naming_ties(text: &str) -> Result<Labelled> {
    labelled_by(text, true, None)
}

/// The prototype's labelling with two things that can be varied: whether
/// the naming names the ties, and a byte put before every atom's shape,
/// which is the same atoms in another encoding.
fn labelled_by(text: &str, ties: bool, before: Option<u8>) -> Result<Labelled> {
    let rule = blank_once_used(&rule(text)?);
    let mut atoms = Atoms {
        atoms: Vec::new(),
        ties: 0,
    };
    atoms.clause("conclude", &rule.head);
    for clause in &rule.premises {
        atoms.clause("premise", clause);
    }
    if let Some(before) = before {
        for atom in &mut atoms.atoms {
            atom.shape.insert(0, before);
        }
    }
    let mut locals: Vec<String> = uses(&rule).into_keys().collect();
    locals.extend((0..atoms.ties).map(|tie| format!("#{tie}")));
    let mut spelled = 0;
    let names = labelling(
        &locals,
        &atoms.atoms,
        |classes: &[Vec<String>]| -> Result<BTreeMap<String, String>> {
            let mut names = BTreeMap::new();
            let (mut next, mut tie) = (0, 0);
            for local in classes.iter().flatten() {
                if local.starts_with('#') {
                    if ties {
                        names.insert(local.clone(), format!("#{tie}"));
                        tie += 1;
                    }
                } else {
                    names.insert(local.clone(), format!("~{next}"));
                    next += 1;
                }
            }
            Ok(names)
        },
        |names| {
            spelled += 1;
            Ok(body(&rule, names))
        },
    )?;
    Ok(Labelled {
        body: names.map(|names| body(&rule, &names)),
        atoms: atoms.atoms.len(),
        spelled,
    })
}

/// What the labelling does where the members alike are themselves sets
/// of members alike. The design measured one flat set ("it spells n + 1
/// bodies, not n factorial", part 2.5).
#[test]
fn sets_of_members_alike_inside_a_set() -> Result<()> {
    for (count, size) in [
        (2usize, 2usize),
        (2, 3),
        (3, 2),
        (3, 3),
        (2, 4),
        (4, 2),
        (4, 3),
        (3, 4),
    ] {
        let text = nested(count, size, false);
        let other = nested(count, size, true);
        let started = Instant::now();
        let one = labelled(&text)?;
        let took = started.elapsed();
        let other = labelled(&other)?;
        println!(
            "REVIEW nested {count} sets of {size}: {} atoms, {} bodies spelled, {took:?}, {}, two spellings one body: {}",
            one.atoms,
            one.spelled,
            if one.body.is_some() {
                "labelled"
            } else {
                "refused"
            },
            one.body == other.body
        );
        assert_eq!(one.body, other.body, "{count} sets of {size}");
        let started = Instant::now();
        let named = labelled_naming_ties(&text)?;
        let took = started.elapsed();
        println!(
            "REVIEW nested {count} sets of {size}, ties named: {} bodies spelled, {took:?}, {}, the same body: {}",
            named.spelled,
            if named.body.is_some() {
                "labelled"
            } else {
                "refused"
            },
            named.body == one.body
        );
    }
    Ok(())
}

/// The design's test of members alike that the template tells apart
/// leaves its 64-member case out of the assertion
/// (`if kind == "tied" || count != 64`). Whether it holds there, under
/// several orders of the members.
#[test]
fn members_the_template_tells_apart_at_64() -> Result<()> {
    let count = 64usize;
    let placed = |order: &dyn Fn(usize) -> usize| -> String {
        let members: Vec<String> = (0..count)
            .map(|at| format!("(item ?v{})", order(at)))
            .collect();
        let filled: Vec<String> = (0..count).map(|at| format!("?v{at}")).collect();
        format!(
            "(deduce (?f :syntax/expansion `(app/all {})) (?f :syntax/form `(app/alike #{{{}}})))",
            filled.join(" "),
            members.join(" ")
        )
    };
    let first = labelled(&placed(&|at| at))?.body;
    for step in [3usize, 5, 7, 11, 13, 63] {
        let other = labelled(&placed(&|at| (at * step + 3) % count))?.body;
        println!(
            "REVIEW placed 64 members, order at*{step}+3: one body with the order as written: {}",
            first == other
        );
    }
    Ok(())
}

/// The reader's tree has one kind of node for `#{}` and `{}`, and one for
/// `... form` and `(... form)`. The stored nodes of part 2.3 have two
/// spellings for each.
#[test]
fn what_the_reader_gives_where_the_stored_nodes_have_two_spellings() -> Result<()> {
    let tree = |text: &str| -> Result<Syntax> { Ok(Syntax::try_from(&read(text)?[0])?) };
    for (one, other) in [
        ("`(app/x #{})", "`(app/x {})"),
        ("`(app/x ... ?r)", "`(app/x (... ?r))"),
    ] {
        let (a, b) = (tree(one)?, tree(other)?);
        println!(
            "REVIEW reader {one} and {other}: one tree: {}; {a:?}",
            a == b
        );
    }
    Ok(())
}

/// The same pattern in two premises, and a template that names a
/// variable the pattern does not: what the prototype stores.
#[test]
fn the_same_pattern_twice_and_a_variable_only_the_template_names() -> Result<()> {
    let show = |label: &str, text: &str| -> Result<Vec<u8>> {
        let body = labelled(text)?
            .body
            .ok_or_else(|| anyhow!("{label}: refused"))?;
        let ipld: Ipld = serde_ipld_dagcbor::from_slice(&body)?;
        let mut said = String::new();
        shown(&ipld, &mut said);
        println!("REVIEW {label} {} bytes: {said}", body.len());
        Ok(body)
    };
    // One pattern written in two premises under two names, both used.
    let twice = show(
        "twice",
        "(deduce (?f :syntax/expansion `(app/y ?a ?b)) (?f :syntax/form `(app/x ?a)) (?f :syntax/form `(app/x ?b)))",
    )?;
    let once = show(
        "once",
        "(deduce (?f :syntax/expansion `(app/y ?a ?a)) (?f :syntax/form `(app/x ?a)))",
    )?;
    println!(
        "REVIEW twice/once: the two rules give the same expansions and are one body: {}",
        twice == once
    );
    // A variable only the template names, twice: the expansion's own.
    let own = show(
        "own",
        "(deduce (?f :syntax/expansion `(concept (?t ?name ?x) (?t :memo/text ?x))) (?f :syntax/form `(app/memo-kind ?name)))",
    )?;
    let own_renamed = show(
        "own-renamed",
        "(deduce (?f :syntax/expansion `(concept (?this ?n ?value) (?this :memo/text ?value))) (?f :syntax/form `(app/memo-kind ?n)))",
    )?;
    assert_eq!(own, own_renamed);
    // Named once in the template: specification 001 refuses the rule;
    // the prototype's first rule makes it a blank.
    let misspelt = show(
        "misspelt",
        "(deduce (?f :syntax/expansion `(?t :todo/title ?titel)) (?f :syntax/form `(app/titled ?t ?title)))",
    )?;
    let blank = show(
        "blank",
        "(deduce (?f :syntax/expansion `(?t :todo/title _)) (?f :syntax/form `(app/titled ?t _)))",
    )?;
    println!(
        "REVIEW misspelt: the rule the specification refuses and the rule with blanks are one body: {}",
        misspelt == blank
    );
    Ok(())
}

/// The reader gives the empty set as a set of one blank member
/// (`Map([(Reference(""), Blank)])`) and refuses a blank written as a
/// member. The design spells a variable written once as a blank. So a
/// pattern of one member, any, is spelled as the empty set is.
const EMPTY_SET: &str = r#"(deduce (?f :syntax/expansion `(app/hit))
  (?f :syntax/form `(app/x #{})))"#;
const ONE_MEMBER: &str = r#"(deduce (?f :syntax/expansion `(app/hit))
  (?f :syntax/form `(app/x #{?m})))"#;

#[tokio::test]
async fn one_member_named_once_is_spelled_as_the_empty_set() -> Result<()> {
    for text in ["`(app/x #{})", "`(app/x {})", "`(app/x #{?m})"] {
        println!(
            "REVIEW empty reader {text}: {:?}",
            Syntax::try_from(&read(text)?[0])?
        );
    }
    let empty = labelled(EMPTY_SET)?
        .body
        .ok_or_else(|| anyhow!("refused"))?;
    let one = labelled(ONE_MEMBER)?
        .body
        .ok_or_else(|| anyhow!("refused"))?;
    let ipld: Ipld = serde_ipld_dagcbor::from_slice(&empty)?;
    let mut said = String::new();
    shown(
        at(
            &ipld,
            &["rule", "when", "0", "where", "is", "match", "form"],
        )?,
        &mut said,
    );
    println!("REVIEW empty stored pattern of `(app/x #{{}}): {said}");
    println!(
        "REVIEW empty `(app/x #{{}}) and `(app/x #{{?m}}) are one body, byte for byte: {}",
        empty == one
    );
    let forms = ["(app/x #{})", "(app/x #{1})"];
    for (label, eval) in [("inverted", Eval::Inverted), ("engine", Eval::Engine)] {
        let by_empty = gives(EMPTY_SET, eval, &forms).await?;
        let by_one = gives(ONE_MEMBER, eval, &forms).await?;
        println!("REVIEW empty {label} pattern #{{}}: {by_empty:?}");
        println!("REVIEW empty {label} pattern #{{?m}}: {by_one:?}");
    }
    assert_eq!(empty, one, "the two texts are one body");
    // The two ways the driver has disagree about what either pattern
    // matches, and each way takes the two patterns alike.
    assert_ne!(
        gives(EMPTY_SET, Eval::Inverted, &forms).await?,
        gives(EMPTY_SET, Eval::Engine, &forms).await?,
        "the two ways disagree about the pattern of the empty set"
    );
    Ok(())
}

/// Entries of a struct whose keys are variables, and bare variables as
/// members: other spellings of one rule are one body, and a rule that
/// pairs them otherwise is another.
#[test]
fn entries_with_variable_keys_and_bare_members() -> Result<()> {
    let body = |text: &str| -> Result<Vec<u8>> {
        labelled(text)?
            .body
            .ok_or_else(|| anyhow!("refused: {text}"))
    };
    let rule = |pattern: &str, template: &str| {
        format!("(deduce (?f :syntax/expansion `{template}) (?f :syntax/form `{pattern}))")
    };
    let one = body(&rule(
        "(app/s {?k1 ?v1 ?k2 ?v2})",
        "(app/o ?k1 ?v1 ?k2 ?v2)",
    ))?;
    let swapped = body(&rule(
        "(app/s {?k2 ?v2 ?k1 ?v1})",
        "(app/o ?k1 ?v1 ?k2 ?v2)",
    ))?;
    let renamed = body(&rule("(app/s {?a ?b ?c ?d})", "(app/o ?c ?d ?a ?b)"))?;
    let crossed = body(&rule(
        "(app/s {?k1 ?v1 ?k2 ?v2})",
        "(app/o ?k1 ?v2 ?k2 ?v1)",
    ))?;
    println!(
        "REVIEW entries: order swapped one body: {}; renamed one body: {}; crossed another body: {}",
        one == swapped,
        one == renamed,
        one != crossed
    );
    assert_eq!(one, swapped);
    assert_eq!(one, renamed);
    assert_ne!(one, crossed);
    let bare = body(&rule("(app/s #{?a ?b})", "(app/o ?a ?b)"))?;
    let bare_other = body(&rule("(app/s #{?y ?x})", "(app/o ?y ?x)"))?;
    let mixed = body(&rule("(app/s #{?a (item ?b)})", "(app/o ?a ?b)"))?;
    let mixed_other = body(&rule("(app/s #{(item ?q) ?p})", "(app/o ?p ?q)"))?;
    let mixed_apart = body(&rule("(app/s #{?a (item ?b)})", "(app/o ?b ?a)"))?;
    println!(
        "REVIEW bare members: one body: {}; mixed one body: {}; mixed, template crossed, another: {}",
        bare == bare_other,
        mixed == mixed_other,
        mixed != mixed_apart
    );
    assert_eq!(bare, bare_other);
    assert_eq!(mixed, mixed_other);
    assert_ne!(mixed, mixed_apart);
    // A rest inside a rest, in two spellings, and with the template's
    // rests one level off.
    let nested = body(&rule(
        "(app/in ... (row ?k ... ?v))",
        "(app/out ... (row ?k ... ?v))",
    ))?;
    let nested_other = body(&rule(
        "(app/in ... (row ?key ... ?value))",
        "(app/out ... (row ?key ... ?value))",
    ))?;
    let flat = body(&rule(
        "(app/in ... (row ?k ... ?v))",
        "(app/out ... (row ?k ?v))",
    ))?;
    println!(
        "REVIEW nested rests: renamed one body: {}; a template with one rest fewer another body: {}",
        nested == nested_other,
        nested != flat
    );
    assert_eq!(nested, nested_other);
    assert_ne!(nested, flat);
    Ok(())
}

/// Whether the reader reads a variable under a canonical name, which is
/// what an expansion's own variable is named from once its rule is
/// loaded from its stored body (`Walk::tag`,
/// `src/syntax_rules/engine.rs:1658-1688`: "The name is one a document
/// can write").
#[test]
fn a_variable_under_a_canonical_name_is_read_or_not() -> Result<()> {
    for text in [
        "(app/x ?~0)",
        "(app/x ?~3-a1b2c3d4e5f6)",
        "(app/x ?due-a1b2c3d4e5f6)",
    ] {
        let said = match read(text) {
            Err(error) => format!("the reader refuses: {error}"),
            Ok(forms) => match Syntax::try_from(&forms[0]) {
                Err(error) => format!("no tree: {error}"),
                Ok(syntax) => format!("read as {syntax:?}"),
            },
        };
        println!("REVIEW canonical name {text} => {said}");
    }
    Ok(())
}

/// What decides which variable is `~0`. Where nothing is tied, the
/// labelling never spells the body: the names follow the order of the
/// variables' colours, which are hashes of the atoms' shapes and the
/// keys of their slots (`canonical.rs:1640-1660`, `1757-1765`). So the
/// bytes of an atom, which the design does not write down, decide the
/// names in the body and with them the identity. The same atoms with
/// one byte before each shape name the variables of the document's own
/// rules otherwise.
#[test]
fn the_bytes_of_an_atom_decide_the_names() -> Result<()> {
    let rules = [
        (
            "a",
            "(deduce (?f :syntax/expansion `(?t :todo/overdue true)) (?f :syntax/form `(app/overdue ?t)))",
        ),
        (
            "b",
            "(deduce (?f :syntax/expansion `(app/do {:effect #{... (assert ?fact)} :when #{... ?premise}})) (?f :syntax/form `(app/assert-each #{... ?fact} ... ?premise)))",
        ),
        (
            "c",
            "(deduce (?f :syntax/expansion `(app/do {:effect #{... (assert ?fact)} :when #{... ?premise} ... {?key ?value}})) (?f :syntax/form `(app/assert-each #{... ?fact} ... {?key ?value} ... ?premise)))",
        ),
    ];
    let mut moved = 0;
    for (label, text) in rules {
        let as_built = labelled_by(text, false, None)?.body;
        assert_eq!(as_built, labelled(text)?.body, "the prototype as it is");
        let mut differ = Vec::new();
        for before in [0u8, 1, 2, 3] {
            if labelled_by(text, false, Some(before))?.body != as_built {
                differ.push(before);
            }
        }
        println!(
            "REVIEW atoms {label}: of four other encodings of the same atoms, {} give another body: {differ:?}",
            differ.len()
        );
        moved += differ.len();
    }
    assert!(moved > 0, "some encoding of the atoms moves a body");
    Ok(())
}
