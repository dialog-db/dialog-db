//! Experiments for `design/macros/stored-definitions-design.md`.
//!
//! The design was revised after review, and this file holds the
//! experiments of both versions.
//!
//! **What the revised design stores**: the ordinary rules a rule about
//! syntax compiles to on the engine alone, in the engine's body of
//! today, under the entities the engine gives them. Measured by:
//!
//! - `what_one_rule_lowers_to_alone_and_among_others`: the rules each
//!   example rule compiles to, with their bytes and entities (the lines
//!   `TEXT` and `VECTOR`, kept in `design-vectors.txt`: a text, then the
//!   bodies it compiles to); that each decodes, is
//!   stored as its entity and encodes again to the same bytes; that it
//!   compiles to the same entities alone, among the others, and written
//!   in another spelling;
//! - `what_a_stored_rule_is_without_its_name_in_the_conclusion`: the
//!   same rules with the rule's name taken out of what they conclude,
//!   as his decision of 2026-12-24 asks: the engine reads them, and one
//!   rule under two names or none is one entity;
//! - `what_a_set_in_a_pattern_compiles_to_today`: what the two
//!   evaluators answer for a set in a pattern;
//! - `what_lowering_at_load_costs`: decoding stored rules beside
//!   compiling them from text;
//! - `richer_claims_as_attribute_declarations`: a claim as a content of
//!   its own;
//! - with `integration-tests`,
//!   `synced::it_syncs_the_ordinary_rule_a_rule_about_syntax_compiles_to`:
//!   such rules pushed by one replica are found by their word on a
//!   second that held no block, and the engine reads them there.
//!
//! **What the first version stored, now withdrawn**: one rule whose body
//! holds the pattern and the template as the forms the author wrote
//! (`Node`, `labelled`, `report` and the tests that use them, with the
//! generator and `synced::it_syncs_a_rule_about_syntax_and_compiles_with_it`).
//! They are kept as they were reviewed, as the record of that body and
//! of what its labelling did. A reviewer found faults in that body which
//! these tests do not repair; the document says which, and why the body
//! is withdrawn.
//!
//! Nothing in the crates is changed. The labelling is the engine's own
//! (`dialog_query::rule::canonical::labelling`), given atoms made here
//! for the withdrawn body only.
//!
//! Every test prints lines that start `DESIGN`; the document cites them.
//!
//! Run: `cargo test -p dialog-notation --test stored_definitions_design -- --nocapture --test-threads=1`,
//! and with `--features integration-tests` for `synced`.
//!
//! Native only: the measurements are of bytes, which do not differ in
//! the browser, and the S3 server `synced` uses is provisioned natively.
//! No test here covers the browser: these are experiments for a design,
//! not tests of what the crates do.
#![cfg(not(target_arch = "wasm32"))]
// One test commits to a branch nothing else writes.
#![allow(deprecated)]

use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;

use anyhow::{Result, anyhow, bail};
use dialog_corpus::{Cardinality, Fact, Selector, Value};
use dialog_notation::syntax_rules::{Eval, Rules};
use dialog_notation::{Analyzer, Step, Syntax, check, read};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_query::attribute::AttributeDescriptor;
use dialog_query::rule::canonical::{Atom, labelling};
use dialog_query::{Any, DeductiveRule, Term, Type};
use futures_util::TryStreamExt as _;
use ipld_core::ipld::Ipld;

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

/// The bytes of each form `text` writes with a backtick, as the value
/// the notation keeps a form as.
fn as_values(text: &str) -> Result<Vec<usize>> {
    fn quoted(syntax: &Syntax, sizes: &mut Vec<usize>) -> Result<()> {
        match syntax {
            Syntax::Application(operator, operand) => {
                if word(operator, "quasiquote") && operand.items.len() == 1 {
                    sizes.push(operand.items[0].encode()?.len());
                    return Ok(());
                }
                for item in &operand.items {
                    quoted(item, sizes)?;
                }
            }
            Syntax::Tuple(items) => {
                for item in items {
                    quoted(item, sizes)?;
                }
            }
            _ => {}
        }
        Ok(())
    }
    let mut sizes = Vec::new();
    quoted(&Syntax::try_from(&read(text)?[0])?, &mut sizes)?;
    Ok(sizes)
}

/// Print the proposed body of `text` and give its bytes.
fn report(label: &str, text: &str) -> Result<Vec<u8>> {
    let labelled = labelled(text)?;
    let body = labelled
        .body
        .ok_or_else(|| anyhow!("{label}: the labelling refused the rule"))?;
    let ipld: Ipld = serde_ipld_dagcbor::from_slice(&body)?;
    let mut said = String::new();
    shown(&ipld, &mut said);
    let values = as_values(text)?;
    println!(
        "DESIGN {label} text {} bytes; proposed body {} bytes; atoms {}; bodies spelled by the search {}; its quoted forms as values {:?} = {} bytes",
        text.len(),
        body.len(),
        labelled.atoms,
        labelled.spelled,
        values,
        values.iter().sum::<usize>()
    );
    println!("DESIGN {label} body: {said}");
    println!("DESIGN {label} hex: {}", hex(&body));
    Ok(body)
}

/// (a) The smallest: one pattern and one expansion.
const SMALLEST: &str = r#"(deduce (?f :syntax/expansion `(?t :todo/overdue true)) :name :app/overdue
  (?f :syntax/form `(app/overdue ?t)))"#;
const SMALLEST_RENAMED: &str = r#"(deduce (?form :syntax/expansion `(?todo :todo/overdue true)) :name :app/overdue
  (?form :syntax/form `(app/overdue ?todo)))"#;
const SMALLEST_UNNAMED: &str = r#"(deduce (?f :syntax/expansion `(?t :todo/overdue true))
  (?f :syntax/form `(app/overdue ?t)))"#;

/// (b) A rest, and a template written once for each member.
const EACH: &str = r#"(deduce (?f :syntax/expansion `(app/do {:effect #{... (assert ?fact)} :when #{... ?premise}}))
  :name :app/assert-each
  (?f :syntax/form `(app/assert-each #{... ?fact} ... ?premise)))"#;
const EACH_RESPELLED: &str = r#"(deduce (?form :syntax/expansion `(app/do {:when #{... ?p} :effect #{... (assert ?each)}}))
  :name :app/assert-each
  (?form :syntax/form `(app/assert-each #{... ?each} ... ?p)))"#;

/// (b) of the port as it is, with four premises.
const INDUCE: &str = r#"(deduce (?f :syntax/induction* `(induce {:when #{... ?premises} :assert ?asserts :retract ?retracts}))
  :name :app.do/induce
  (?f :syntax/form `(app/do {:when #{... ?premises} ... ?keys}))
  (?f :app.do/writes* true)
  (?f :app.do/assert* (distinct ?asserts))
  (?f :app.do/retract* (distinct ?retracts)))"#;
const INDUCE_RESPELLED: &str = r#"(deduce (?form :syntax/induction* `(induce {:retract ?r :when #{... ?when} :assert ?a}))
  :name :app.do/induce
  (?form :app.do/retract* (distinct ?r))
  (?form :app.do/assert* (distinct ?a))
  (?form :app.do/writes* true)
  (?form :syntax/form `(app/do {... ?rest :when #{... ?when}})))"#;

/// (c) Keyword pairs.
const PAIRS: &str = r#"(deduce (?f :syntax/expansion `(app/do {:effect #{... (assert ?fact)} :when #{... ?premise} ... {?key ?value}}))
  :name :app/assert-each
  (?f :syntax/form `(app/assert-each #{... ?fact} ... {?key ?value} ... ?premise)))"#;
const PAIRS_RESPELLED: &str = r#"(deduce (?g :syntax/expansion `(app/do {... {?k ?v} :when #{... ?p} :effect #{... (assert ?x)}}))
  :name :app/assert-each
  (?g :syntax/form `(app/assert-each #{... ?x} ... {?k ?v} ... ?p)))"#;

#[test]
fn the_three_rules_about_syntax_as_proposed() -> Result<()> {
    let smallest = report("a", SMALLEST)?;
    assert_eq!(smallest, report("a-renamed", SMALLEST_RENAMED)?);
    assert_eq!(
        smallest,
        report("a-unnamed", SMALLEST_UNNAMED)?,
        "a name is no part of the body"
    );
    let each = report("b", EACH)?;
    assert_eq!(each, report("b-respelled", EACH_RESPELLED)?);
    let induce = report("b-induce", INDUCE)?;
    assert_eq!(induce, report("b-induce-respelled", INDUCE_RESPELLED)?);
    let pairs = report("c", PAIRS)?;
    assert_eq!(pairs, report("c-respelled", PAIRS_RESPELLED)?);
    Ok(())
}

/// Two members of a set in a pattern, written in either order with
/// other names (#1480).
const SET_ONE: &str = r#"(deduce (?f :syntax/expansion `(app/both ?a ?b)) :name :app/pair
  (?f :syntax/form `(app/pair #{(first ?a) (second ?b)})))"#;
const SET_OTHER: &str = r#"(deduce (?g :syntax/expansion `(app/both ?x ?y)) :name :app/pair
  (?g :syntax/form `(app/pair #{(second ?y) (first ?x)})))"#;

/// Two members alike but for their variables, which the template tells
/// apart: the same rule whichever is written first.
const ALIKE_ONE: &str = r#"(deduce (?f :syntax/expansion `(app/both ?a ?b)) :name :app/alike
  (?f :syntax/form `(app/alike #{(item ?a) (item ?b)})))"#;
const ALIKE_OTHER: &str = r#"(deduce (?f :syntax/expansion `(app/both ?b ?a)) :name :app/alike
  (?f :syntax/form `(app/alike #{(item ?a) (item ?b)})))"#;

/// Two members alike that nothing tells apart: the template is a set
/// too.
const TIED_ONE: &str = r#"(deduce (?f :syntax/expansion `(app/both #{?a ?b})) :name :app/tied
  (?f :syntax/form `(app/tied #{(item ?a) (item ?b)})))"#;
const TIED_OTHER: &str = r#"(deduce (?f :syntax/expansion `(app/both #{?y ?x})) :name :app/tied
  (?f :syntax/form `(app/tied #{(item ?x) (item ?y)})))"#;

/// Two rules that differ in what they mean: the template pairs the
/// members with other words.
const APART_ONE: &str = r#"(deduce (?f :syntax/expansion `(app/both ?a ?b)) :name :app/apart
  (?f :syntax/form `(app/apart #{(first ?a) (second ?b)})))"#;
const APART_OTHER: &str = r#"(deduce (?f :syntax/expansion `(app/both ?b ?a)) :name :app/apart
  (?f :syntax/form `(app/apart #{(first ?a) (second ?b)})))"#;

/// Two named parts of a pattern, written in either order.
const KEYS_ONE: &str = r#"(deduce (?f :syntax/expansion `(app/done ?w ?e)) :name :app/opt
  (?f :syntax/form `(app/opt {:when ?w :effect ?e})))"#;
const KEYS_OTHER: &str = r#"(deduce (?f :syntax/expansion `(app/done ?when ?effect)) :name :app/opt
  (?f :syntax/form `(app/opt {:effect ?effect :when ?when})))"#;

#[test]
fn members_and_keys_in_either_order_are_one_body() -> Result<()> {
    assert_eq!(
        report("set-order", SET_ONE)?,
        report("set-order-other", SET_OTHER)?
    );
    assert_eq!(
        report("set-alike", ALIKE_ONE)?,
        report("set-alike-other", ALIKE_OTHER)?
    );
    assert_eq!(
        report("set-tied", TIED_ONE)?,
        report("set-tied-other", TIED_OTHER)?
    );
    assert_eq!(
        report("key-order", KEYS_ONE)?,
        report("key-order-other", KEYS_OTHER)?
    );
    assert_ne!(
        report("set-apart", APART_ONE)?,
        report("set-apart-other", APART_OTHER)?,
        "two rules that expand differently are two bodies"
    );
    Ok(())
}

const OWN: &str = r#"(deduce (?f :syntax/expansion* `(concept (?t ?name ?x) (?t :memo/text ?x)))
  (?f :syntax/form `(app/memo-kind ?name)))"#;
const OWN_RENAMED: &str = r#"(deduce (?form :syntax/expansion* `(concept (?todo ?kind ?text) (?todo :memo/text ?text)))
  (?form :syntax/form `(app/memo-kind ?kind)))"#;
const OWN_SWAPPED: &str = r#"(deduce (?f :syntax/expansion* `(concept (?x ?name ?t) (?x :memo/text ?t)))
  (?f :syntax/form `(app/memo-kind ?name)))"#;
const OWN_OTHER: &str = r#"(deduce (?f :syntax/expansion* `(concept (?t ?name ?x) (?x :memo/text ?t)))
  (?f :syntax/form `(app/memo-kind ?name)))"#;

/// A template's own variables, which no pattern binds (specification
/// 001, "Variables an expansion introduces"): they are named by the
/// labelling like any other, so a rule written with other names for
/// them is one body, and the stored name of each is the same in every
/// spelling.
#[test]
fn a_templates_own_variables() -> Result<()> {
    let own = report("own", OWN)?;
    assert_eq!(own, report("own-renamed", OWN_RENAMED)?);
    assert_eq!(own, report("own-swapped", OWN_SWAPPED)?);
    assert_ne!(
        own,
        report("own-other", OWN_OTHER)?,
        "own variables that stand elsewhere are another rule"
    );
    Ok(())
}

const PAIR_IN_CALL: &str = r#"(deduce (?f :syntax/expansion `(app/do #{(assert ?x)} :name :x (p)))
  (?f :syntax/form `(app/named ?x)))"#;
const PAIR_IN_FACT: &str = r#"(deduce (?f :syntax/expansion `(?e :foo/bar ?v :in :session))
  (?f :syntax/form `(app/in-session ?e ?v)))"#;

/// Two templates that write a keyword and a part after it outside
/// braces, as the reader reads them today: a call's `:name :x`, and a
/// fact's `:in :session`. Reported, so the document can say what each
/// is stored as and what a change of the reader would move.
#[test]
fn pairs_written_outside_braces() -> Result<()> {
    report("pair-in-call", PAIR_IN_CALL)?;
    report("pair-in-fact", PAIR_IN_FACT)?;
    Ok(())
}

/// A pattern of `count` members alike but for their variables, and a
/// template that is a set of them, written in the order `order` gives.
fn alike(count: usize, order: impl Fn(usize) -> usize) -> String {
    let members: Vec<String> = (0..count)
        .map(|at| format!("(item ?v{})", order(at)))
        .collect();
    let filled: Vec<String> = (0..count).map(|at| format!("?v{at}")).collect();
    format!(
        "(deduce (?f :syntax/expansion `(app/all #{{{}}})) (?f :syntax/form `(app/alike #{{{}}})))",
        filled.join(" "),
        members.join(" ")
    )
}

/// A pattern of `count` members alike, each used at its own place of a
/// template that has an order.
fn placed(count: usize, order: impl Fn(usize) -> usize) -> String {
    let members: Vec<String> = (0..count)
        .map(|at| format!("(item ?v{})", order(at)))
        .collect();
    let filled: Vec<String> = (0..count).map(|at| format!("?v{at}")).collect();
    format!(
        "(deduce (?f :syntax/expansion `(app/all {})) (?f :syntax/form `(app/alike #{{{}}})))",
        filled.join(" "),
        members.join(" ")
    )
}

/// What the labelling does as the number of members alike grows: how
/// many bodies the search spells, how long it takes, and whether it
/// refuses. Two spellings are compared at each size.
#[test]
fn many_members_alike() -> Result<()> {
    for count in [2usize, 4, 8, 16, 32, 64] {
        for (kind, text, other) in [
            (
                "tied",
                alike(count, |at| at),
                alike(count, |at| count - 1 - at),
            ),
            (
                "placed",
                placed(count, |at| at),
                placed(count, |at| (at * 7 + 3) % count),
            ),
        ] {
            let started = Instant::now();
            let one = labelled(&text)?;
            let took = started.elapsed();
            let other = labelled(&other)?;
            println!(
                "DESIGN alike {kind} {count} members: {} atoms, {} bodies spelled, {:?}, {}, body {} bytes, two spellings one body: {}",
                one.atoms,
                one.spelled,
                took,
                if one.body.is_some() {
                    "labelled"
                } else {
                    "refused"
                },
                one.body.as_ref().map_or(0, Vec::len),
                one.body == other.body
            );
            assert_eq!(
                one.body.is_some(),
                other.body.is_some(),
                "a rule is refused in every spelling or in none"
            );
            if kind == "tied" || count != 64 {
                assert_eq!(one.body, other.body);
            }
        }
    }
    Ok(())
}

/// An ordinary rule, a claim and a concept, as the forms they are: what
/// the notation keeps each as a value, for the comparison the document
/// makes with the bodies the engine stores today.
#[test]
fn ordinary_definitions_as_values() -> Result<()> {
    for (label, text) in [
        ("rule", "(deduce (?t :todo/loud ?x) (?t :todo/text ?x))"),
        (
            "claim",
            "(claim (:todo/state [:open :done]) :xyz.todo/state)",
        ),
        (
            "concept",
            "(concept (?t :todo/pending {:text ?x})\n  (?t :todo/text ?x :todo/state :open))",
        ),
    ] {
        let syntax = Syntax::try_from(&read(text)?[0])?;
        println!(
            "DESIGN ordinary {label}: {} bytes of text, {} bytes as the value of its form",
            text.len(),
            syntax.encode()?.len()
        );
    }
    Ok(())
}

/// What the engine stores for an attribute's declaration, which is what
/// the design stores a claim as: every fact, with its bytes.
#[tokio::test]
async fn a_claim_as_an_attribute_declaration() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let attribute = AttributeDescriptor::new(
        "xyz.todo/text".parse()?,
        "",
        Cardinality::One,
        Some(Type::String),
    );
    branch
        .transaction()
        .declare(&attribute)?
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let facts: Vec<Fact> = branch
        .claims()
        .select(Selector::new().the_starting_with("dialog.attribute/"))
        .to_owned()
        .perform(&operator)
        .await?
        .try_collect()
        .await?;
    let mut total = 0;
    for fact in &facts {
        let (of, the) = (fact.of.to_string(), fact.the.to_string());
        let bytes = of.len() + the.len() + fact.is.to_bytes().len();
        total += bytes;
        println!(
            "DESIGN claim fact ({of} {the} {:?}) = {bytes} bytes",
            fact.is
        );
    }
    println!(
        "DESIGN claim total {} facts, {total} bytes once",
        facts.len()
    );
    Ok(())
}

/// A content of its own for a claim: the attribute its facts are kept
/// under, how many a cell holds, and its type as the form a claim writes
/// it, in the nodes of the proposed body. No variable stands in it, so
/// its canonical spelling is the order of a record's members by their
/// bytes.
fn claimed(claim: &dialog_notation::DeclaredClaim) -> Ipld {
    let kind = spell(&node(&claim.claim.value.form()), &Naming::Holes);
    map([
        ("format", Ipld::Integer(1)),
        (
            "claim",
            map([
                ("the", Ipld::String(claim.claim.the.clone())),
                (
                    "cardinality",
                    Ipld::String(format!("{:?}", claim.claim.cardinality).to_lowercase()),
                ),
                ("is", kind),
            ]),
        ),
    ])
}

/// The one claim a text declares, if the check gives one.
fn declared(text: &str) -> Result<Option<dialog_notation::DeclaredClaim>> {
    let mut analyzer = Analyzer::new()?;
    let checked = check(&mut analyzer, text);
    Ok(match checked.declarations().first() {
        Some(dialog_notation::Declaration::Claim(claim)) => Some(claim.clone()),
        _ => {
            println!(
                "DESIGN claim: the check gave no declared claim for {text}: {:?}",
                checked
                    .diagnostics()
                    .iter()
                    .map(|diagnostic| diagnostic.message.clone())
                    .collect::<Vec<_>>()
            );
            None
        }
    })
}

/// A claim printed from its content and the name it is written under.
fn claim_printed(content: &Ipld, name: &str) -> Result<String> {
    let claim = held(content, "claim")?;
    let text = |key: &str| -> Result<String> {
        match held(claim, key)? {
            Ipld::String(text) => Ok(text.clone()),
            other => Err(anyhow::anyhow!("{key} is not text: {other:?}")),
        }
    };
    // A collection keyed by a type is written with the type bare,
    // `{text entity}`, and a record's member as a label, `{:title text}`.
    // The notation gives a member named as a type word as a keyword
    // (`Type::form`), so a key that is one of the three key types as a
    // word is always a collection's.
    let kind = held(claim, "is")?;
    let keyed = match kind {
        Ipld::Map(kind) => match kind.get("struct") {
            Some(Ipld::List(entries)) => match entries.as_slice() {
                [Ipld::List(pair)] => match &pair[0] {
                    Ipld::Map(key) => match key.get("word") {
                        Some(Ipld::String(word))
                            if ["text", "keyword", "position"].contains(&word.as_str()) =>
                        {
                            Some(format!("{{{word} {}}}", said(&pair[1])?))
                        }
                        _ => None,
                    },
                    _ => None,
                },
                _ => None,
            },
            _ => None,
        },
        _ => None,
    };
    let kind = match keyed {
        Some(keyed) => keyed,
        None => said(kind)?,
    };
    Ok(format!(
        "(claim (:{name} {kind}) {{:the :{} :cardinality :{}}})",
        text("the")?,
        text("cardinality")?
    ))
}

/// What the engine stores for claims that say more than one value's
/// type, beside a content of the claim's own. Each claim is checked and
/// its descriptor declared through the engine's API on a branch of its
/// own, and every fact is printed. Then:
///
/// - two claims that differ in what a record holds, and two that differ
///   in `keyword` against `entity`, are one declaration fact for fact,
///   and two contents;
/// - a record's members in either order are one content;
/// - a claim printed from its content, checked again, is that content.
#[tokio::test]
async fn richer_claims_as_attribute_declarations() -> Result<()> {
    let mut stored: BTreeMap<&str, (Vec<u8>, BTreeSet<String>)> = BTreeMap::new();
    for (label, text) in [
        (
            "record",
            "(claim (:chat/say {:text text :at natural}) :xyz.chat/say)",
        ),
        (
            "record-reordered",
            "(claim (:chat/say {:at natural :text text}) :xyz.chat/say)",
        ),
        (
            "record-other",
            "(claim (:chat/say {:text natural}) :xyz.chat/say)",
        ),
        (
            "list",
            "(claim (:grocery/aisles (list text)) {:the :xyz.grocery/aisles :cardinality :one})",
        ),
        (
            "option",
            "(claim (:grocery/card {:note (option text) :title text}) :xyz.grocery/card)",
        ),
        (
            "listed",
            "(claim (:account/status [:suspended :active]) :xyz.account/status)",
        ),
        (
            "keyed",
            "(claim (:doc/index {text entity}) {:the :xyz.doc.index :cardinality :one})",
        ),
        ("keyword", "(claim (:badge/tag* keyword) :xyz.badge/tag)"),
        ("entity", "(claim (:badge/tag* entity) :xyz.badge/tag)"),
    ] {
        let Some(claim) = declared(text)? else {
            continue;
        };
        let content = claimed(&claim);
        let mut said = String::new();
        shown(&content, &mut said);
        // As one fact: an entity `claim:` and a reference in base58 (50
        // bytes, as a rule's is 49 under `rule:`), the attribute, and
        // the content.
        println!(
            "DESIGN claim {label} content, {} bytes, {} as one fact under dialog.claim/source: {said}",
            bytes(&content).len(),
            50 + "dialog.claim/source".len() + bytes(&content).len()
        );
        println!(
            "DESIGN claim {label} is called {} by the notation today, under the name {}",
            claim.claim.refers(),
            claim.claim.name
        );
        let back = claim_printed(&content, &claim.claim.name)?;
        match declared(&back)? {
            Some(again) => {
                assert_eq!(
                    bytes(&claimed(&again)),
                    bytes(&content),
                    "{label}: printed back as {back}"
                );
                println!(
                    "DESIGN claim {label} printed from its content and checked again is that content: {back}"
                );
            }
            None => println!("DESIGN claim {label} printed from its content is refused: {back}"),
        }
        let (operator, peer) = test_session_with_peer().await;
        let repo = test_repo(&operator, &peer).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        branch
            .transaction()
            .declare(&claim.descriptor)?
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let facts: Vec<Fact> = branch
            .claims()
            .select(Selector::new().the_starting_with("dialog.attribute/"))
            .to_owned()
            .perform(&operator)
            .await?
            .try_collect()
            .await?;
        let mut total = 0;
        let mut declaration = BTreeSet::new();
        for fact in &facts {
            let (of, the) = (fact.of.to_string(), fact.the.to_string());
            total += of.len() + the.len() + fact.is.to_bytes().len();
            println!("DESIGN claim {label} fact ({the} {:?})", fact.is);
            declaration.insert(format!("{of} {the} {:?}", fact.is));
        }
        println!(
            "DESIGN claim {label}: {text} is {} facts, {total} bytes once",
            facts.len()
        );
        stored.insert(label, (bytes(&content), declaration));
    }
    for (one, other) in [("record", "record-other"), ("keyword", "entity")] {
        let (one_content, one_declaration) = &stored[one];
        let (other_content, other_declaration) = &stored[other];
        assert_eq!(
            one_declaration, other_declaration,
            "{one} and {other} are one declaration"
        );
        assert_ne!(
            one_content, other_content,
            "{one} and {other} say two things"
        );
        println!(
            "DESIGN claims {one} and {other} are one declaration as the engine stores it, entity and facts alike, and two contents"
        );
    }
    assert_eq!(stored["record"].0, stored["record-reordered"].0);
    println!("DESIGN claims record and record-reordered are one content");
    Ok(())
}

/// The claims of the relations the port's rules read beside the form.
const PORT_CLAIMS: &str = r#"
(claim (:app.do/assert* any) :app.do.form/assert)
(claim (:app.do/retract* any) :app.do.form/retract)
(claim (:app.do/derive* any) :app.do.form/derive)
(claim (:app.do/writes* boolean) :app.do.form/writes)
(claim (:app.do/derives* boolean) :app.do.form/derives)
"#;

/// What a load pays where the stored body is the rule as written and
/// the engine's patterns are made of it when it is loaded: the time to
/// read, lower and compile a rule on the engine alone, beside the time
/// to decode and compile the ordinary rules it lowers to, which is what
/// a load pays where those are what is stored.
#[test]
fn what_lowering_at_load_costs() -> Result<()> {
    const ROUNDS: u32 = 200;
    for (label, text) in [
        ("a", SMALLEST),
        ("b", EACH),
        ("b-induce", INDUCE),
        ("c", PAIRS),
    ] {
        let text = format!("{PORT_CLAIMS}\n{text}");
        let rules = Rules::read_by(&text, Eval::Engine).map_err(|error| anyhow!("{error}"))?;
        let bodies: Vec<Vec<u8>> = rules.compiled().map(DeductiveRule::encode).collect();

        let started = Instant::now();
        for _ in 0..ROUNDS {
            Rules::read_by(&text, Eval::Engine).map_err(|error| anyhow!("{error}"))?;
        }
        let lowered = started.elapsed() / ROUNDS;

        let started = Instant::now();
        for _ in 0..ROUNDS {
            Rules::read_by(&text, Eval::Inverted).map_err(|error| anyhow!("{error}"))?;
        }
        let inverted = started.elapsed() / ROUNDS;

        let started = Instant::now();
        for _ in 0..ROUNDS {
            for body in &bodies {
                DeductiveRule::decode(body).map_err(|error| anyhow!("{error:?}"))?;
            }
        }
        let decoded = started.elapsed() / ROUNDS;
        println!(
            "DESIGN load {label}: read, lower and compile on the engine alone {lowered:?}; read for \
             the inverted match {inverted:?}; decode its {} lowered bodies {decoded:?}",
            bodies.len()
        );
    }
    Ok(())
}

/// What the lowering that exists gives for a rule about syntax, alone
/// and with other rules beside it: how many ordinary rules, each with
/// the entity the engine gives it and the bytes of its body. These are
/// rules of today's format, which the engine evaluates as it is.
///
/// It reports whether the rules one rule lowers to are the same rules
/// when others stand beside it, which is whether the lowering is a
/// function of the one rule.
#[test]
fn what_one_rule_lowers_to_alone_and_among_others() -> Result<()> {
    let lowered = |text: &str| -> Result<Vec<(String, String)>> {
        let rules = Rules::read_by(&format!("{PORT_CLAIMS}\n{text}"), Eval::Engine)
            .map_err(|error| anyhow!("{error}"))?;
        Ok(rules
            .lowered()
            .iter()
            .flat_map(|lowered| {
                lowered
                    .rules
                    .iter()
                    .map(|rule| (lowered.name.clone(), rule.to_string()))
            })
            .collect())
    };
    let entities = |text: &str| -> Result<BTreeMap<String, usize>> {
        let rules = Rules::read_by(&format!("{PORT_CLAIMS}\n{text}"), Eval::Engine)
            .map_err(|error| anyhow!("{error}"))?;
        Ok(rules
            .compiled()
            .map(|rule| (rule.this().to_string(), rule.encode().len()))
            .collect())
    };
    let each = [
        ("a", SMALLEST),
        ("b", EACH),
        ("b-induce", INDUCE),
        ("c", PAIRS),
    ];
    let mut alone = BTreeMap::new();
    for (label, text) in each {
        let given = entities(text)?;
        let authored = lowered(text)?;
        println!(
            "DESIGN lowered {label}: {} ordinary rule(s), bodies of {:?} bytes, entities {:?}",
            given.len(),
            given.values().collect::<Vec<_>>(),
            given
                .keys()
                .map(|entity| entity.chars().take(13).collect::<String>())
                .collect::<Vec<_>>()
        );
        let rules = Rules::read_by(&format!("{PORT_CLAIMS}\n{text}"), Eval::Engine)
            .map_err(|error| anyhow!("{error}"))?;
        // The text the bodies below were compiled from, on one line: a
        // vector of the compile is a text and the entities it gives.
        println!(
            "TEXT {label} {}",
            text.split_whitespace().collect::<Vec<_>>().join(" ")
        );
        for rule in rules.compiled() {
            let body = rule.encode();
            let again = DeductiveRule::decode(&body).map_err(|error| anyhow!("{error}"))?;
            assert!(
                again.stored_as(&rule.this()),
                "a body is stored as its entity"
            );
            assert_eq!(again.encode(), body, "a body decoded encodes to itself");
            println!(
                "VECTOR {label} {} {} {}",
                rule.this(),
                body.len(),
                body.iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect::<String>()
            );
        }
        for (name, rule) in &authored {
            println!("DESIGN lowered {label} {name}: {rule}");
        }
        alone.insert(label, given);
    }
    let together = entities(&format!("{SMALLEST}\n{EACH}\n{INDUCE}\n{PAIRS}"))?;
    for (label, given) in &alone {
        let kept = given
            .keys()
            .filter(|entity| together.contains_key(*entity))
            .count();
        println!(
            "DESIGN lowered {label} among the other three: {kept} of its {} rules are the same entity",
            given.len()
        );
    }
    println!(
        "DESIGN lowered: the four rules together lower to {} ordinary rules",
        together.len()
    );
    // The same rule written with other variable names, and with its
    // premises, members and entries in another order.
    for (label, text, other) in [
        ("a", SMALLEST, SMALLEST_RENAMED),
        ("b", EACH, EACH_RESPELLED),
        ("b-induce", INDUCE, INDUCE_RESPELLED),
        ("c", PAIRS, PAIRS_RESPELLED),
    ] {
        let (one, two) = (entities(text)?, entities(other)?);
        let alike = one
            .keys()
            .filter(|entity| two.contains_key(*entity))
            .count();
        println!(
            "DESIGN lowered {label} respelled: {alike} of its {} rules are the same entity as \
             compiled from the other spelling, which compiles to {}",
            one.len(),
            two.len()
        );
    }
    let unnamed = entities(SMALLEST_UNNAMED)?;
    let renamed = entities(
        "(deduce (?form :syntax/expansion `(?todo :todo/overdue true))\n  \
         (?form :syntax/form `(app/overdue ?todo)))",
    )?;
    println!(
        "DESIGN lowered a with no name, respelled: the same entity: {}",
        unnamed.keys().eq(renamed.keys())
    );
    Ok(())
}

/// What exists today for a set in a pattern, on the two evaluators: the
/// rules the engine's lowering gives (their entities), and what each
/// evaluator answers for a form with no member, one member and two.
/// Nothing is asserted about which answer is right: the test records
/// what a rule stored as it compiles today would do.
#[tokio::test]
async fn what_a_set_in_a_pattern_compiles_to_today() -> Result<()> {
    let (operator, _profile) = test_session_with_peer().await;
    let patterns = [
        ("empty", "#{}"),
        ("one-variable", "#{?m}"),
        ("one-shaped", "#{(item ?a)}"),
        ("two-alike", "#{(item ?a) (item ?b)}"),
        ("two-unlike", "#{(item ?a) (other ?b)}"),
        ("two-unlike-reordered", "#{(other ?b) (item ?a)}"),
    ];
    let forms = [
        "(app/x #{})",
        "(app/x #{(item 1)})",
        "(app/x #{(item 1) (item 2)})",
        "(app/x #{(item 1) (other 2)})",
    ];
    let mut entities = BTreeMap::new();
    for (label, pattern) in patterns {
        let text = format!(
            "(deduce (?f :syntax/expansion `(app/seen true)) (?f :syntax/form `(app/x {pattern})))"
        );
        for eval in [Eval::Engine, Eval::Inverted] {
            let rules = match Rules::read_by(&text, eval) {
                Ok(rules) => rules,
                Err(error) => {
                    println!("DESIGN set {label} {eval:?}: refused when read: {error}");
                    continue;
                }
            };
            if matches!(eval, Eval::Engine) {
                let given: Vec<String> = rules
                    .compiled()
                    .map(|rule| rule.this().to_string().chars().take(13).collect())
                    .collect();
                println!(
                    "DESIGN set {label}: compiles to {} rule(s) {given:?}",
                    given.len()
                );
                entities.insert(label, given);
            }
            let mut answers = Vec::new();
            for form in forms {
                let read = read(form)?;
                let syntax = Syntax::try_from(read.first().ok_or_else(|| anyhow!("a form"))?)?;
                let answer = match rules.expand(&[syntax], &operator).await {
                    Ok(mut expanded) => match expanded.remove(0) {
                        Ok(expanded) => format!("{} form(s)", expanded.forms.len()),
                        Err(error) => format!("refused ({})", error.to_string().len()),
                    },
                    Err(error) => format!("failed ({})", error.to_string().len()),
                };
                answers.push(format!("{form} -> {answer}"));
            }
            println!("DESIGN set {label} {eval:?}: {}", answers.join("; "));
        }
    }
    println!(
        "DESIGN set: empty and one-variable are the same rule(s): {}; two-unlike and its \
         reordering are the same rule(s): {}",
        entities.get("empty") == entities.get("one-variable"),
        entities.get("two-unlike") == entities.get("two-unlike-reordered")
    );
    Ok(())
}

/// Which set patterns compile today with a formula that takes a set
/// apart. `collection/apart` is not a feature the maintainer has taken,
/// so a rule whose bodies hold it is one the design refuses to store.
/// The lines say, for each pattern, how many rules it compiles to and
/// whether a body names the formula, or how the compile refuses it.
#[test]
fn which_set_patterns_compile_with_a_formula_today() {
    let patterns = [
        "#{... ?all}",
        "#{... (assert ?fact)}",
        "#{?m}",
        "#{(item ?a)}",
        "#{?first ... ?rest}",
        "#{?a ?b}",
        "#{(assert ?fact) ... ?effect}",
        "#{(item ?a) (other ?b)}",
        "#{... (assert ?fact) ... ?rest}",
        "#{... (assert ?fact) ... (retract ?gone)}",
    ];
    for pattern in patterns {
        let text = format!(
            "(deduce (?f :syntax/expansion `(app/seen true)) (?f :syntax/form `(app/x {pattern})))"
        );
        match Rules::read_by(&text, Eval::Engine) {
            Ok(rules) => {
                let bodies: Vec<Vec<u8>> = rules.compiled().map(|rule| rule.encode()).collect();
                let names = |formula: &str| {
                    bodies.iter().any(|body| {
                        body.windows(formula.len())
                            .any(|window| window == formula.as_bytes())
                    })
                };
                println!(
                    "DESIGN formula {pattern}: {} rule(s); collection/apart: {}; \
                     collection/member: {}",
                    bodies.len(),
                    names("collection/apart"),
                    names("collection/member")
                );
            }
            Err(error) => {
                let said: String = error.to_string().chars().take(160).collect();
                println!("DESIGN formula {pattern}: not compiled: {said}");
            }
        }
    }
}

/// What a keyword is as a value, since the design stores a name as the
/// keyword its author wrote: the reader's own answer for a plain keyword
/// and for one with a namespace.
#[test]
fn what_a_keyword_is_as_a_value() -> Result<()> {
    for text in [":name", ":hello/world", ":app/overdue"] {
        let forms = read(text)?;
        let syntax = Syntax::try_from(forms.first().ok_or_else(|| anyhow!("a form"))?)?;
        println!("DESIGN keyword {text}: read as {syntax:?}");
    }
    Ok(())
}

const TWO_BLANK_MEMBERS: &str = r#"(deduce (?f :syntax/expansion `(app/two true))
  (?f :syntax/form `(app/count #{(item ?a) (item ?b)})))"#;
const ONE_BLANK_MEMBER: &str = r#"(deduce (?f :syntax/expansion `(app/two true))
  (?f :syntax/form `(app/count #{(item ?a)})))"#;

/// Two members of a set that come out equal once their variables,
/// written once, are blanks: both are kept, since the pattern asks for
/// two members, and the rule is not the rule that asks for one.
#[test]
fn members_equal_once_blanked_are_both_kept() -> Result<()> {
    assert_ne!(
        report("two-blank-members", TWO_BLANK_MEMBERS)?,
        report("one-blank-member", ONE_BLANK_MEMBER)?
    );
    Ok(())
}

/// A source of numbers for the generator below: the same rules on every
/// run.
struct Dice(u64);

impl Dice {
    fn roll(&mut self, sides: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % sides as u64) as usize
    }

    fn shuffled<T>(&mut self, mut items: Vec<T>) -> Vec<T> {
        for at in (1..items.len()).rev() {
            items.swap(at, self.roll(at + 1));
        }
        items
    }
}

/// A part of a generated pattern or template.
enum Shape {
    Variable(usize),
    Keyword(usize),
    Call(usize, Vec<Shape>),
    Tuple(Vec<Shape>),
    Set(Vec<Shape>, Option<Box<Shape>>),
    /// Entries under keyword keys, an entry whose key is a variable, and
    /// a rest.
    Struct(
        Vec<(usize, Shape)>,
        Option<(usize, Box<Shape>)>,
        Option<Box<Shape>>,
    ),
    /// `... part`, as the last item of a call or a tuple.
    Rest(Box<Shape>),
}

/// How one spelling writes a generated rule: the name of each variable,
/// and whether the parts that have no order are written in another one.
struct Spelling<'a> {
    names: &'a [String],
    shuffle: Option<Dice>,
}

impl Spelling<'_> {
    fn write(&mut self, shape: &Shape) -> String {
        match shape {
            Shape::Variable(at) => format!("?{}", self.names[*at]),
            Shape::Keyword(at) => format!(":k/c{at}"),
            Shape::Call(operator, items) => {
                let items: Vec<String> = items.iter().map(|item| self.write(item)).collect();
                format!("(w{operator} {})", items.join(" "))
            }
            Shape::Tuple(items) => {
                let items: Vec<String> = items.iter().map(|item| self.write(item)).collect();
                format!("[{}]", items.join(" "))
            }
            Shape::Set(members, rest) => {
                let mut members: Vec<String> =
                    members.iter().map(|member| self.write(member)).collect();
                if let Some(rest) = rest {
                    members.push(format!("... {}", self.write(rest)));
                }
                if let Some(dice) = &mut self.shuffle {
                    members = dice.shuffled(members);
                }
                format!("#{{{}}}", members.join(" "))
            }
            Shape::Struct(entries, keyed, rest) => {
                let mut entries: Vec<String> = entries
                    .iter()
                    .map(|(key, value)| format!(":f{key} {}", self.write(value)))
                    .collect();
                if let Some((key, value)) = keyed {
                    entries.push(format!("?{} {}", self.names[*key], self.write(value)));
                }
                if let Some(rest) = rest {
                    entries.push(format!("... {}", self.write(rest)));
                }
                if let Some(dice) = &mut self.shuffle {
                    entries = dice.shuffled(entries);
                }
                format!("{{{}}}", entries.join(" "))
            }
            Shape::Rest(rest) => format!("... {}", self.write(rest)),
        }
    }
}

/// A generated part of a pattern, each variable in it a new one. A set's
/// members are calls of one of two words over a variable, so members
/// alike but for their variables are common. A call and a tuple may end
/// in a rest; a struct may hold an entry whose key is a variable, and a
/// rest.
fn part(dice: &mut Dice, depth: usize, variables: &mut usize) -> Shape {
    let variable = |variables: &mut usize| {
        *variables += 1;
        Shape::Variable(*variables - 1)
    };
    match dice.roll(if depth == 0 { 2 } else { 7 }) {
        0 => variable(variables),
        1 => Shape::Keyword(dice.roll(3)),
        2 | 3 => {
            let mut items: Vec<Shape> = (0..1 + dice.roll(3))
                .map(|_| part(dice, depth - 1, variables))
                .collect();
            if dice.roll(3) == 0 {
                items.push(Shape::Rest(Box::new(variable(variables))));
            }
            if dice.roll(2) == 0 {
                Shape::Call(dice.roll(3), items)
            } else {
                Shape::Tuple(items)
            }
        }
        4 | 5 => {
            let members = (0..1 + dice.roll(4))
                .map(|_| {
                    let mut items = vec![variable(variables)];
                    if dice.roll(3) == 0 {
                        items.push(part(dice, depth - 1, variables));
                    }
                    Shape::Call(dice.roll(2), items)
                })
                .collect();
            let rest = (dice.roll(3) == 0).then(|| Box::new(variable(variables)));
            Shape::Set(members, rest)
        }
        _ => {
            let keys = dice.shuffled(vec![0, 1, 2, 3]);
            let entries = keys
                .into_iter()
                .take(1 + dice.roll(3))
                .map(|key| (key, part(dice, depth - 1, variables)))
                .collect();
            let keyed = (dice.roll(4) == 0).then(|| {
                *variables += 2;
                (*variables - 2, Box::new(Shape::Variable(*variables - 1)))
            });
            let rest = (dice.roll(4) == 0).then(|| Box::new(variable(variables)));
            Shape::Struct(entries, keyed, rest)
        }
    }
}

/// A generated rule: a pattern, and a template that names some of the
/// pattern's variables once each, in places with an order and in sets,
/// and one variable of its own twice. The rules are not kept meaningful
/// (a variable bound under a rest may stand outside one): the property
/// is of the labelling and the spelling.
fn generated(dice: &mut Dice) -> (Shape, Shape, usize) {
    let mut variables = 0;
    let items = (0..1 + dice.roll(3))
        .map(|_| part(dice, 2, &mut variables))
        .collect();
    let pattern = Shape::Call(9, items);
    let named: Vec<usize> = (0..variables).filter(|_| dice.roll(3) != 0).collect();
    let mut named = dice.shuffled(named).into_iter().peekable();
    let mut filled = Vec::new();
    while named.peek().is_some() {
        let group: Vec<Shape> = named
            .by_ref()
            .take(1 + dice.roll(3))
            .map(Shape::Variable)
            .collect();
        filled.push(match dice.roll(3) {
            0 => Shape::Set(group, None),
            1 => Shape::Tuple(group),
            _ => Shape::Call(dice.roll(3), group),
        });
    }
    let own = variables;
    filled.push(Shape::Call(
        7,
        vec![Shape::Variable(own), Shape::Variable(own)],
    ));
    (pattern, Shape::Call(8, filled), variables + 1)
}

/// The property the canonical spelling has to have, over generated
/// rules: a rule written with other names for its variables, and with
/// its sets' members and its structs' entries in another order, is the
/// same body byte for byte.
#[test]
fn generated_rules_in_two_spellings_are_one_body() -> Result<()> {
    const RULES: usize = 400;
    let mut dice = Dice(0x9E37_79B9_7F4A_7C15);
    let (mut searched, mut most, mut refused, mut distinct) = (0, 0, 0, BTreeSet::new());
    let mut rests = 0;
    for at in 0..RULES {
        let (pattern, template, variables) = generated(&mut dice);
        let plain: Vec<String> = (0..variables).map(|name| format!("v{name}")).collect();
        let other: Vec<String> = dice
            .shuffled((0..variables).collect::<Vec<_>>())
            .into_iter()
            .map(|name| format!("n{name}"))
            .collect();
        let mut texts = Vec::new();
        for (names, shuffle) in [(&plain, None), (&other, Some(Dice(at as u64 + 1)))] {
            let mut spelling = Spelling { names, shuffle };
            texts.push(format!(
                "(deduce (?{form} :syntax/expansion `{}) (?{form} :syntax/form `{}))",
                spelling.write(&template),
                spelling.write(&pattern),
                form = if names == &plain { "f" } else { "form" },
            ));
        }
        if at < 3 {
            println!("DESIGN generated example: {}", texts[1]);
        }
        rests += texts[0].matches("...").count();
        let one = labelled(&texts[0])?;
        let two = labelled(&texts[1])?;
        assert_eq!(
            one.body, two.body,
            "two spellings of one rule:\n{}\n{}",
            texts[0], texts[1]
        );
        match one.body {
            Some(body) => {
                distinct.insert(body);
            }
            None => refused += 1,
        }
        if one.spelled > 0 {
            searched += 1;
        }
        most = most.max(one.spelled).max(two.spelled);
    }
    println!(
        "DESIGN generated: {RULES} rules, each in two spellings (other names, sets and structs in \
         another order): every pair one body; {} bodies in all; {rests} rests among them; \
         {searched} needed a search, the most bodies spelled for one {most}; {refused} refused by \
         the labelling",
        distinct.len()
    );
    Ok(())
}

/// What a compiled rule's body is when its conclusion holds the value
/// of the expansion alone, without the name of the rule beside it: the
/// body as the lowering gives it, with `{rule: NAME, is: VALUE}` in the
/// conclusion replaced by `VALUE`.
fn without_its_name(body: &[u8]) -> Result<Vec<u8>> {
    let mut ipld: Ipld = serde_ipld_dagcbor::from_slice(body)?;
    let Ipld::Map(envelope) = &mut ipld else {
        bail!("a body that is not a map");
    };
    let Some(Ipld::Map(rule)) = envelope.get_mut("rule") else {
        bail!("a body with no rule");
    };
    let Some(Ipld::List(conclusions)) = rule.get_mut("deduce") else {
        bail!("a rule that deduces nothing");
    };
    for conclusion in conclusions {
        let Ipld::Map(conclusion) = conclusion else {
            bail!("a conclusion that is not a map");
        };
        // A rule that concludes a relation of the author's own, which a
        // rule about syntax then reads, holds no name: it is left as it
        // is.
        let named = conclusion
            .get("is")
            .and_then(|wrapped| held(wrapped, "match").ok())
            .and_then(|pattern| held(pattern, "map").ok());
        let Some(Ipld::List(entries)) = named else {
            continue;
        };
        let mut value = None;
        let mut rule = false;
        for entry in entries {
            let Ipld::List(pair) = entry else {
                bail!("an entry that is not a pair");
            };
            match held(&pair[0], "text:")? {
                Ipld::String(key) if key == "is" => value = Some(pair[1].clone()),
                Ipld::String(key) if key == "rule" => rule = true,
                _ => {}
            }
        }
        let (Some(value), true, 2) = (value, rule, entries.len()) else {
            continue;
        };
        // A pattern in a term's place is under `match`; a variable or a
        // constant stands there bare.
        let bare = matches!(&value, Ipld::Map(map) if map.len() == 1
            && map.keys().all(|key| key == "?" || key.ends_with(':')));
        let value = if bare {
            value
        } else {
            Ipld::Map(BTreeMap::from([("match".to_string(), value)]))
        };
        conclusion.insert("is".to_string(), value);
    }
    Ok(serde_ipld_dagcbor::to_vec(&ipld)?)
}

/// A compiled rule with its name taken out of its conclusion.
struct Nameless {
    /// The entity the engine gives it.
    entity: String,
    /// The bytes of the body the lowering wrote, with the name.
    with: usize,
    /// Its canonical body.
    body: Vec<u8>,
    /// Whether the body as rewritten was already the canonical one.
    canonical: bool,
}

/// His decision of 2026-12-24: a rule is told from another by its
/// entity, never by its name, and a name is outside what identifies a
/// definition. So a stored rule about syntax cannot hold its name in
/// what it concludes, as the lowering writes it today. This measures
/// the body without it: whether the engine reads it, its bytes, and
/// whether one rule under two names, or under none, is then one entity.
#[test]
fn what_a_stored_rule_is_without_its_name_in_the_conclusion() -> Result<()> {
    let stripped = |text: &str| -> Result<Vec<Nameless>> {
        let rules = Rules::read_by(&format!("{PORT_CLAIMS}\n{text}"), Eval::Engine)
            .map_err(|error| anyhow!("{error}"))?;
        rules
            .compiled()
            .map(|rule| {
                let body = rule.encode();
                let bare = without_its_name(&body)?;
                let read = DeductiveRule::decode(&bare).map_err(|error| anyhow!("{error}"))?;
                let again = read.encode();
                let stored = DeductiveRule::decode(&again).map_err(|error| anyhow!("{error}"))?;
                assert!(
                    stored.stored_as(&read.this()),
                    "a body is stored as its entity"
                );
                assert_eq!(stored.encode(), again, "a body decoded encodes to itself");
                Ok(Nameless {
                    entity: read.this().to_string(),
                    with: body.len(),
                    canonical: again == bare,
                    body: again,
                })
            })
            .collect()
    };
    for (label, text) in [
        ("a", SMALLEST),
        ("b", EACH),
        ("b-induce", INDUCE),
        ("c", PAIRS),
    ] {
        for (index, rule) in stripped(text)?.into_iter().enumerate() {
            let Nameless {
                entity,
                with,
                body,
                canonical,
            } = rule;
            println!(
                "DESIGN nameless {label}: {with} bytes with the name in the conclusion, {} \
                 without; the engine reads it; as rewritten, before the engine names its \
                 variables again, it is already the canonical bytes: {canonical}; entity {entity}",
                body.len()
            );
            println!(
                "VECTOR nameless-{label} {entity} {} {}",
                body.len(),
                body.iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect::<String>()
            );
            if label == "a" && index == 0 {
                let ipld: Ipld = serde_ipld_dagcbor::from_slice(&body)?;
                let mut said = String::new();
                shown(&ipld, &mut said);
                println!("DESIGN nameless a body: {said}");
            }
        }
    }
    let entities = |text: &str| -> Result<BTreeSet<String>> {
        Ok(stripped(text)?
            .into_iter()
            .map(|rule| rule.entity)
            .collect())
    };
    let named = entities(SMALLEST)?;
    let other = entities(&SMALLEST.replace(":name :app/overdue", ":name :app/late"))?;
    let unnamed = entities(SMALLEST_UNNAMED)?;
    let respelled = entities(SMALLEST_RENAMED)?;
    println!(
        "DESIGN nameless a: under another name the same entity: {}; with no name the same \
         entity: {}; respelled the same entity: {}",
        named == other,
        named == unnamed,
        named == respelled
    );
    assert_eq!(named, other, "a name is no part of the body");
    assert_eq!(named, unnamed, "nor is having one");
    assert_eq!(named, respelled, "nor are the names of variables");
    Ok(())
}

/// A part of a decoded body, by its key.
fn held<'a>(ipld: &'a Ipld, key: &str) -> Result<&'a Ipld> {
    match ipld {
        Ipld::Map(map) => map
            .get(key)
            .ok_or_else(|| anyhow!("no `{key}` in a body's map")),
        _ => bail!("not a map where `{key}` was looked for"),
    }
}

/// The form a stored node says, in the notation: variables by the
/// number of their stored names, since no map is read.
fn said(node: &Ipld) -> Result<String> {
    let Ipld::Map(map) = node else {
        bail!("a node that is not a map");
    };
    let list = |items: &Ipld| -> Result<Vec<String>> {
        match items {
            Ipld::List(items) => items.iter().map(said).collect(),
            _ => bail!("not a list"),
        }
    };
    if let Some(variable) = map.get("?") {
        return Ok(match held(variable, "name") {
            Ok(Ipld::String(name)) => format!("?v{}", name.trim_start_matches('~')),
            _ => "_".to_string(),
        });
    }
    if let Some(Ipld::String(word)) = map.get("word") {
        return Ok(word.clone());
    }
    if let Some(operator) = map.get("apply") {
        let mut parts = vec![said(operator)?];
        if let Some(items) = map.get("items") {
            parts.extend(list(items)?);
        }
        if let Some(Ipld::Map(terms)) = map.get("terms") {
            let terms: Vec<String> = terms
                .iter()
                .map(|(key, term)| Ok(format!(":{key} {}", said(term)?)))
                .collect::<Result<_>>()?;
            parts.push(format!("{{{}}}", terms.join(" ")));
        }
        return Ok(format!("({})", parts.join(" ")));
    }
    if let Some(items) = map.get("tuple") {
        return Ok(format!("[{}]", list(items)?.join(" ")));
    }
    if let Some(members) = map.get("set") {
        return Ok(format!("#{{{}}}", list(members)?.join(" ")));
    }
    if let Some(Ipld::List(entries)) = map.get("struct") {
        let mut parts = Vec::new();
        for entry in entries {
            let Ipld::List(pair) = entry else {
                bail!("a struct's entry that is not a pair");
            };
            let key = match &pair[0] {
                Ipld::Map(key) => match key.get("word") {
                    Some(Ipld::String(word)) => format!(":{word}"),
                    _ => said(&pair[0])?,
                },
                _ => bail!("a struct's key that is not a node"),
            };
            parts.push(format!("{key} {}", said(&pair[1])?));
        }
        if let Some(rest) = map.get("...") {
            parts.push(format!("... {}", said(rest)?));
        }
        return Ok(format!("{{{}}}", parts.join(" ")));
    }
    if let Some(rest) = map.get("...") {
        return Ok(format!("... {}", said(rest)?));
    }
    if let Some(Ipld::String(entity)) = map.get("entity:") {
        return Ok(format!(":{}", entity.trim_end_matches(':')));
    }
    if let Some(Ipld::Bool(flag)) = map.get("boolean:") {
        return Ok(flag.to_string());
    }
    bail!("a node this printer does not know: {node:?}")
}

/// The rule a proposed body says, printed from the body alone: one
/// conclusion and one premise, each over a form pattern.
fn printed(body: &[u8]) -> Result<String> {
    let ipld: Ipld = serde_ipld_dagcbor::from_slice(body)?;
    let rule = held(&ipld, "rule")?;
    let (Ipld::List(writes), Ipld::List(premises)) = (held(rule, "deduce")?, held(rule, "when")?)
    else {
        bail!("a body whose writes or premises are not lists");
    };
    let ([write], [premise]) = (writes.as_slice(), premises.as_slice()) else {
        bail!("this printer reads one conclusion and one premise");
    };
    let form = |holder: &Ipld| said(held(held(held(holder, "is")?, "match")?, "form")?);
    let (Ipld::String(concluded), Ipld::String(read)) = (
        held(held(write, "attribute")?, "the")?,
        held(held(held(premise, "assert")?, "the")?, "symbol:")?,
    ) else {
        bail!("a relation that is not text");
    };
    let within = held(premise, "where")?;
    Ok(format!(
        "(deduce ({} :{concluded} `{}) ({} :{read} `{}))",
        said(held(write, "of")?)?,
        form(write)?,
        said(held(within, "of")?)?,
        form(within)?
    ))
}

/// What the rules `text` writes make of `form`, printed.
async fn made(text: &str, form: &str) -> Result<Vec<String>> {
    let (operator, _profile) = test_session_with_peer().await;
    let rules = Rules::read(text).map_err(|error| anyhow!("{error}"))?;
    let forms = read(form)?;
    let form = Syntax::try_from(forms.first().ok_or_else(|| anyhow!("a form"))?)?;
    let mut expanded = rules
        .expand(&[form], &operator)
        .await
        .map_err(|error| anyhow!("{error}"))?;
    let expanded = expanded.remove(0).map_err(|error| anyhow!("{error}"))?;
    Ok(expanded.forms.iter().map(Syntax::to_string).collect())
}

/// A rule read back from its proposed body alone, with no map and no
/// text: stored again it is the same body, and the driver that exists
/// expands a form with it as it does with the rule as written.
#[tokio::test]
async fn a_rule_read_back_from_its_body_expands_alike() -> Result<()> {
    for (label, text, form) in [
        ("a", SMALLEST, "(app/overdue :thing/one)"),
        (
            "b",
            EACH,
            "(app/assert-each #{(?t :todo/done true)} (?t :todo/text ?x))",
        ),
        (
            "c",
            PAIRS,
            "(app/assert-each #{(?t :todo/done true)} :name :app/x (?t :todo/text ?x))",
        ),
    ] {
        let body = labelled(text)?
            .body
            .ok_or_else(|| anyhow!("{label}: the labelling refused the rule"))?;
        let back = printed(&body)?;
        let again = labelled(&back)?.body;
        assert_eq!(
            again.as_deref(),
            Some(body.as_slice()),
            "{label}: read back and stored again"
        );
        let written = made(text, form).await?;
        let read_back = made(&back, form).await?;
        assert_eq!(written, read_back, "{label}: {form}");
        println!("DESIGN read back {label}: {back}");
        println!(
            "DESIGN read back {label}: stored again it is the same {} bytes; it expands {form} to {written:?}, as the rule as written does",
            body.len()
        );
    }
    Ok(())
}

/// The first step of the design's build, as a prototype outside the
/// engine: a rule about syntax written on one replica is stored as its
/// proposed body with an index fact for its word, pushed, and found by
/// that word on a second replica that held no block, which reads the
/// body back and compiles a form with it.
///
/// What it does not do: the facts are under `design.` names, since a
/// test cannot write under `dialog.`; the entity is not the body's
/// reference, which is not built; and the reader checks the index fact
/// against the body by its word, not the body against its entity.
#[cfg(feature = "integration-tests")]
mod support {
    pub mod s3;
}

#[cfg(feature = "integration-tests")]
mod synced {
    use super::*;
    use base58::ToBase58 as _;
    use dialog_corpus::selector::Constrained;
    use dialog_corpus::{Entity, Relation, Statement, Update};
    use dialog_remote_s3::helpers::S3Address;
    use dialog_repository::helpers::Counting;
    use dialog_repository::{Branch, Download};

    const SOURCE: &str = "design.rule/source";
    const TAKES: &str = "design.rule/takes";

    struct Stored(&'static str, Entity, Value);

    impl Statement for Stored {
        fn assert(self, update: &mut impl Update) {
            let the: Relation = self.0.parse().expect("an attribute");
            update.associate(the, self.1, self.2, Cardinality::Many);
        }

        fn retract(self, update: &mut impl Update) {
            let the: Relation = self.0.parse().expect("an attribute");
            update.dissociate(the, self.1, self.2);
        }
    }

    fn entity(text: &str) -> Entity {
        text.parse().expect("an entity")
    }

    type Env = Counting<
        dialog_peer::Peer<dialog_storage::provider::storage::VolatileSpace, dialog_peer::Session>,
    >;

    async fn select(
        branch: &Branch,
        env: &Env,
        selector: Selector<Constrained>,
    ) -> Result<Vec<Fact>> {
        Ok(branch
            .claims()
            .select(selector)
            .to_owned()
            .perform(env)
            .await?
            .try_collect()
            .await?)
    }

    /// The word a proposed body's premise takes: the operator of its
    /// form pattern.
    fn word_of(body: &[u8]) -> Result<String> {
        let ipld: Ipld = serde_ipld_dagcbor::from_slice(body)?;
        let Ipld::List(premises) = held(held(&ipld, "rule")?, "when")? else {
            bail!("premises that are not a list");
        };
        let form = held(
            held(held(held(&premises[0], "where")?, "is")?, "match")?,
            "form",
        )?;
        match held(held(form, "apply")?, "word")? {
            Ipld::String(word) => Ok(word.clone()),
            _ => bail!("an operator that is not a word"),
        }
    }

    /// The word an ordinary rule that a rule about syntax compiles to
    /// takes: the text its premise over the form's operator holds, read
    /// from the body.
    fn word_taken(body: &[u8]) -> Option<String> {
        let ipld: Ipld = serde_ipld_dagcbor::from_slice(body).ok()?;
        let Ipld::List(premises) = held(held(&ipld, "rule").ok()?, "when").ok()? else {
            return None;
        };
        premises.iter().find_map(|premise| {
            let the = held(held(held(premise, "assert").ok()?, "the").ok()?, "symbol:").ok()?;
            if !matches!(the, Ipld::String(the) if the == "syntax.form/operator") {
                return None;
            }
            match held(held(held(premise, "where").ok()?, "is").ok()?, "text:").ok()? {
                Ipld::String(word) => Some(word.clone()),
                _ => None,
            }
        })
    }

    /// The same path with what the revised design stores: the ordinary
    /// rule a rule about syntax compiles to, in the engine's body of
    /// today, under the entity the engine gives it. One replica stores
    /// the rules that (a), (b) and (c) compile to, each with an index
    /// fact for its word, and two index facts no body bears out. A
    /// second, holding no block, finds the rule of `app/overdue`, reads
    /// its body, decodes it with the engine's decoder and checks it
    /// against its entity with the engine's own check.
    ///
    /// The facts are under `design.` names, and the second replica does
    /// not compile a form with the rule: the driver has no entry that
    /// takes a rule already compiled. It evaluates exactly such rules
    /// when it reads them from text (`Rules::compiled`).
    #[dialog_common::test]
    async fn it_syncs_the_ordinary_rule_a_rule_about_syntax_compiles_to(
        s3: S3Address,
    ) -> Result<()> {
        let (writer, here, subject) = support::s3::joined(&s3, None).await?;
        let mut transaction = here.transaction();
        let mut written = BTreeMap::new();
        for text in [SMALLEST, EACH, PAIRS] {
            let rules = Rules::read_by(&format!("{PORT_CLAIMS}\n{text}"), Eval::Engine)
                .map_err(|error| anyhow!("{error}"))?;
            for rule in rules.compiled() {
                let word = word_taken(&rule.encode())
                    .ok_or_else(|| anyhow!("a rule that takes no word"))?;
                let this = rule.this();
                transaction = transaction
                    .assert(Stored(SOURCE, this.clone(), Value::Bytes(rule.encode())))
                    .assert(Stored(
                        TAKES,
                        this.clone(),
                        Value::Entity(entity(&format!("word:{word}"))),
                    ));
                written.insert(this.to_string(), (word, rule.encode()));
            }
        }
        let other = written
            .iter()
            .find(|(_, (word, _))| word != "app/overdue")
            .map(|(this, _)| this.clone())
            .ok_or_else(|| anyhow!("no rule of another word"))?;
        transaction = transaction
            .assert(Stored(
                TAKES,
                entity(&format!("rule:{}", [9u8; 32].to_base58())),
                Value::Entity(entity("word:app/overdue")),
            ))
            .assert(Stored(
                TAKES,
                entity(&other),
                Value::Entity(entity("word:app/overdue")),
            ));
        transaction.commit().publish().perform(&writer).await?;
        here.push().perform(&writer).await?;

        let (peer, branch, _) = support::s3::joined(&s3, Some(subject)).await?;
        branch.pull(Download::MinimalRanges).perform(&peer).await?;
        let env = Counting::new(peer);
        let the = |name: &str| -> Relation { name.parse().expect("an attribute") };
        let indexed = select(
            &branch,
            &env,
            Selector::new()
                .the(the(TAKES))
                .is(Value::Entity(entity("word:app/overdue"))),
        )
        .await?;
        let (mut rules, mut set_aside) = (Vec::new(), 0);
        for fact in &indexed {
            let bodies = select(
                &branch,
                &env,
                Selector::new().the(the(SOURCE)).of(fact.of.clone()),
            )
            .await?;
            // The rule of an entity is a body under it that decodes and
            // whose identity is the entity; it is in force for the word
            // where it takes the word.
            let rule = bodies.iter().find_map(|body| match &body.is {
                Value::Bytes(bytes) => DeductiveRule::decode(bytes)
                    .ok()
                    .filter(|rule| rule.stored_as(&fact.of))
                    .filter(|_| word_taken(bytes).as_deref() == Some("app/overdue"))
                    .map(|rule| (rule, bytes.clone())),
                _ => None,
            });
            match rule {
                Some(rule) => rules.push((fact.of.to_string(), rule)),
                None => set_aside += 1,
            }
        }
        let fetched = env.count("hydrate::Hydrate");
        assert_eq!((rules.len(), set_aside), (1, 2));
        let (this, (rule, bytes)) = &rules[0];
        let (_, stored) = &written[this];
        assert_eq!(bytes, stored, "the body read is the body written");
        assert_eq!(&rule.encode(), stored, "and the rule read encodes to it");
        println!(
            "DESIGN synced as compiled: {} ordinary rules, which (a), (b) and (c) compile to, stored \
             on one replica under the entities the engine gives them, with an index fact each; a \
             second replica that held no block found {} index facts for `app/overdue`, set aside \
             {set_aside} that no body bears out, and read 1 body of {} bytes in {fetched} requests; \
             the engine decodes it, its identity is its entity {this}, and it encodes again to the \
             same bytes",
            written.len(),
            indexed.len(),
            bytes.len()
        );
        Ok(())
    }

    #[dialog_common::test]
    async fn it_syncs_a_rule_about_syntax_and_compiles_with_it(s3: S3Address) -> Result<()> {
        let (writer, here, subject) = support::s3::joined(&s3, None).await?;
        let mut transaction = here.transaction();
        let mut stored = 0;
        for (at, text) in [SMALLEST, EACH, PAIRS, OWN].into_iter().enumerate() {
            let body = labelled(text)?
                .body
                .ok_or_else(|| anyhow!("the labelling refused a rule"))?;
            let this = entity(&format!("rule:{}", [at as u8 + 1; 32].to_base58()));
            let word = entity(&format!("word:{}", word_of(&body)?));
            transaction = transaction
                .assert(Stored(SOURCE, this.clone(), Value::Bytes(body)))
                .assert(Stored(TAKES, this, Value::Entity(word)));
            stored += 1;
        }
        // An index fact a peer could write: the word of rule (a) on an
        // entity that holds no body, and on one whose body takes
        // another word.
        transaction = transaction
            .assert(Stored(
                TAKES,
                entity(&format!("rule:{}", [9u8; 32].to_base58())),
                Value::Entity(entity("word:app/overdue")),
            ))
            .assert(Stored(
                TAKES,
                entity(&format!("rule:{}", [4u8; 32].to_base58())),
                Value::Entity(entity("word:app/overdue")),
            ));
        transaction.commit().publish().perform(&writer).await?;
        here.push().perform(&writer).await?;

        let (peer, branch, _) = support::s3::joined(&s3, Some(subject)).await?;
        branch.pull(Download::MinimalRanges).perform(&peer).await?;
        let env = Counting::new(peer);
        let the = |name: &str| -> Relation { name.parse().expect("an attribute") };
        let indexed = select(
            &branch,
            &env,
            Selector::new()
                .the(the(TAKES))
                .is(Value::Entity(entity("word:app/overdue"))),
        )
        .await?;
        let (mut rules, mut set_aside) = (Vec::new(), 0);
        for fact in &indexed {
            let bodies = select(
                &branch,
                &env,
                Selector::new().the(the(SOURCE)).of(fact.of.clone()),
            )
            .await?;
            let borne_out = bodies.iter().find_map(|body| match &body.is {
                Value::Bytes(bytes) if word_of(bytes).ok().as_deref() == Some("app/overdue") => {
                    Some(bytes.clone())
                }
                _ => None,
            });
            match borne_out {
                Some(body) => rules.push(printed(&body)?),
                None => set_aside += 1,
            }
        }
        let fetched = env.count("hydrate::Hydrate");
        assert_eq!(
            (rules.len(), set_aside),
            (1, 2),
            "one rule of the word, and two index facts no body bears out"
        );
        let compiled = made(&rules.join("\n"), "(app/overdue :thing/one)").await?;
        assert_eq!(compiled, ["(:thing/one :todo/overdue true)"]);
        println!(
            "DESIGN synced: {stored} rules about syntax stored on one replica as their proposed \
             bodies with an index fact each; a second replica that held no block found {} index \
             facts for `app/overdue`, set aside {set_aside} that no body bears out, read 1 body \
             back in {fetched} requests and compiled (app/overdue :thing/one) to {compiled:?}",
            indexed.len()
        );
        Ok(())
    }
}

/// The part of a load this design adds on the path that matches before
/// the engine: taking the proposed body apart as dag-cbor, beside
/// reading the same rule's text. It is a floor: building the engine's
/// rule from the data is not built, so it is not in the time.
#[test]
fn what_decoding_a_proposed_body_costs() -> Result<()> {
    const ROUNDS: u32 = 2000;
    for (label, text) in [
        ("a", SMALLEST),
        ("b", EACH),
        ("b-induce", INDUCE),
        ("c", PAIRS),
    ] {
        let body = labelled(text)?
            .body
            .ok_or_else(|| anyhow!("{label}: the labelling refused the rule"))?;
        let started = Instant::now();
        for _ in 0..ROUNDS {
            let _: Ipld = serde_ipld_dagcbor::from_slice(&body)?;
        }
        let decoded = started.elapsed() / ROUNDS;
        let started = Instant::now();
        for _ in 0..ROUNDS {
            rule(text)?;
        }
        let read = started.elapsed() / ROUNDS;
        println!(
            "DESIGN decode {label}: the proposed body, {} bytes of dag-cbor, into data {decoded:?}; \
             reading the rule's text into its nodes {read:?}",
            body.len()
        );
    }
    Ok(())
}

/// What a reader makes of a body that is not spelled as this release
/// spells it: the ordinary rule's body with its variable named `x0`
/// where the canonical spelling has `~0`, as a peer could store it under
/// the rule's entity. Reported, not asserted: the document says which.
#[test]
fn a_body_spelled_otherwise() -> Result<()> {
    const CLAIMS: &str = r#"
(claim (:todo/text text) :xyz.todo/text)
(claim (:todo/loud text) :xyz.todo.loud/text)
(deduce (?t :todo/loud ?x) (?t :todo/text ?x))
"#;
    let mut analyzer = Analyzer::new()?;
    let checked = check(&mut analyzer, CLAIMS);
    for step in checked.steps() {
        let Step::Deduce(rule) = step else { continue };
        let body = rule.encode();
        let canonical = b"~0";
        let mut respelled = body.clone();
        let mut swapped = 0;
        for at in 0..respelled.len() - 1 {
            if &respelled[at..at + 2] == canonical {
                respelled[at..at + 2].copy_from_slice(b"x0");
                swapped += 1;
            }
        }
        match DeductiveRule::decode(&respelled) {
            Ok(read) => println!(
                "DESIGN respelled body ({swapped} names changed, {} bytes): decodes; its identity is the entity it is stored under: {}; it encodes again to the canonical bytes: {}",
                respelled.len(),
                read.stored_as(&rule.this()),
                read.encode() == body
            ),
            Err(error) => println!(
                "DESIGN respelled body ({swapped} names changed): refused when decoded: {error}"
            ),
        }
    }
    Ok(())
}
