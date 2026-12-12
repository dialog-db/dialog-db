//! A query whose answer is markup, laid out in layers: which conditions
//! each element of its template takes, and what tells the element's
//! instances apart.
//!
//! The query's required conditions are the root's layer, and its
//! instances are told apart by the query's entity, or stand once for a
//! query of no entity. A query it collects into its markup,
//! `(todo/chip ?t is: (distinct ?chips))` put where `?chips` stands, is
//! that query's template put in its place, its variables named apart, and
//! its required conditions a layer of their own under the element it
//! stands in. Its instances are told apart by its head: the terms of the
//! head that the call leaves free, an entry's key first, so they stand in
//! the order of the keys. A read collected and counted, `(count ?open)`,
//! is a layer under the element that shows the count, whose instances are
//! counted and never shown. A query no document defines, named under a
//! declared concept, stands as its source: the concept applied to the
//! entity with its fields.
//!
//! A query it calls without `distinct`, `(todo/list app:main is: ?list)`
//! with `?list` in its markup, is placed as a collected one is: its
//! template where `?list` stands, its own layers under it. The call
//! narrows nothing: the outer element stands while the callee has no
//! answer, which draws nothing in its place. A call whose answer the
//! markup does not hold only filters, and is not built yet. A query
//! whose head names a constant entity, `(todo/page app:main is: ?h)`,
//! is told apart by that entity, given to the plan as [`Plan::given`].
//!
//! A field read under cardinality many repeats what holds it: the
//! outermost places of its layer that hold the variable, in their text,
//! an attribute or an event, each one instance per value.
//! `[:li ?title [:span ?name]]` with two authors is one `li` with two
//! `span`s; `[:li {:data-for ?name} …]` is two `li`s. A field whose
//! cardinality is not written is read as many, as the engine reads it.
//! An optional field repeats what holds it the same way, as a field of
//! no value or one: `[:li ?n [:i ?tag]]` draws the `i` where the tag has
//! a value and leaves it out where it has none, and `[:li {:title ?tag}
//! …]` leaves out the `li`, not its attribute alone.
//!
//! A layer whose conditions do not bind a key of an element above it
//! takes the conditions of that element's layer too, so that each of its
//! rows is under one instance: the whole of a read collected with `_` for
//! the entity is collected under every instance.
//!
//! What tells one answer from another is the head: the to-do renamed is
//! the same `li`, its text set. That is a hypothesis, recorded in
//! design-queries.md.

use std::collections::{BTreeMap, BTreeSet};

use dialog_corpus::Value;
use dialog_query::ConceptConclusion;

use crate::Error;
use crate::compile::{Query, Step, compile};
use crate::select::{COLLECT, COUNT, Folded, ROW, SELECTED, Selection};
use crate::syntax::{Parameters, Signature, Syntax};
use crate::view::policy::{Policies, UI, display_of};
use crate::view::{Attribute, Element, Input, Node, Piece};

/// What stands at a place in the template.
#[derive(Clone, Debug, PartialEq)]
pub enum Placed {
    /// An element, by its tag.
    Element(String),
    /// The instances of a read that are counted, never shown: the count
    /// is this variable, shown by the place's parent.
    Count(String),
}

/// A place in the template that has instances.
#[derive(Clone, Debug, PartialEq)]
pub struct Place {
    /// Where it is: the index of each child taken from the template's
    /// root down to it. The root's is empty. A counted place has a last
    /// index past its parent's children, and so no slot.
    pub path: Vec<usize>,
    /// The place it stands in, by its index in [`Plan::elements`].
    pub parent: Option<usize>,
    /// What stands there.
    pub placed: Placed,
    /// The variables it holds directly: in its attributes, its text
    /// children, its events' terms.
    pub holds: Vec<String>,
    /// The variables bound at it: by the layers above it and its own.
    pub bound: Vec<String>,
    /// What tells its instances apart under one instance of its parent.
    pub key: Vec<String>,
    /// The layer its instances come from, by its index in
    /// [`Plan::layers`].
    pub layer: usize,
}

/// Why a condition is in a layer.
#[derive(Clone, Debug, PartialEq)]
pub enum Why {
    /// It is a required condition of the query whose markup the element
    /// is.
    Required,
    /// It is the read a query collects and counts.
    Counted,
    /// It is a condition of a layer above, taken so that a row binds the
    /// key of an element above.
    Joined,
}

/// A condition of a layer, as a primitive premise, and why it is there.
#[derive(Clone, Debug, PartialEq)]
pub struct Condition {
    /// The premise. `(unless …)` stands as it does in a rule.
    pub premise: Syntax,
    /// Why the layer holds it.
    pub why: Why,
}

/// The conditions a place takes, and the row its query gives.
#[derive(Clone, Debug, PartialEq)]
pub struct Layer {
    /// The place that takes them, by its index in [`Plan::elements`].
    pub element: usize,
    /// Its conditions.
    pub conditions: Vec<Condition>,
    /// The variables a row of its query binds: the keys of the elements
    /// above it, then its own variables that it or an element below it
    /// holds or is told apart by.
    pub row: Vec<String>,
}

/// A count a place shows: the instances of a counted place under it.
#[derive(Clone, Debug, PartialEq)]
pub struct Count {
    /// The variable the count is.
    pub variable: String,
    /// The variable of the whole it counts, a read collected.
    pub whole: String,
    /// The place that shows it.
    pub host: usize,
    /// The counted place.
    pub place: usize,
}

/// A query whose answer is markup, laid out in layers: what a back end
/// that maintains it walks.
#[derive(Clone, Debug, PartialEq)]
pub struct Plan {
    /// The query, by its name.
    #[cfg(feature = "inspect")]
    pub name: String,
    #[cfg(not(feature = "inspect"))]
    pub(crate) name: String,
    /// The variable of the entity it answers of; empty for a query of no
    /// entity, which stands once.
    #[cfg(feature = "inspect")]
    pub entity: String,
    #[cfg(not(feature = "inspect"))]
    pub(crate) entity: String,
    /// The template, every query collected into it put in its place.
    #[cfg(feature = "inspect")]
    pub template: Node,
    #[cfg(not(feature = "inspect"))]
    pub(crate) template: Node,
    /// The places, the root first, each after its parent; counted
    /// places last.
    #[cfg(feature = "inspect")]
    pub elements: Vec<Place>,
    #[cfg(not(feature = "inspect"))]
    pub(crate) elements: Vec<Place>,
    /// The layers. The root's is first.
    #[cfg(feature = "inspect")]
    pub layers: Vec<Layer>,
    #[cfg(not(feature = "inspect"))]
    pub(crate) layers: Vec<Layer>,
    /// The counts shown.
    #[cfg(feature = "inspect")]
    pub counts: Vec<Count>,
    #[cfg(not(feature = "inspect"))]
    pub(crate) counts: Vec<Count>,
    /// The entity the question names, where it names one by its value:
    /// `(select (todo/row todo:1 is: ?row))`.
    pub given: Option<Value>,
    /// The displays its templates were read under, each by its
    /// renderer's policy: a renderer draws a plan read under its own
    /// alone.
    pub displays: BTreeSet<String>,
    /// The conditions of the query asked and the reads it counts in its
    /// own markup, as a selection is compiled from them: what
    /// [`Plan::folds`] lowers to the folds Dialog-DB keeps the counts by.
    /// `None` where it counts nothing so.
    #[cfg(feature = "inspect")]
    pub folding: Option<Syntax>,
    #[cfg(not(feature = "inspect"))]
    pub(crate) folding: Option<Syntax>,
}

/// A count a view shows that Dialog-DB keeps, by a fold: each folded row
/// is an instance of the count's host, named by the terms it groups by,
/// and how many the count is there.
#[derive(Clone, Debug)]
pub struct FoldedCount {
    /// The count, by its index in [`Plan::counts`].
    pub count: usize,
    /// The fold, with the rules its queries read.
    pub folded: Folded,
    /// The terms it groups by, the keys of the host's instances.
    pub shared: Vec<String>,
    /// The field of a folded row that holds the count.
    pub field: String,
}

/// The relation a layer's rows are reported in.
const LAYER: &str = crate::syntax::namespaced!("view.layer");

/// The field a layer's row is reported under, as one record.
const ROW_FIELD: &str = "row";

/// A premise, with what it holds and what it binds.
struct Info {
    vars: BTreeSet<String>,
    binds: BTreeSet<String>,
}

fn info(premise: &Syntax) -> Info {
    let mut vars = Vec::new();
    premise.variables(&mut vars);
    let vars: BTreeSet<String> = vars.into_iter().collect();
    // A negation binds nothing. A formula binds what it gives, `is:`; a
    // check gives nothing. A read binds every variable it holds.
    let binds = if premise.applies() == Some("unless") {
        BTreeSet::new()
    } else if premise.is_formula() {
        let mut given = Vec::new();
        if let Some(is) = premise
            .operand()
            .and_then(|operand| operand.terms.get("is"))
        {
            is.variables(&mut given);
        }
        given.into_iter().collect()
    } else {
        vars.clone()
    };
    Info { vars, binds }
}

fn add(name: &str, into: &mut Vec<String>) {
    if !into.iter().any(|known| known == name) {
        into.push(name.to_string());
    }
}

/// The variables an element holds directly.
fn element_holds(element: &Element) -> Vec<String> {
    let mut holds = Vec::new();
    for (_, attribute) in &element.attributes {
        match attribute {
            Attribute::Variable(name) => add(name, &mut holds),
            Attribute::Parts(parts) => {
                for piece in parts {
                    if let Piece::Variable(name) = piece {
                        add(name, &mut holds);
                    }
                }
            }
            _ => {}
        }
    }
    for event in &element.events {
        for (_, input) in &event.fields {
            if let Input::Variable(name) = input {
                add(name, &mut holds);
            }
        }
    }
    for child in &element.children {
        if let Node::Variable(name) = child {
            add(name, &mut holds);
        }
    }
    holds
}

/// Whether `ancestor` is `element` or stands above it.
fn above(elements: &[Place], ancestor: usize, element: usize) -> bool {
    let mut at = Some(element);
    while let Some(index) = at {
        if index == ancestor {
            return true;
        }
        at = elements[index].parent;
    }
    false
}

fn malformed(tree: &Syntax) -> Error {
    Error::Refused(format!("{tree} is not a query as analysis gives one"))
}

fn items(tree: &Syntax) -> &[Syntax] {
    tree.operand().map_or(&[], |operand| &operand.items)
}

/// The premises of a query's conditions, from the primitive rules analysis
/// reported them by: the rule's premises, but for the entity it names
/// its row by.
fn premises(rules: &[Syntax]) -> Result<Vec<Syntax>, Error> {
    let [rule] = rules else {
        return Err(Error::Unsupported(format!(
            "conditions that read through {} definitions: a view of several is not decided",
            rules.len()
        )));
    };
    Ok(items(rule)
        .iter()
        .skip(1)
        .filter(|premise| {
            !(premise.is_formula()
                && premise.operand().is_some_and(|operand| {
                    operand.items.first() == Some(&Syntax::Reference(ROW.into()))
                }))
        })
        .cloned()
        .collect())
}

/// Where the whole a query collects comes from.
#[derive(Clone, Debug)]
enum From {
    /// A read: its premises.
    Rows(Vec<Syntax>),
    /// A query called.
    Call(Syntax),
}

/// A query, as its analyzed tree says it.
#[derive(Clone, Debug)]
struct Defined {
    /// The definition as analysis gave it.
    tree: Syntax,
    head: Syntax,
    required: Vec<Syntax>,
    /// Each call every answer needs, and whether it has checks of its
    /// answer beside it, `(call CALL check…)`.
    calls: Vec<(Syntax, bool)>,
    collects: Vec<(String, Syntax, From)>,
    shapes: Vec<(String, Syntax)>,
    view: Option<(String, Syntax)>,
}

impl Defined {
    fn read(tree: &Syntax) -> Result<(String, Defined), Error> {
        let [head, parts @ ..] = items(tree) else {
            return Err(malformed(tree));
        };
        let name = head.applies().ok_or_else(|| malformed(head))?.to_string();
        let mut defined = Defined {
            tree: tree.clone(),
            head: head.clone(),
            required: Vec::new(),
            calls: Vec::new(),
            collects: Vec::new(),
            shapes: Vec::new(),
            view: None,
        };
        for part in parts {
            match (part.applies(), items(part)) {
                (Some("required"), [_, rules @ ..]) => defined.required = premises(rules)?,
                // A call's checks, `(call CALL check…)`, go with it.
                (Some("call"), [call, checks @ ..]) => {
                    defined.calls.push((call.clone(), !checks.is_empty()))
                }
                (Some(COLLECT), [Syntax::Variable(target), item, source]) => {
                    let from = match (source.applies(), items(source)) {
                        (Some("rows"), [_, rules @ ..]) => From::Rows(premises(rules)?),
                        (Some("call"), [call]) => From::Call(call.clone()),
                        _ => return Err(malformed(source)),
                    };
                    defined.collects.push((target.clone(), item.clone(), from));
                }
                (Some("is"), [Syntax::Variable(target), shape]) => {
                    defined.shapes.push((target.clone(), shape.clone()));
                }
                (Some("view"), [Syntax::Variable(target), template]) => {
                    defined.view = Some((target.clone(), template.clone()));
                }
                _ => return Err(malformed(part)),
            }
        }
        Ok((name, defined))
    }
}

/// Whether an analyzed `(dialog.n.select …)` asks a query whose answer is
/// markup.
pub fn is_markup(tree: &Syntax) -> bool {
    let [call, defined @ ..] = items(tree) else {
        return false;
    };
    defined.iter().any(|query| {
        items(query).first().and_then(Syntax::applies) == call.applies()
            && items(query)
                .iter()
                .any(|part| part.applies() == Some("view"))
    })
}

/// A tree with each variable a substitution names put in, and every
/// other renamed with `prefix`.
fn renamed(tree: &Syntax, prefix: &str, given: &BTreeMap<String, Syntax>) -> Syntax {
    match tree {
        Syntax::Variable(name) => match given.get(name) {
            Some(term) => term.clone(),
            None if prefix.is_empty() => tree.clone(),
            None => Syntax::Variable(format!("{prefix}{name}")),
        },
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(renamed(operator, prefix, given)),
            Parameters {
                items: operand
                    .items
                    .iter()
                    .map(|item| renamed(item, prefix, given))
                    .collect(),
                terms: operand
                    .terms
                    .iter()
                    .map(|(label, term)| (label.clone(), renamed(term, prefix, given)))
                    .collect(),
            },
        ),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| (renamed(key, prefix, given), renamed(value, prefix, given)))
                .collect(),
        ),
        Syntax::Tuple(items) => Syntax::Tuple(
            items
                .iter()
                .map(|item| renamed(item, prefix, given))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// The name of a variable, or how any other tree is written.
fn named(tree: &Syntax) -> String {
    match tree {
        Syntax::Variable(name) => name.clone(),
        other => other.to_string(),
    }
}

/// A layer as it is built: where its place is, its conditions and key.
struct Spec {
    path: Vec<usize>,
    conditions: Vec<Condition>,
    key: Vec<String>,
}

/// A count as it is built.
struct Counted {
    host: Vec<usize>,
    variable: String,
    whole: String,
    conditions: Vec<Syntax>,
    key: Vec<String>,
}

/// The definition of `name`, of those in `defined`, whose head answers
/// `call`: the ask for the root, the caller's call for a view collected.
/// A query has one body, and a call is answered by the one definition
/// whose signature it fits ([`Signature::fits`]): a head's constant
/// answers a call's equal constant and no other, and a call that leaves
/// a term free there, a variable or `_`, leaves the choice open. The
/// analyzer refuses a call that fits several before a plan is made; here
/// none is the call unknown, and several is refused the same way,
/// as [`Error::Several`].
fn chosen<'a>(
    defined: &'a BTreeMap<String, Vec<Defined>>,
    name: &str,
    call: &Syntax,
) -> Result<&'a Defined, Error> {
    let definitions = defined
        .get(name)
        .ok_or_else(|| Error::Unknown(name.to_string()))?;
    if let [one] = definitions.as_slice() {
        return Ok(one);
    }
    let answering: Vec<&Defined> = definitions
        .iter()
        .filter(|definition| {
            Signature::of(&definition.head, "query").is_some_and(|signature| signature.fits(call))
        })
        .collect();
    match answering.as_slice() {
        [one] => Ok(one),
        [] => Err(Error::Unknown(call.to_string())),
        several => {
            let heads: Vec<&Syntax> = several.iter().map(|defined| &defined.head).collect();
            Err(crate::syntax::several(call, &heads))
        }
    }
}

struct Builder<'a> {
    defined: &'a BTreeMap<String, Vec<Defined>>,
    /// The policies a template is read under, by the display its head
    /// says once the call's constants are in it.
    policies: &'a Policies,
    /// The displays its templates were read under.
    displays: BTreeSet<String>,
    specs: Vec<Spec>,
    counted: Vec<Counted>,
    fresh: usize,
}

impl<'a> Builder<'a> {
    /// The template of the query `name`, its variables named apart by
    /// `prefix` but for those `given`, standing at `path`: its layer, and
    /// those of what it collects, are noted.
    #[allow(clippy::too_many_arguments)]
    fn instantiate(
        &mut self,
        name: &str,
        defined: &'a Defined,
        prefix: &str,
        given: &BTreeMap<String, Syntax>,
        path: Vec<usize>,
        above: &BTreeSet<String>,
        root: bool,
    ) -> Result<Node, Error> {
        let Some((_, template)) = &defined.view else {
            return Err(Error::Refused(format!(
                "the query {name} is collected into markup, and its answer is not markup: it \
                 says no `(view ?x template)`"
            )));
        };
        let rename = |tree: &Syntax| renamed(tree, prefix, given);
        let head = rename(&defined.head);
        let conditions: Vec<Syntax> = defined.required.iter().map(rename).collect();
        // What tells its instances apart: the terms of its head the call
        // leaves free, an entry's key first, and the entity it is called
        // for where the call gives one no place above is told apart by: a
        // view called for another entity is another instance, removed and
        // inserted, never the same one given the other's values.
        let mut key = Vec::new();
        let operand = head.operand().cloned().unwrap_or_default();
        let entry = match operand.terms.get("is") {
            Some(Syntax::Map(pair)) => match pair.as_slice() {
                [(Syntax::Variable(entry), _)] => Some(entry.clone()),
                _ => None,
            },
            _ => None,
        };
        if let Some(entry) = &entry {
            add(entry, &mut key);
        }
        for term in operand.items.iter().chain(
            operand
                .terms
                .iter()
                .filter(|(label, _)| label.as_str() != "is")
                .map(|(_, term)| term),
        ) {
            if let Syntax::Variable(variable) = term
                && !above.contains(variable)
            {
                add(variable, &mut key);
            }
        }
        // The entity, where the call gives it and no place above is told
        // apart by it: a row called for the entity of the row above is
        // one per that row already.
        if let Some(Syntax::Variable(entity)) = operand.items.first()
            && above.contains(entity)
            && !key.contains(entity)
            && !self
                .specs
                .iter()
                .any(|spec| path.starts_with(&spec.path) && spec.key.contains(entity))
        {
            key.insert(0, entity.clone());
        }
        // The root is told apart by the entity it is asked for, and, where
        // it is an entry, by the entry's key: a collection's entries are
        // its rows, in the order of their keys.
        if root {
            key = match (operand.items.first(), entry) {
                (Some(Syntax::Variable(entity)), Some(entry)) if *entity != entry => {
                    vec![entity.clone(), entry]
                }
                (Some(Syntax::Variable(entity)), _) => vec![entity.clone()],
                (_, Some(entry)) => vec![entry],
                _ => Vec::new(),
            };
        }
        let mut bound = above.clone();
        for condition in &conditions {
            bound.extend(info(condition).vars);
        }
        self.specs.push(Spec {
            path: path.clone(),
            conditions: conditions
                .iter()
                .map(|premise| Condition {
                    premise: premise.clone(),
                    why: Why::Required,
                })
                .collect(),
            key,
        });
        // What it collects, by the variable it is put under.
        let mut collected: BTreeMap<String, (Syntax, From)> = BTreeMap::new();
        for (target, item, from) in &defined.collects {
            let from = match from {
                From::Rows(premises) => From::Rows(premises.iter().map(rename).collect()),
                From::Call(call) => From::Call(rename(call)),
            };
            collected.insert(
                named(&rename(&Syntax::Variable(target.clone()))),
                (rename(item), from),
            );
        }
        // A call every answer needs, whose answer the markup holds, `(todo/
        // sidebar cfg:sidebar is: ?sidebar)` with `?sidebar` where it
        // stands: that query's template put in its place, as a query
        // collected is. Its instances are its answers under this one's,
        // and this one stands while it has none, its place empty: a
        // place is filtered by its own layer alone. A call that only
        // filters, one whose answer the markup does not hold, or one with
        // checks of its answer, is not laid out.
        let shown = crate::view::variables(&crate::view::shape(template)?);
        for (call, checked) in &defined.calls {
            let answer = match call.operand().and_then(|operand| operand.terms.get("is")) {
                Some(Syntax::Variable(answer)) if !checked && shown.contains(answer) => answer,
                _ => {
                    return Err(Error::Unsupported(format!(
                        "the query {name} calls {call}, which every answer needs, and its markup \
                         does not hold the answer: a view of a call that only filters is not \
                         built yet; collect it, or read what it reads"
                    )));
                }
            };
            let target = rename(&Syntax::Variable(answer.clone()));
            collected.insert(named(&target), (target, From::Call(rename(call))));
        }
        let mut counts: BTreeMap<String, String> = BTreeMap::new();
        for (target, shape) in &defined.shapes {
            let shape = rename(shape);
            match (shape.applies(), items(&shape)) {
                (Some(COUNT), [Syntax::Variable(whole)]) => {
                    counts.insert(
                        named(&rename(&Syntax::Variable(target.clone()))),
                        whole.clone(),
                    );
                }
                _ => {
                    return Err(Error::Unsupported(format!(
                        "(is ?{target} {shape}) in a query whose answer is markup: a value it \
                         shows is bound by a condition, or is `(count ?x)` of what it collects"
                    )));
                }
            }
        }
        // Read under the policy of the display its head says, the call's
        // constants put in: the ask's display reaches a view that takes
        // it as a variable. A head that says none is `ui`'s.
        let display = display_of(&head).unwrap_or_else(|| UI.to_string());
        let node = crate::view::template(&rename(template), &display, self.policies)?;
        self.displays.insert(display);
        self.walk(node, path, &bound, &collected, &counts)
    }

    /// A node of a template, each query collected into it put in its
    /// place.
    fn walk(
        &mut self,
        node: Node,
        path: Vec<usize>,
        bound: &BTreeSet<String>,
        collected: &BTreeMap<String, (Syntax, From)>,
        counts: &BTreeMap<String, String>,
    ) -> Result<Node, Error> {
        let Node::Element(mut element) = node else {
            return Ok(node);
        };
        // A count it shows is counted under it.
        for held in element_holds(&element) {
            let Some(whole) = counts.get(&held) else {
                continue;
            };
            let Some((item, From::Rows(premises))) = collected.get(whole) else {
                return Err(Error::Unsupported(format!(
                    "(count ?{whole}) in markup counts a read collected; ?{whole} is not one"
                )));
            };
            let mut key = Vec::new();
            item.variables(&mut key);
            self.counted.push(Counted {
                host: path.clone(),
                variable: held.clone(),
                whole: whole.clone(),
                conditions: premises.clone(),
                key,
            });
        }
        let mut children = Vec::new();
        for (index, child) in std::mem::take(&mut element.children)
            .into_iter()
            .enumerate()
        {
            let mut below = path.clone();
            below.push(index);
            let child = match child {
                Node::Variable(name) => match collected.get(&name) {
                    Some((item, From::Call(call))) => self.called(call, item, below, bound)?,
                    Some((_, From::Rows(_))) => {
                        return Err(Error::Unsupported(format!(
                            "?{name} in markup is the whole of a read: markup holds the whole \
                             of a query whose answer is markup, or its count"
                        )));
                    }
                    None => Node::Variable(name),
                },
                other => self.walk(other, below, bound, collected, counts)?,
            };
            children.push(child);
        }
        element.children = children;
        Ok(Node::Element(element))
    }

    /// The template of a query called and collected, put in its place.
    fn called(
        &mut self,
        call: &Syntax,
        item: &Syntax,
        path: Vec<usize>,
        bound: &BTreeSet<String>,
    ) -> Result<Node, Error> {
        let name = call.applies().ok_or_else(|| malformed(call))?.to_string();
        let defined = chosen(self.defined, &name, call)?;
        let (Some(head), Some(wanted)) = (defined.head.operand(), call.operand()) else {
            return Err(malformed(call));
        };
        // The call's terms put in for the head's, but what it collects.
        let mut given = BTreeMap::new();
        let mut item_variables = Vec::new();
        item.variables(&mut item_variables);
        let mut pair = |term: &Syntax, own: &Syntax| {
            if let Syntax::Variable(own) = own
                && matches!(term, Syntax::Variable(_) | Syntax::Constant(_))
                && !matches!(term, Syntax::Variable(name) if item_variables.contains(name))
            {
                given.insert(own.clone(), term.clone());
            }
        };
        for (term, own) in wanted.items.iter().zip(&head.items) {
            pair(term, own);
        }
        for (label, term) in &wanted.terms {
            if let Some(own) = head.terms.get(label) {
                pair(term, own);
            }
        }
        // A head constant the call does not give as the same constant
        // would have to filter the callee's rows, and a layer does not
        // yet: refused, never laid out unfiltered.
        for (label, term) in &wanted.terms {
            if let Some(own @ Syntax::Constant(_)) = head.terms.get(label)
                && term != own
                && !matches!(term, Syntax::Blank)
            {
                return Err(Error::Unsupported(format!(
                    "{call} gives `{label}:` as {term}, and {name}'s head says {own}: a view of \
                     a call that a head constant must filter is not laid out yet"
                )));
            }
        }
        self.fresh += 1;
        let prefix = format!("[q{}]", self.fresh);
        self.instantiate(&name, defined, &prefix, &given, path, bound, false)
    }
}

/// The places of a template, in pre-order.
fn places(node: &Node, path: Vec<usize>, parent: Option<usize>, into: &mut Vec<Place>) {
    if let Node::Element(element) = node {
        let at = into.len();
        into.push(Place {
            path: path.clone(),
            parent,
            placed: Placed::Element(element.tag.clone()),
            holds: element_holds(element),
            bound: Vec::new(),
            key: Vec::new(),
            layer: 0,
        });
        for (index, child) in element.children.iter().enumerate() {
            let mut below = path.clone();
            below.push(index);
            places(child, below, Some(at), into);
        }
    }
}

/// The variables a premise reads as a set of rows: the fields whose
/// values can be several for one entity. A field read under cardinality
/// one is not one. Nor is a field read through a selector on its value,
/// `(max ?t)`: the selector does not redeclare the attribute, but the
/// read yields one row. A field whose cardinality is not written is
/// read as many, as the engine reads it.
fn many(premise: &Syntax) -> Vec<String> {
    let Some(operand) = premise.operand() else {
        return Vec::new();
    };
    // A formula gives one value for each row it is given, `(boolean/not
    // of: ?done is: ?undone)`: what it gives repeats nothing.
    let formula = premise.is_formula();
    let mut found = Vec::new();
    for (label, term) in &operand.terms {
        if formula && label == "is" {
            continue;
        }
        let Ok(wrapped) = crate::primitive::wrapped(term) else {
            continue;
        };
        let several = wrapped.cardinality.as_deref() != Some("one")
            && matches!(wrapped.pick.as_deref(), None | Some("all"));
        if several && let Syntax::Variable(name) = wrapped.inner {
            add(name, &mut found);
        }
    }
    found
}

/// The variables `conditions` bind only by an optional field: each has a
/// value or none. What `(unless …)` reads binds nothing.
fn optional_only(conditions: &[Condition]) -> BTreeSet<String> {
    let premises: Vec<Syntax> = conditions
        .iter()
        .map(|condition| condition.premise.clone())
        .filter(|premise| premise.applies() != Some("unless"))
        .collect();
    let mut found = Vec::new();
    for premise in &premises {
        crate::expand::optional_fields(premise, &mut found);
    }
    crate::expand::optional_only(&premises, &found)
}

/// Which places repeat for a field of cardinality many: a variable a
/// layer's own conditions read under cardinality many repeats the
/// outermost places of that layer that hold it, each one
/// instance per value under its parent's. A variable they bind only by
/// an optional field repeats them as well, one instance where it has a
/// value and none where it has none. A place holding it inside
/// another that does is in that one's instance; two that hold it apart
/// each repeat, and the place above both stands once. Where the variable
/// is an entity, a place holding what is read of it holds it too: the
/// author's name repeats with the author, keyed by the author. A
/// variable a place above already tells its instances apart by repeats
/// nothing more.
fn repeat(elements: &mut [Place], layers: &[Layer]) {
    for (index, layer) in layers.iter().enumerate() {
        if elements
            .get(layer.element)
            .is_some_and(|place| matches!(place.placed, Placed::Count(_)))
        {
            continue;
        }
        let mut several = Vec::new();
        for condition in &layer.conditions {
            for name in many(&condition.premise) {
                add(&name, &mut several);
            }
        }
        // An optional field is a field of no value or one, and repeats
        // what holds it as one of cardinality many does: once where it
        // has a value, not at all where it has none.
        for name in optional_only(&layer.conditions) {
            add(&name, &mut several);
        }
        for name in several {
            // What is read of the entity it is, when it is one: an
            // author's name repeats with the author.
            let mut shown = vec![name.clone()];
            let mut grew = true;
            while grew {
                grew = false;
                for condition in &layer.conditions {
                    let Some(Syntax::Variable(entity)) = items(&condition.premise).first() else {
                        continue;
                    };
                    if !shown.contains(entity) {
                        continue;
                    }
                    for read in info(&condition.premise).binds {
                        if !shown.contains(&read) {
                            shown.push(read);
                            grew = true;
                        }
                    }
                }
            }
            let hosts: Vec<usize> = (0..elements.len())
                .filter(|at| {
                    elements[*at].layer == index
                        && elements[*at].holds.iter().any(|held| shown.contains(held))
                })
                .collect();
            let outermost: Vec<usize> = hosts
                .iter()
                .copied()
                .filter(|host| {
                    !hosts
                        .iter()
                        .any(|other| other != host && above(elements, *other, *host))
                })
                .collect();
            for host in outermost {
                let told = std::iter::successors(Some(host), |at| elements[*at].parent)
                    .any(|at| elements[at].key.contains(&name));
                if !told {
                    elements[host].key.push(name.clone());
                }
            }
        }
    }
}

impl Plan {
    /// The plan of an analyzed `(dialog.n.select CALL QUERY…)` whose query
    /// answers with markup.
    pub fn of(tree: &Syntax, policies: &Policies) -> Result<Plan, Error> {
        let [call, queries @ ..] = items(tree) else {
            return Err(malformed(tree));
        };
        let name = call.applies().ok_or_else(|| malformed(call))?.to_string();
        let read: Vec<(String, Defined)> = queries
            .iter()
            .map(Defined::read)
            .collect::<Result<_, _>>()?;
        // Every definition of each query it reaches, by name: a place is
        // laid out from the one whose head answers its call.
        let mut defined: BTreeMap<String, Vec<Defined>> = BTreeMap::new();
        for (query, definition) in read {
            defined.entry(query).or_default().push(definition);
        }
        let own = chosen(&defined, &name, call)?;
        let entity = own
            .head
            .operand()
            .and_then(|operand| operand.items.first())
            .map(|entity| match entity {
                Syntax::Variable(variable) => variable.clone(),
                _ => String::new(),
            })
            .unwrap_or_default();
        let mut builder = Builder {
            defined: &defined,
            policies,
            displays: BTreeSet::new(),
            specs: Vec::new(),
            counted: Vec::new(),
            fresh: 0,
        };
        let template = builder.instantiate(
            &name,
            own,
            "",
            &BTreeMap::new(),
            Vec::new(),
            &BTreeSet::new(),
            true,
        )?;
        let mut elements = Vec::new();
        places(&template, Vec::new(), None, &mut elements);
        // Each place a layer of its own takes, the others their parent's.
        let mut layers: Vec<Layer> = Vec::new();
        for at in 0..elements.len() {
            // A query collected that needs no condition of its own, one of
            // no entity, stands once under its parent: no layer of its own.
            match builder.specs.iter().position(|spec| {
                spec.path == elements[at].path && (at == 0 || !spec.conditions.is_empty())
            }) {
                Some(spec) => {
                    elements[at].key = builder.specs[spec].key.clone();
                    elements[at].layer = layers.len();
                    layers.push(Layer {
                        element: at,
                        conditions: std::mem::take(&mut builder.specs[spec].conditions),
                        row: Vec::new(),
                    });
                }
                None => {
                    let parent = elements[at].parent.unwrap_or(0);
                    elements[at].layer = elements[parent].layer;
                }
            }
        }
        repeat(&mut elements, &layers);
        let mut counts = Vec::new();
        for (index, counted) in builder.counted.into_iter().enumerate() {
            let Some(host) = elements.iter().position(|place| place.path == counted.host) else {
                continue;
            };
            let mut path = counted.host.clone();
            path.push(usize::MAX - index);
            let place = elements.len();
            elements.push(Place {
                path,
                parent: Some(host),
                placed: Placed::Count(counted.variable.clone()),
                holds: Vec::new(),
                bound: Vec::new(),
                key: counted.key,
                layer: layers.len(),
            });
            layers.push(Layer {
                element: place,
                conditions: counted
                    .conditions
                    .into_iter()
                    .map(|premise| Condition {
                        premise,
                        why: Why::Counted,
                    })
                    .collect(),
                row: Vec::new(),
            });
            counts.push(Count {
                variable: counted.variable,
                whole: counted.whole,
                host,
                place,
            });
        }

        // A query whose head names its entity by its value, `(todo/page
        // cfg:sidebar is: ?html)`, answers of that entity alone, however
        // it is asked.
        let named = |head: &Syntax| match head.operand().and_then(|operand| operand.items.first()) {
            Some(Syntax::Constant(value)) => Some(value.clone()),
            _ => None,
        };
        let given = named(call).or_else(|| named(&own.head));
        let folding = folding(call, own, &elements, &counts);
        let mut plan = Plan {
            displays: builder.displays.clone(),
            folding,
            given,
            name,
            entity,
            template,
            elements,
            layers,
            counts,
        };
        plan.join();
        plan.rows();
        Ok(plan)
    }

    /// The counts of `Plan::counts` Dialog-DB keeps, each by the fold
    /// the lowering of a selection gives the read it counts: a read the
    /// query asked counts in its own markup, one query, grouped by the
    /// entity the query answers of. A count of a query collected into the
    /// markup, a count of an entry, and a read the lowering leaves in
    /// memory are kept from the rows of their layer instead.
    pub fn folds(&self) -> Vec<FoldedCount> {
        let Some(tree) = &self.folding else {
            return Vec::new();
        };
        let Ok(selection) = Selection::compile(tree) else {
            return Vec::new();
        };
        let key: BTreeSet<&String> = self.elements[0].key.iter().collect();
        let parts = selection.folded(&self.name);
        let mut folds = Vec::new();
        for (count, shown) in self.counts.iter().enumerate() {
            let Some(part) = parts.iter().find(|part| part.target == shown.whole) else {
                continue;
            };
            if part.entry || part.shared.iter().collect::<BTreeSet<_>>() != key {
                continue;
            }
            // A count needs the count alone: the whole beside it would be
            // built again over the group on every change and not read.
            let whole = &selection.folds[part.fold];
            let reduce = whole.fold.reduce();
            let counting = dialog_query::reduce::Reduce::new(
                reduce.groups.clone(),
                reduce
                    .entries
                    .iter()
                    .filter(|entry| entry.field == part.count)
                    .cloned()
                    .collect(),
            );
            folds.push(FoldedCount {
                count,
                folded: Folded {
                    rules: whole.rules.clone(),
                    fold: dialog_query::Fold::new(
                        whole.fold.groups().clone(),
                        whole.fold.inputs().clone(),
                        counting,
                    ),
                },
                shared: part.shared.clone(),
                field: part.count.clone(),
            });
        }
        folds
    }

    /// A layer that does not bind a key of an element above it takes the
    /// conditions of that element's layer, so each of its rows is under
    /// one instance. Then what each place has bound.
    fn join(&mut self) {
        for index in 1..self.layers.len() {
            let owner = self.layers[index].element;
            let mut own = BTreeSet::new();
            for condition in &self.layers[index].conditions {
                own.extend(info(&condition.premise).binds);
            }
            let mut ancestors = Vec::new();
            let mut at = self.elements[owner].parent;
            while let Some(parent) = at {
                ancestors.push(parent);
                at = self.elements[parent].parent;
            }
            let mut taken: Vec<usize> = Vec::new();
            for ancestor in ancestors.iter().rev() {
                let unbound = self.elements[*ancestor]
                    .key
                    .iter()
                    .any(|name| !own.contains(name));
                let layer = self.elements[*ancestor].layer;
                if unbound && !taken.contains(&layer) {
                    taken.push(layer);
                }
            }
            for layer in taken {
                let joined: Vec<Condition> = self.layers[layer]
                    .conditions
                    .iter()
                    .map(|condition| Condition {
                        premise: condition.premise.clone(),
                        why: Why::Joined,
                    })
                    .collect();
                for condition in joined {
                    if !self.layers[index]
                        .conditions
                        .iter()
                        .any(|known| known.premise == condition.premise)
                    {
                        self.layers[index].conditions.push(condition);
                    }
                }
            }
        }
        for at in 0..self.elements.len() {
            let mut bound = BTreeSet::new();
            for layer in &self.layers {
                if above(&self.elements, layer.element, at) {
                    for condition in &layer.conditions {
                        bound.extend(info(&condition.premise).vars);
                    }
                }
            }
            self.elements[at].bound = bound.into_iter().collect();
        }
    }

    /// Each layer's row, once the keys are known.
    fn rows(&mut self) {
        for index in 0..self.layers.len() {
            let owner = self.layers[index].element;
            let mut row = Vec::new();
            let mut at = self.elements[owner].parent;
            let mut ancestors = Vec::new();
            while let Some(parent) = at {
                ancestors.push(parent);
                at = self.elements[parent].parent;
            }
            for ancestor in ancestors.iter().rev() {
                for name in &self.elements[*ancestor].key {
                    add(name, &mut row);
                }
            }
            let mut own = BTreeSet::new();
            for condition in &self.layers[index].conditions {
                own.extend(info(&condition.premise).binds);
            }
            // Its own variables that it or a place below shows or is told
            // apart by, in the order the places are.
            for element in 0..self.elements.len() {
                if !above(&self.elements, owner, element) {
                    continue;
                }
                let place = &self.elements[element];
                for name in place.key.iter().chain(&place.holds) {
                    if own.contains(name) {
                        add(name, &mut row);
                    }
                }
            }
            self.layers[index].row = row;
        }
    }

    /// The place an address names, by the slot of each parent from the
    /// root down; the root's slot is not looked at.
    pub fn place_at(&self, slots: &[usize]) -> Option<usize> {
        let mut at = 0;
        for slot in slots.iter().skip(1) {
            at = (0..self.elements.len()).find(|child| {
                self.elements[*child].parent == Some(at)
                    && self.elements[*child].path.last() == Some(slot)
            })?;
        }
        Some(at)
    }

    /// The query of a layer: its conditions, the entity rendered put in
    /// where it is given, and a row of `Layer::row`. Read a row with
    /// [`Plan::row`]. A row is reported under an entity made of all its
    /// values, so a row's values stay together.
    pub fn query(&self, layer: usize, entity: Option<&Value>) -> Result<Query, Error> {
        self.query_keyed(layer, entity, &BTreeSet::new())
    }

    /// What the queries of its layers are made of.
    pub fn layered(&self) -> Layered<'_> {
        Layered {
            name: &self.name,
            entity: &self.entity,
            layers: &self.layers,
        }
    }

    /// [`Layered::query_keyed`] of its layers.
    pub(crate) fn query_keyed(
        &self,
        layer: usize,
        entity: Option<&Value>,
        keyed: &BTreeSet<String>,
    ) -> Result<Query, Error> {
        self.layered().query_keyed(layer, entity, keyed)
    }

    /// [`Layered::optional`] of its layers.
    pub(crate) fn optional(&self, layer: usize) -> BTreeSet<String> {
        self.layered().optional(layer)
    }

    /// [`Layered::columns`] of its layers.
    pub(crate) fn columns(&self, layer: usize, given: bool) -> Result<Vec<String>, Error> {
        self.layered().columns(layer, given)
    }
}

/// What the queries of a view's layers are made of: its name, the
/// variable of the entity it is of, and its layers. A plan has one
/// ([`Plan::layered`]), and so has a shape
/// ([`Shaped`](super::shape::Shaped)).
#[derive(Clone, Copy, Debug)]
pub struct Layered<'a> {
    /// The view's name.
    pub name: &'a str,
    /// The variable of the entity it is of, empty where it is of none.
    pub entity: &'a str,
    /// Its layers.
    pub layers: &'a [Layer],
}

impl Layered<'_> {
    /// The query of `layer`, for a level whose instances are told apart
    /// by `keyed` among others: a column of `keyed` that only optional
    /// fields bind is bound as its premise binds it, so a level selects
    /// it by an equality, which holds of no absent value and drops the
    /// row of an instance not drawn.
    pub(crate) fn query_keyed(
        &self,
        layer: usize,
        entity: Option<&Value>,
        keyed: &BTreeSet<String>,
    ) -> Result<Query, Error> {
        let at = self
            .layers
            .get(layer)
            .ok_or_else(|| Error::Refused(format!("the view has no layer {layer}")))?;
        let given = entity.map(|value| Syntax::Constant(value.clone()));
        // A column only optional fields bind is bound under its column's
        // own name, so a level selects it as it is: an equality would hold
        // of no absent value, and drop the row.
        let optional: BTreeSet<String> = self.optional(layer).difference(keyed).cloned().collect();
        let named: BTreeMap<String, Syntax> = optional
            .iter()
            .map(|name| (name.clone(), Syntax::Variable(column_variable(name))))
            .collect();
        let premises: Vec<Syntax> = at
            .conditions
            .iter()
            .map(|condition| match &given {
                Some(value) if !self.entity.is_empty() => {
                    substitute(&condition.premise, self.entity, value)
                }
                _ => condition.premise.clone(),
            })
            .map(|premise| renamed(&premise, "", &named))
            .collect();
        let row = self.columns(layer, entity.is_some())?;
        let mut items = Vec::new();
        if row.is_empty() {
            // A row binds nothing but the entity given: it says it.
            let subject = given.clone().ok_or_else(|| {
                Error::Refused(format!(
                    "layer {layer} of the query {} binds nothing it shows",
                    self.name
                ))
            })?;
            items.push(report(Syntax::Application(
                Box::new(Syntax::Reference(LAYER.into())),
                Parameters {
                    items: vec![subject.clone()],
                    terms: BTreeMap::from([("c0".to_string(), subject)]),
                },
            )));
            items.extend(premises);
        } else {
            // A row is reported under the entity it is about, so a change
            // to that entity's facts is maintained for that entity alone,
            // and its values as one record, so they stay together: a
            // record is one value, and two rows of one entity are two
            // values, never crossed.
            // A column only optional fields bind is a member of the
            // record under its column's own name, which the record leaves
            // out where the field is absent: the row stays, and stays
            // apart from every other row of the entity, as a field beside
            // the record would not where a `:many` read reaches the entity
            // that has it.
            let record = Syntax::Map(
                row.iter()
                    .enumerate()
                    .map(|(at, name)| {
                        let variable = match optional.contains(name) {
                            true => column_variable(name),
                            false => name.clone(),
                        };
                        (
                            Syntax::Reference(format!("c{at}")),
                            Syntax::Variable(variable),
                        )
                    })
                    .collect(),
            );
            let terms = BTreeMap::from([(ROW_FIELD.to_string(), record)]);
            let subject = about(&premises).or(given.clone()).ok_or_else(|| {
                Error::Refused(format!(
                    "layer {layer} of the query {} reads no entity",
                    self.name
                ))
            })?;
            items.push(report(Syntax::Application(
                Box::new(Syntax::Reference(LAYER.into())),
                Parameters {
                    items: vec![subject],
                    terms,
                },
            )));
            items.extend(premises);
        }
        let rule = Syntax::Application(
            Box::new(Syntax::Reference("rule".into())),
            Parameters {
                items,
                ..Parameters::default()
            },
        );
        let query = match compile(&rule)?.as_slice() {
            [Step::Query(query)] => (**query).clone(),
            other => {
                return Err(Error::Refused(format!(
                    "layer {layer} compiles to {} steps, not one query",
                    other.len()
                )));
            }
        };
        Ok(query)
    }

    /// The variables of layer `layer`'s row that only optional fields of
    /// its conditions bind: a row may have them absent.
    pub(crate) fn optional(&self, layer: usize) -> BTreeSet<String> {
        let Some(at) = self.layers.get(layer) else {
            return BTreeSet::new();
        };
        optional_only(&at.conditions)
            .into_iter()
            .filter(|name| at.row.contains(name))
            .collect()
    }

    /// The variables a layer's query reports, the entity left out where
    /// it is given.
    pub(crate) fn columns(&self, layer: usize, given: bool) -> Result<Vec<String>, Error> {
        let layer = self.layers.get(layer).ok_or_else(|| {
            Error::Refused(format!(
                "a plan of {} layers has no layer {layer}",
                self.layers.len()
            ))
        })?;
        Ok(layer
            .row
            .iter()
            .filter(|name| !given || **name != self.entity)
            .cloned()
            .collect())
    }
}

impl Plan {
    /// A match of layer `layer`'s query as a row: each variable of
    /// `Layer::row` and what it was bound to, the entity rendered too
    /// where it was given. Every column is bound by the layer's query, so
    /// one the match leaves out, a row record that is no record, and a
    /// layer the plan has not are errors.
    pub fn row(
        &self,
        layer: usize,
        query: &Query,
        conclusion: &ConceptConclusion,
        entity: Option<&Value>,
    ) -> Result<BTreeMap<String, Value>, Error> {
        let values = query.values_leaving_out_absent(conclusion)?;
        let names = self.columns(layer, entity.is_some())?;
        let record = match values.get(ROW_FIELD) {
            Some(record) => Some(crate::data::entries(record)?.ok_or_else(|| {
                Error::Refused(format!(
                    "a row reported as one record is {record:?}, which is no record"
                ))
            })?),
            None => None,
        };
        let optional = self.optional(layer);
        let mut row = BTreeMap::new();
        for (at, name) in names.iter().enumerate() {
            let label = format!("c{at}");
            let value = match &record {
                Some(record) => crate::data::field(record, &label)
                    .cloned()
                    .or_else(|| values.get(&label).cloned()),
                None => values.get(&label).cloned(),
            };
            // An optional column the match holds absent is no value of
            // the row: its hole is absent.
            let value = match value {
                Some(value) => value,
                None if optional.contains(name) => continue,
                None => {
                    return Err(Error::Refused(format!(
                        "a match of layer {layer} binds no {name}"
                    )));
                }
            };
            row.insert(name.clone(), value);
        }
        if let Some(entity) = entity
            && !self.entity.is_empty()
        {
            row.insert(self.entity.clone(), entity.clone());
        }
        Ok(row)
    }

    /// The part of the template a place stands for. A counted place
    /// stands for nothing shown.
    pub fn node(&self, element: usize) -> &Node {
        const NOTHING: &Node = &Node::Text(String::new());
        let mut node = &self.template;
        for index in &self.elements[element].path {
            match node {
                Node::Element(parent) => match parent.children.get(*index) {
                    Some(child) => node = child,
                    None => return NOTHING,
                },
                _ => return NOTHING,
            }
        }
        node
    }

    /// The places whose instances come from a layer.
    pub fn region(&self, layer: usize) -> Vec<usize> {
        (0..self.elements.len())
            .filter(|at| self.elements[*at].layer == layer)
            .collect()
    }
}

/// The query asked, as a selection is compiled from it, with no more than
/// what its own markup counts: its conditions every answer needs, and each
/// read collected that a count of [`Plan::counts`] counts. `None` where
/// there is none.
fn folding(call: &Syntax, own: &Defined, elements: &[Place], counts: &[Count]) -> Option<Syntax> {
    let wholes: BTreeSet<&String> = counts
        .iter()
        .filter(|count| elements[count.host].layer == 0)
        .filter(|count| {
            own.collects
                .iter()
                .any(|(target, _, from)| target == &count.whole && matches!(from, From::Rows(_)))
        })
        .map(|count| &count.whole)
        .collect();
    if wholes.is_empty() {
        return None;
    }
    let [head, parts @ ..] = items(&own.tree) else {
        return None;
    };
    let mut kept = vec![head.clone()];
    for part in parts {
        let keep = match (part.applies(), items(part)) {
            (Some("required"), _) => true,
            (Some(COLLECT), [Syntax::Variable(target), _, source]) => {
                wholes.contains(target) && source.applies() == Some("rows")
            }
            _ => false,
        };
        if keep {
            kept.push(part.clone());
        }
    }
    let apply = |operator: &str, items: Vec<Syntax>| {
        Syntax::Application(
            Box::new(Syntax::Reference(operator.into())),
            Parameters {
                items,
                ..Parameters::default()
            },
        )
    };
    Some(apply(SELECTED, vec![call.clone(), apply("query", kept)]))
}

/// The entity a layer's reads are about: the variable or the entity
/// most of its reads are of, the first of those that tie. An entity an
/// ask put in for a variable is read as the variable was.
fn about(premises: &[Syntax]) -> Option<Syntax> {
    let mut counted: Vec<(Syntax, usize)> = Vec::new();
    for premise in premises {
        if !premise.is_read() {
            continue;
        }
        if let Some(entity @ (Syntax::Variable(_) | Syntax::Constant(Value::Entity(_)))) =
            items(premise).first()
        {
            match counted.iter_mut().find(|(seen, _)| seen == entity) {
                Some((_, count)) => *count += 1,
                None => counted.push((entity.clone(), 1)),
            }
        }
    }
    let most = counted.iter().map(|(_, count)| *count).max()?;
    counted
        .into_iter()
        .find(|(_, count)| *count == most)
        .map(|(entity, _)| entity)
}

/// `(report head)`.
fn report(head: Syntax) -> Syntax {
    Syntax::Application(
        Box::new(Syntax::Reference("report".into())),
        Parameters {
            items: vec![head],
            ..Parameters::default()
        },
    )
}

/// A tree with a variable put in by a value.
fn substitute(tree: &Syntax, name: &str, by: &Syntax) -> Syntax {
    renamed(tree, "", &BTreeMap::from([(name.to_string(), by.clone())]))
}

/// The variable a premise binds the column of `name` as, written in the
/// notation; the compiler binds it as `?` followed by this name, which is
/// what a level's query selects.
pub(crate) fn column_variable(name: &str) -> String {
    format!("[column]{name}")
}
