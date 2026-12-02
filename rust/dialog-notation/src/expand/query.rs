//! Queries, as the walker reads them: kept where they are defined, and
//! analyzed where they are asked.
//!
//! `(query HEAD condition…)` defines a query. Its head is a concept's,
//! and says under `is:` what it answers. Its body is conditions, and
//! `(is ?x shape)` for what a variable is. A condition is one of:
//!
//! - a read or a call of another query, which every answer needs;
//! - a read or a call with `(distinct ?x)` for one of its terms, which
//!   binds `?x` to the whole of that term, `{}` for none, and never
//!   keeps a row from being an answer.
//!
//! Nothing of a query is compiled where it is defined. `(select CALL)`
//! of one is analyzed into a `(dialog.n.select …)` tree that holds the
//! query and every query it reaches, each condition expanded to primitive
//! rules (see [`crate::select`]).
//!
//! A rule and a concept never read a query, and never collect: a rule's
//! conclusion is read by rules, so a fold there could feed itself.

use std::collections::{BTreeMap, BTreeSet};

use crate::Error;
use crate::select::{
    COLLECT, COUNT, DISTINCT, PART, ROW, ROW_FIELD, SELECTED, collected, unknown_function,
};
use crate::syntax::{Parameters, Signature, Syntax};

use super::{Expander, apply, items};

/// Where in a condition its `(distinct ?x)` stands.
#[derive(Clone, Debug)]
enum Place {
    /// The part with no parameter name at this index: the entity.
    Item(usize),
    /// A named part.
    Term(String),
    /// None of the read's parts: the read is collected whole, each of its
    /// rows giving this item, `(distinct {?k ?b} (read …))`.
    Within(Syntax),
}

/// The word a read's term collects with, `(distinct ?x)`.
pub(super) const DISTINCT_WORD: &str = DISTINCT;

/// A condition that collects.
#[derive(Clone, Debug)]
struct Collecting {
    target: String,
    condition: Syntax,
    place: Place,
    /// Whether it calls a query.
    call: bool,
}

/// A query's body, sorted.
#[derive(Clone, Debug, Default)]
struct Body {
    /// Reads every answer needs, `(unless …)` among them.
    required: Vec<Syntax>,
    /// Calls of queries every answer needs.
    calls: Vec<Syntax>,
    collects: Vec<Collecting>,
    shapes: Vec<(String, Syntax)>,
    /// `(view ?x template)`: the answer is markup.
    view: Option<(String, Syntax)>,
}

/// The variable a query's conditions are reported under, as the entity
/// of their row.
const ROW_ENTITY: &str = "[query-row]";

/// Every `(collect …)` in a tree, wherever it stands.
fn collects_in(tree: &Syntax) -> Vec<&Syntax> {
    let mut found = Vec::new();
    fn walk<'a>(tree: &'a Syntax, found: &mut Vec<&'a Syntax>) {
        if tree.applies() == Some(DISTINCT) {
            found.push(tree);
            return;
        }
        match tree {
            Syntax::Application(operator, operand) => {
                walk(operator, found);
                operand.items.iter().for_each(|item| walk(item, found));
                operand.terms.values().for_each(|term| walk(term, found));
            }
            Syntax::Map(entries) => entries.iter().for_each(|(key, value)| {
                walk(key, found);
                walk(value, found);
            }),
            Syntax::Tuple(items) => items.iter().for_each(|item| walk(item, found)),
            _ => {}
        }
    }
    walk(tree, &mut found);
    found
}

/// Every variable of `trees`, each once, in the order they first stand.
fn variables<'a>(trees: impl IntoIterator<Item = &'a Syntax>) -> Vec<String> {
    let mut all = Vec::new();
    for tree in trees {
        tree.variables(&mut all);
    }
    let mut seen = BTreeSet::new();
    all.retain(|name| seen.insert(name.clone()));
    all
}

/// `tree` with the term at `place` put in by `by`.
fn replaced(tree: &Syntax, place: &Place, by: Syntax) -> Syntax {
    let Syntax::Application(operator, operand) = tree else {
        return tree.clone();
    };
    let mut operand = operand.clone();
    match place {
        Place::Item(at) => operand.items[*at] = by,
        Place::Term(label) => {
            operand.terms.insert(label.clone(), by);
        }
        Place::Within(_) => return tree.clone(),
    }
    Syntax::Application(operator.clone(), operand)
}

/// The term at `place`.
fn at<'a>(tree: &'a Syntax, place: &Place) -> Option<&'a Syntax> {
    let operand = tree.operand()?;
    match place {
        Place::Item(at) => operand.items.get(*at),
        Place::Term(label) => operand.terms.get(label),
        Place::Within(_) => None,
    }
}

/// Whether a term is an entry: a key and a value, `{?k ?v}`, the key a
/// variable.
fn entry(term: &Syntax) -> bool {
    matches!(term, Syntax::Map(pair) if matches!(pair.as_slice(), [(Syntax::Variable(_), _)]))
}

/// Asking a query is written `(select …)`; what `(query …)` written the
/// old way, as a question, is refused with.
fn asks(tree: &Syntax) -> Error {
    Error::Refused(format!(
        "{tree} asks, and asking is written `(select …)`: `(query …)` defines a query, a head \
         that says under `is:` what it answers, `(query (todo/card ?t is: ?card) …)`, and the \
         conditions it answers by"
    ))
}

impl Expander {
    /// What the forms of the query layer are: a definition kept, a
    /// question of a query analyzed, and the refusals of `distinct`
    /// and of a query read where rows are. `None` for any other tree.
    pub(super) fn query_forms(&mut self, tree: &Syntax) -> Result<Option<Vec<Syntax>>, Error> {
        match tree.applies() {
            Some("query") => {
                self.define(tree)?;
                Ok(Some(Vec::new()))
            }
            Some("select") => {
                if let Some(found) = collects_in(tree).first() {
                    let found = (*found).clone();
                    return self.about(&found, |_| {
                        Err(Error::Refused(format!(
                            "{found} stands in what is asked: the whole of a field is collected \
                             in a query's body, `(query (todo/card ?t is: ?card) … (todo/tag ?t \
                             tag: (distinct ?tags)) …)`, and the query is asked"
                        )))
                    });
                }
                match items(tree) {
                    [call]
                        if call
                            .applies()
                            .is_some_and(|name| self.queries.contains_key(name)) =>
                    {
                        let call = call.clone();
                        self.about(&call, |this| this.selected(&call))
                            .map(|selected| Some(vec![selected]))
                    }
                    parts
                        if parts.iter().any(|part| {
                            part.applies()
                                .is_some_and(|name| self.queries.contains_key(name))
                        }) =>
                    {
                        Err(Error::Refused(format!(
                            "{tree} asks a query with something beside it: a query is asked \
                             alone, `(select (todo/card ?t is: ?card))`, and its conditions are \
                             in its body"
                        )))
                    }
                    _ => Ok(None),
                }
            }
            Some("view") => Err(Error::Refused(format!(
                "{tree}: a view is a query whose answer is markup, `(query (todo/row ?t is: \
                 ?row) (todo ?t title: ?title ...) (view ?row [:li ?title]))`, and a view in a \
                 template is a query collected, `(todo/chip ?t is: (distinct ?chips))`"
            ))),
            Some(word @ ("rule" | "concept" | "assert" | "retract")) => {
                let word = word.to_string();
                // A write's head that collects is a write of the whole.
                let head = items(tree).first();
                let written = match word.as_str() {
                    "assert" | "retract" => head,
                    _ => head.filter(|head| matches!(head.applies(), Some("assert" | "retract"))),
                };
                if let Some(found) = written.and_then(|head| collects_in(head).first().copied()) {
                    let found = found.clone();
                    return self.about(&found, |_| {
                        Err(Error::Refused(format!(
                            "{found} writes the whole of a field: a write goes through one \
                             entry, `(assert (notebook/blocks ?n block: {{\"N3\" block:x}}))`, \
                             and the whole is not written"
                        )))
                    });
                }
                if let Some(found) = collects_in(tree).first() {
                    let found = (*found).clone();
                    let why = if word == "concept" {
                        "a concept maps facts both ways, and the whole of a field is no fact"
                    } else {
                        "a rule's conclusion is read by rules, so a fold in one could feed itself"
                    };
                    return self.about(&found, |_| {
                        Err(Error::Refused(format!(
                            "{found} stands in a {word}, and distinct stands only in a query: \
                             {why}"
                        )))
                    });
                }
                if word == "concept"
                    && let Some(call) = items(tree).iter().skip(1).find(|line| {
                        line.applies()
                            .is_some_and(|name| self.queries.contains_key(name))
                    })
                {
                    let call = call.clone();
                    return self.about(&call, |this| Err(this.read_where_rows_are(&call)));
                }
                Ok(None)
            }
            _ => Ok(None),
        }
    }

    /// What a query applied in a rule or a concept is refused with.
    pub(super) fn read_where_rows_are(&self, call: &Syntax) -> Error {
        Error::Refused(format!(
            "{call} applies the query {}: a query's answer is read by whoever asks, `(select …)`, \
             and by a query, never by a rule or a concept, which give rows",
            call.applies().unwrap_or_default()
        ))
    }

    /// Keep a query's definition, once it is one that can be answered.
    fn define(&mut self, tree: &Syntax) -> Result<(), Error> {
        let [head, body @ ..] = items(tree) else {
            return Err(asks(tree));
        };
        if body.is_empty() {
            return Err(asks(tree));
        }
        // A query's name is a name: one applied as an entity, `(a:b ?x
        // is: ?v)`, names none.
        if let Syntax::Application(operator, operand) = head
            && let Syntax::Constant(_) = &**operator
            && operand.terms.contains_key("is")
        {
            return Err(crate::syntax::undeclarable(
                head,
                "query",
                &operator.to_string(),
            ));
        }
        let (Some(name), Some(operand)) = (head.applies(), head.operand()) else {
            return Err(asks(tree));
        };
        // A domain or a stored attribute is read, not defined.
        match crate::syntax::named(name) {
            crate::syntax::Named::Declarable
                if operand.terms.contains_key("is") && crate::syntax::declares(name) => {}
            crate::syntax::Named::Declarable if operand.terms.contains_key("is") => {
                return Err(crate::syntax::undeclarable(head, "query", name));
            }
            crate::syntax::Named::Domain | crate::syntax::Named::Attribute => {
                return Err(crate::syntax::undeclarable(head, "query", name));
            }
            _ => return Err(asks(tree)),
        }
        // A field it declares is a declared name too.
        if let Some(refused) = operand
            .terms
            .keys()
            .find_map(|label| crate::syntax::unspelled_field(head, label))
        {
            return Err(refused);
        }
        let name = name.to_string();
        // A concept another form of the document defines under this name
        // is refused naming both, whichever comes first.
        if self.defining.contains_key(&format!("concept {name}")) {
            self.defines(format!("concept {name}"), &name)?;
        }
        // A query's name is one relation's, and a second definition of
        // it is one more way to derive its rows, as a second rule of one
        // head is: kept beside the first, in one document or across
        // several. One written again as it was is the same definition.
        self.defining
            .entry(format!("query {name}"))
            .or_insert(self.tree);
        if self.concepts.contains(&name) {
            return Err(Error::Refused(format!(
                "{head}: {name} is a concept, and a query is named apart from what it reads"
            )));
        }
        if operand.items.len() > 1 {
            return Err(Error::Refused(format!(
                "{head} names more than one entity: a query's head is a concept's"
            )));
        }
        let body = self.body(&name, body)?;
        self.safe(head, &body)?;
        // It answers, as far as walking it can tell: every read in it
        // expands, and every query it calls is known.
        let definitions = self.queries.entry(name.clone()).or_default();
        if definitions.contains(tree) {
            return Ok(());
        }
        definitions.push(tree.clone());
        let checked = self.analyzed(&name, &mut Vec::new());
        if let Err(error) = checked {
            if let Some(definitions) = self.queries.get_mut(&name) {
                definitions.pop();
                if definitions.is_empty() {
                    self.queries.remove(&name);
                }
            }
            return Err(error);
        }
        self.declared += 1;
        Ok(())
    }

    /// A query's body sorted: what every answer needs, what collects,
    /// and what each variable `is`.
    fn body(&mut self, name: &str, conditions: &[Syntax]) -> Result<Body, Error> {
        let mut body = Body::default();
        for condition in conditions {
            self.about(condition, |this| this.sort(name, condition, &mut body))?;
        }
        Ok(body)
    }

    fn sort(&mut self, name: &str, condition: &Syntax, body: &mut Body) -> Result<(), Error> {
        match condition.applies() {
            Some("is") => {
                let (Some(operand), [Syntax::Variable(target), shape]) =
                    (condition.operand(), items(condition))
                else {
                    return Err(Error::Refused(format!(
                        "{condition}: `is` says what a variable is, `(is ?card {{:title ?title}})`"
                    )));
                };
                if !operand.terms.is_empty() {
                    return Err(Error::Refused(format!(
                        "{condition}: `is` says what a variable is, `(is ?card {{:title ?title}})`"
                    )));
                }
                let shape = self.within(shape, body)?;
                functions(&shape)?;
                body.shapes.push((target.clone(), shape));
                return Ok(());
            }
            Some("view") => {
                let (Some(operand), [Syntax::Variable(target), template]) =
                    (condition.operand(), items(condition))
                else {
                    return Err(Error::Refused(format!(
                        "{condition}: `view` says a variable is markup, `(view ?row [:li ?title])`"
                    )));
                };
                if !operand.terms.is_empty() {
                    return Err(Error::Refused(format!(
                        "{condition}: `view` says a variable is markup, `(view ?row [:li ?title])`"
                    )));
                }
                if body.view.is_some() {
                    return Err(Error::Refused(format!(
                        "{condition}: a query's answer is markup once; a part of it is a query of \
                         its own, collected"
                    )));
                }
                crate::view::shape(template)?;
                body.view = Some((target.clone(), template.clone()));
                return Ok(());
            }
            Some("unless") => {
                if let Some(found) = collects_in(condition).first() {
                    return Err(Error::Refused(format!(
                        "{found} stands under `unless`, which binds nothing: the whole of a \
                         field is collected by a read of its own"
                    )));
                }
                body.required.push(condition.clone());
                return Ok(());
            }
            _ => {}
        }
        let Some(called) = condition.applies() else {
            return Err(Error::Refused(format!(
                "{condition} is not a condition: a query's body holds reads, calls, and `(is ?x \
                 shape)`"
            )));
        };
        let call = self.queries.contains_key(called) || called == name;
        if called == name {
            return Err(Error::Refused(format!(
                "{condition}: the query {name} calls itself, and a query that calls itself is \
                 not answered yet"
            )));
        }
        let operand = condition.operand().cloned().unwrap_or_default();
        let mut places: Vec<(Place, String)> = Vec::new();
        for (index, item) in operand.items.iter().enumerate() {
            if let Some(target) = collected(item) {
                places.push((Place::Item(index), target?.to_string()));
            }
        }
        for (label, term) in &operand.terms {
            if let Some(target) = collected(term) {
                places.push((Place::Term(label.clone()), target?.to_string()));
            }
        }
        let all = collects_in(condition);
        if all.len() > places.len() {
            return Err(Error::Refused(format!(
                "{} stands inside a term: distinct is a term of a read, `(todo/tag ?t tag: \
                 (distinct ?tags))`",
                all[0]
            )));
        }
        match places.as_slice() {
            [] if call => body.calls.push(condition.clone()),
            [] => body.required.push(condition.clone()),
            [(place, target)] => body.collects.push(Collecting {
                target: target.clone(),
                condition: condition.clone(),
                place: place.clone(),
                call,
            }),
            _ => {
                return Err(Error::Refused(format!(
                    "{condition} collects more than one of its terms: a read collects one, and \
                     the others are what it is grouped by"
                )));
            }
        }
        Ok(())
    }

    /// `shape` with each `(distinct ITEM READ)` in it put in by a variable
    /// of its own, the whole of what the read gives as ITEM, and the read
    /// kept as a collect of `body`. The read is the distinct's own, so its
    /// scope is on the page: a variable bound outside it correlates, one
    /// first bound in it is its own (checked in `safe`).
    fn within(&mut self, shape: &Syntax, body: &mut Body) -> Result<Syntax, Error> {
        if shape.applies() == Some(DISTINCT) {
            let operand = shape.operand().cloned().unwrap_or_default();
            match operand.items.as_slice() {
                [item, read] if operand.terms.is_empty() => {
                    let pair = matches!(item, Syntax::Variable(_))
                        || matches!(item, Syntax::Map(entries)
                            if matches!(entries.as_slice(),
                                [(Syntax::Variable(_), Syntax::Variable(_))]));
                    if !pair {
                        return Err(Error::Refused(format!(
                            "{shape}: distinct collects a variable or one entry of two, \
                             `(distinct {{?k ?b}} (notebook/blocks ?n key: ?k block: ?b))`"
                        )));
                    }
                    let Some(called) = read.applies() else {
                        return Err(Error::Refused(format!(
                            "{shape}: what distinct collects from is one read, `(notebook/blocks \
                             ?n key: ?k block: ?b)`"
                        )));
                    };
                    if read.is_formula() || matches!(called, "is" | "view" | "unless") {
                        return Err(Error::Refused(format!(
                            "{shape}: what distinct collects from is one read, `(notebook/blocks \
                             ?n key: ?k block: ?b)`"
                        )));
                    }
                    if self.queries.contains_key(called) {
                        return Err(Error::Unsupported(format!(
                            "{shape} collects from the query {called}: a query is collected by \
                             its answer, `({called} … is: (distinct ?x))`"
                        )));
                    }
                    let mut wanted = Vec::new();
                    item.variables(&mut wanted);
                    let mut read_names = Vec::new();
                    read.variables(&mut read_names);
                    if let Some(free) = wanted.iter().find(|name| !read_names.contains(name)) {
                        return Err(Error::Refused(format!(
                            "{shape}: ?{free} is collected and the read does not bind it"
                        )));
                    }
                    let target = format!("[within-{}]", body.collects.len());
                    body.collects.push(Collecting {
                        target: target.clone(),
                        condition: read.clone(),
                        place: Place::Within(item.clone()),
                        call: false,
                    });
                    return Ok(Syntax::Variable(target));
                }
                [_] if operand.terms.is_empty() => {
                    return Err(Error::Refused(format!(
                        "{shape}: in a shape, distinct names the read it collects from, \
                         `(distinct ?b (notebook/blocks ?n key: ?k block: ?b))`; a read's own \
                         field collects with `(notebook/blocks ?n block: (distinct ?b) …)`"
                    )));
                }
                _ => {
                    return Err(Error::Refused(format!(
                        "{shape}: distinct collects from one read: `(distinct {{?k ?b}} \
                         (notebook/blocks ?n key: ?k block: ?b))`"
                    )));
                }
            }
        }
        Ok(match shape {
            Syntax::Application(operator, operand) => {
                let mut operand = operand.clone();
                for item in &mut operand.items {
                    *item = self.within(item, body)?;
                }
                for term in operand.terms.values_mut() {
                    *term = self.within(term, body)?;
                }
                Syntax::Application(operator.clone(), operand)
            }
            Syntax::Map(entries) => Syntax::Map(
                entries
                    .iter()
                    .map(|(key, value)| Ok((key.clone(), self.within(value, body)?)))
                    .collect::<Result<_, Error>>()?,
            ),
            Syntax::Tuple(items) => Syntax::Tuple(
                items
                    .iter()
                    .map(|item| self.within(item, body))
                    .collect::<Result<_, Error>>()?,
            ),
            other => other.clone(),
        })
    }

    /// The safety of a query: what every answer is bound by.
    fn safe(&self, head: &Syntax, body: &Body) -> Result<(), Error> {
        let mut bound: Vec<String> = variables(
            body.required
                .iter()
                .filter(|condition| condition.applies() != Some("unless")),
        );
        bound.extend(variables(&body.calls));
        let entity = items(head).first();
        // An entity only a collecting read names is given by the ask, as
        // a parameter is: checked when asked (`collected_inputs`).
        let given_entity = entity.is_some_and(|entity| {
            body.collects.iter().any(|collect| {
                let mut held = Vec::new();
                replaced(&collect.condition, &collect.place, Syntax::Blank).variables(&mut held);
                matches!(entity, Syntax::Variable(name) if held.contains(name))
            })
        });
        if entity.is_some() && body.required.is_empty() && body.calls.is_empty() && !given_entity {
            return Err(only_collects(head));
        }
        if let Some(Syntax::Variable(name)) = entity
            && !bound.contains(name)
            && !given_entity
        {
            return Err(Error::Refused(format!(
                "{head}: ?{name}, the entity it answers of, is bound by no condition that does \
                 not collect"
            )));
        }
        // A term of the head other than its entity and its answer is a
        // parameter the asker may give: where only a collecting read names
        // it, it is an input, bound by the ask (checked when asked,
        // `collected_inputs`).
        let inputs = inputs(head);
        let mut given = bound.clone();
        for (at, collect) in body.collects.iter().enumerate() {
            let mut held = Vec::new();
            replaced(&collect.condition, &collect.place, Syntax::Blank).variables(&mut held);
            // A read distinct collects from in a shape: what it first binds
            // is its own, and used nowhere else.
            if let Place::Within(_) = &collect.place {
                let mut outside = Vec::new();
                head.variables(&mut outside);
                for condition in body.required.iter().chain(&body.calls) {
                    condition.variables(&mut outside);
                }
                for (other, each) in body.collects.iter().enumerate() {
                    if other != at {
                        each.condition.variables(&mut outside);
                    }
                }
                for (_, shape) in &body.shapes {
                    shape.variables(&mut outside);
                }
                if let Some((_, template)) = &body.view {
                    template.variables(&mut outside);
                }
                if let Some(local) = held
                    .iter()
                    .find(|name| !bound.contains(name) && outside.contains(name))
                {
                    return Err(Error::Refused(format!(
                        "?{local} is first bound in {}, which distinct collects from, and is that \
                         read's own: it is used outside it",
                        collect.condition
                    )));
                }
                given.push(collect.target.clone());
                continue;
            }
            if let Some(free) = held
                .iter()
                .find(|name| !bound.contains(name) && !inputs.contains(name))
            {
                return Err(Error::Refused(format!(
                    "{} collects, and a read that collects binds nothing and keeps no row from \
                     being an answer: so ?{free} in it is bound by a condition that does not \
                     collect, or is a constant or `_`",
                    collect.condition
                )));
            }
            if bound.contains(&collect.target) || given.contains(&collect.target) {
                return Err(Error::Refused(format!(
                    "{}: ?{} is the whole of a field, and is bound by nothing else",
                    collect.condition, collect.target
                )));
            }
            given.push(collect.target.clone());
            // An input the read names is given by the ask.
            given.extend(
                held.iter()
                    .filter(|name| inputs.contains(name) && !given.contains(name))
                    .cloned()
                    .collect::<Vec<_>>(),
            );
        }
        for (target, shape) in &body.shapes {
            let mut held = Vec::new();
            shape.variables(&mut held);
            if let Some(free) = held.iter().find(|name| !given.contains(name)) {
                return Err(Error::Refused(format!(
                    "(is ?{target} {shape}): ?{free} is bound by nothing the query says"
                )));
            }
            given.push(target.clone());
        }
        if let Some((target, template)) = &body.view {
            // Read under the policy of the display its head writes; a
            // display the ask gives is read under its policy where the
            // view is laid out.
            let node = match crate::view::policy::display_of(head) {
                Some(display) => crate::view::template(template, &display, &self.policies)?,
                None => crate::view::shape(template)?,
            };
            if let Some(free) = crate::view::variables(&node)
                .into_iter()
                .find(|name| !given.iter().any(|bound| bound == name))
            {
                return Err(Error::Refused(format!(
                    "(view ?{target} …) holds ?{free}, which no condition of the query binds"
                )));
            }
            self.events(&node)?;
            // Markup holds a query whose answer is markup, collected, or
            // a count: the whole of a read is no markup.
            let held = crate::view::variables(&node);
            // A count a view shows is no level of the engine's nested
            // fold yet, and the view is kept by those alone.
            if let Some((count, shape)) = body
                .shapes
                .iter()
                .find(|(target, shape)| shape.applies() == Some(COUNT) && held.contains(target))
            {
                return Err(Error::Unsupported(format!(
                    "(view ?{target} …) shows ?{count}, which is {shape}: a count in a view is not \
                     kept by the engine's frames yet (design/views/plan.md, \"Gaps of the \
                     lowering\"); count it in a query of its own and select that"
                )));
            }
            if let Some(collect) = body
                .collects
                .iter()
                .find(|collect| !collect.call && held.contains(&collect.target))
            {
                let name = collect.condition.applies().unwrap_or_default();
                let what = match self.concepts.contains(name) {
                    true => format!("{name} is a concept, and its read is no markup"),
                    false => format!("no document defines a query {name}"),
                };
                return Err(Error::Refused(format!(
                    "{}: (view ?{target} …) holds ?{} in its markup, the whole of a read, and \
                     markup holds a query whose answer is markup, collected: {what}",
                    collect.condition, collect.target
                )));
            }
            given.push(target.clone());
        }
        let mut held = Vec::new();
        head.variables(&mut held);
        if let Some(free) = held.iter().find(|name| !given.contains(name)) {
            return Err(Error::Refused(format!(
                "{head}: ?{free} is bound by nothing the query says"
            )));
        }
        Ok(())
    }

    /// Every event of a template posts a declared command, with every
    /// field of it and no other.
    fn events(&self, node: &crate::view::Node) -> Result<(), Error> {
        for event in crate::view::events(node) {
            let commands: Vec<&Signature> = self
                .commands
                .keys()
                .filter(|signature| signature.name == event.command)
                .collect();
            if commands.is_empty() {
                return Err(Error::Refused(format!(
                    ":on/{} posts {}, which is no command declared",
                    event.kind, event.command
                )));
            }
            let given: BTreeSet<String> = event
                .fields
                .iter()
                .map(|(label, _)| label.clone())
                .collect();
            // The command of that name whose fields the event gives, of
            // however many there are.
            if let Some(declared) = commands
                .iter()
                .find(|declared| declared.parameters == given)
            {
                self.written_typed(event, declared)?;
            } else if let Some(declared) = commands.first() {
                return Err(Error::Refused(format!(
                    ":on/{} posts {} with {}: an event gives every field of its command and no \
                     other, {}",
                    event.kind,
                    event.command,
                    given.iter().cloned().collect::<Vec<_>>().join(" "),
                    declared
                        .parameters
                        .iter()
                        .cloned()
                        .collect::<Vec<_>>()
                        .join(" ")
                )));
            }
        }
        Ok(())
    }

    /// Each value `event` writes, checked against the type `declared`
    /// declares for its field: a value of another type is refused, naming
    /// the field, the type and the value. An integer is taken for a
    /// `:float`.
    fn written_typed(&self, event: &crate::view::Event, declared: &Signature) -> Result<(), Error> {
        for (label, input) in &event.fields {
            let crate::view::Input::Value(Syntax::Constant(value)) = input else {
                continue;
            };
            let Some(word) = self.declared_type(declared, label) else {
                continue;
            };
            use dialog_corpus::Value;
            let fits = matches!(
                (word.as_str(), value),
                ("text", Value::String(_))
                    | ("natural", Value::UnsignedInt(_))
                    | ("integer", Value::SignedInt(_) | Value::UnsignedInt(_))
                    | (
                        "float",
                        Value::Float(_) | Value::UnsignedInt(_) | Value::SignedInt(_)
                    )
                    | ("boolean", Value::Boolean(_))
                    | ("entity", Value::Entity(_))
                    | ("bytes", Value::Bytes(_))
                    | ("symbol", Value::Symbol(_))
            );
            if !fits {
                return Err(Error::Refused(format!(
                    ":on/{} posts {}: `{label}:` is declared :{word}, and the event writes {}",
                    event.kind,
                    event.command,
                    Syntax::Constant(value.clone())
                )));
            }
        }
        Ok(())
    }

    /// `template` with each path an event reads written inside the type
    /// its command declares for the field it fills,
    /// `stars: (natural: .detail.stars)`, so what a page reads is typed
    /// when the event fires (`view::typed`). A path already written
    /// inside a type is given the declared one.
    fn typed_paths(&self, template: &Syntax) -> Result<Syntax, Error> {
        Ok(match template {
            Syntax::Tuple(items) => Syntax::Tuple(
                items
                    .iter()
                    .map(|item| self.typed_paths(item))
                    .collect::<Result<_, _>>()?,
            ),
            Syntax::Map(entries) => Syntax::Map(
                entries
                    .iter()
                    .map(|(key, value)| {
                        let event =
                            matches!(key, Syntax::Reference(name) if name.starts_with("on/"));
                        Ok((
                            key.clone(),
                            match event {
                                true => self.typed_event(value)?,
                                false => self.typed_paths(value)?,
                            },
                        ))
                    })
                    .collect::<Result<_, Error>>()?,
            ),
            other => other.clone(),
        })
    }

    /// An event's binding, `(command field: term …)`, its paths typed.
    fn typed_event(&self, binding: &Syntax) -> Result<Syntax, Error> {
        let (Some(name), Syntax::Application(operator, operand)) = (binding.applies(), binding)
        else {
            return Ok(binding.clone());
        };
        let given: BTreeSet<String> = operand.terms.keys().cloned().collect();
        let Some(declared) = self
            .commands
            .keys()
            .find(|signature| signature.name == name && signature.parameters == given)
        else {
            return Ok(binding.clone());
        };
        let mut terms = operand.terms.clone();
        for (label, term) in terms.iter_mut() {
            let path = match &*term {
                Syntax::Reference(path) if path.starts_with('.') => term.clone(),
                Syntax::Application(_, inner) => match inner.items.as_slice() {
                    [path @ Syntax::Reference(_)] if inner.terms.is_empty() => path.clone(),
                    _ => continue,
                },
                _ => continue,
            };
            if let Some(word) = self.declared_type(declared, label) {
                *term = super::wrap(&word, path)?;
            }
        }
        Ok(Syntax::Application(
            operator.clone(),
            Parameters {
                items: operand.items.clone(),
                terms,
            },
        ))
    }

    /// The type a concept's declaration gives the field `label`, `natural`
    /// for `as: :natural`; none where it gives none.
    fn declared_type(&self, declared: &Signature, label: &str) -> Option<String> {
        let rule = self
            .syntax
            .iter()
            .find(|rule| rule.signature.as_ref() == Some(declared))?;
        let Some(Syntax::Variable(variable)) = rule.pattern.operand()?.terms.get(label) else {
            return None;
        };
        let super::Answer::Syntax(template) = &rule.answer else {
            return None;
        };
        typed_in(template, variable)
    }

    /// `(select CALL)` of a query: the query and every query it reaches,
    /// analyzed.
    fn selected(&mut self, call: &Syntax) -> Result<Syntax, Error> {
        let name = call.applies().unwrap_or_default().to_string();
        // What the call gives by value is put into the query it asks,
        // so its reads are of that and not of every answer: one card is
        // not every card. A query whose answer is markup is asked the
        // same way: its head's parameter names are its parameters too.
        // Each definition is given what the call gives by its own head.
        let written = self.queries.get(&name).cloned();
        if let Some(trees) = &written {
            let given: Vec<Syntax> = trees
                .iter()
                .map(|tree| {
                    // What the body builds, `(is ?v …)`, `(view ?v …)` or
                    // `(distinct ?v)`, is not read, so a value given for it
                    // is no read's to take: the call's own terms check it
                    // against what was built.
                    let built = built(tree);
                    let mut given = bound_by(call, items(tree).first());
                    given.retain(|variable, _| !built.contains(variable));
                    if given.is_empty() {
                        tree.clone()
                    } else {
                        crate::pattern::replaced(tree, &given)
                    }
                })
                .collect();
            self.queries.insert(name.clone(), given);
        }
        let mut reached = Vec::new();
        let asking = std::mem::replace(&mut self.asking, true);
        let analyzed = self.analyzed(&name, &mut reached);
        self.asking = asking;
        if let Some(trees) = written {
            self.queries.insert(name.clone(), trees);
        }
        analyzed?;
        let mut parts = vec![call.clone()];
        parts.extend(reached.into_iter().map(|(_, analyzed)| analyzed));
        Ok(apply(SELECTED, parts))
    }

    /// The analyzed tree of the query `name`, added to `reached` with the
    /// analyzed trees of the queries it calls, each once. A query met
    /// again on the way to itself is refused.
    fn analyzed(&mut self, name: &str, reached: &mut Vec<(String, Syntax)>) -> Result<(), Error> {
        self.reach(name, reached, &mut Vec::new())
    }

    fn reach(
        &mut self,
        name: &str,
        reached: &mut Vec<(String, Syntax)>,
        path: &mut Vec<String>,
    ) -> Result<(), Error> {
        if path.iter().any(|on| on == name) {
            path.push(name.to_string());
            return Err(Error::Refused(format!(
                "the query {name} calls itself, through {}: a query that calls itself is not \
                 answered yet",
                path.join(" and ")
            )));
        }
        if reached.iter().any(|(done, _)| done == name) {
            return Ok(());
        }
        let trees = self
            .queries
            .get(name)
            .cloned()
            .ok_or_else(|| Error::Unknown(name.to_string()))?;
        // A query is the union of its definitions: each is analyzed as
        // it is written, and every one is reached.
        for tree in &trees {
            self.reach_one(name, tree, reached, path)?;
        }
        Ok(())
    }

    /// One definition of the query `name`, analyzed and added to
    /// `reached` after the queries it calls.
    fn reach_one(
        &mut self,
        name: &str,
        tree: &Syntax,
        reached: &mut Vec<(String, Syntax)>,
        path: &mut Vec<String>,
    ) -> Result<(), Error> {
        let [head, conditions @ ..] = items(tree) else {
            return Err(asks(tree));
        };
        let head = head.clone();
        let body = self.body(name, conditions)?;
        if self.asking {
            collected_inputs(&head, &body)?;
        }
        path.push(name.to_string());
        for called in body.calls.iter().chain(
            body.collects
                .iter()
                .filter(|collect| collect.call)
                .map(|collect| &collect.condition),
        ) {
            let callee = called.applies().unwrap_or_default().to_string();
            self.reach(&callee, reached, path)?;
        }
        path.pop();
        let mut parts = vec![head.clone()];
        if !body.required.is_empty() {
            let columns = variables(
                body.required
                    .iter()
                    .filter(|condition| condition.applies() != Some("unless")),
            );
            let rules = self.reported(&columns, &body.required)?;
            let mut required = vec![Syntax::Tuple(
                columns.iter().cloned().map(Syntax::Variable).collect(),
            )];
            required.extend(rules);
            parts.push(apply("required", required));
        }
        for call in &body.calls {
            parts.push(apply("call", vec![call.clone()]));
        }
        let outer: Vec<String> = {
            let mut outer = variables(
                body.required
                    .iter()
                    .filter(|condition| condition.applies() != Some("unless")),
            );
            outer.extend(variables(&body.calls));
            outer
        };
        for (index, collect) in body.collects.iter().enumerate() {
            // A read distinct collects from in a shape: its rows, grouped
            // by what it shares with the rest, each giving the item.
            if let Place::Within(item) = &collect.place {
                let mut read = Vec::new();
                collect.condition.variables(&mut read);
                let mut columns: Vec<String> = read
                    .iter()
                    .filter(|name| outer.contains(name))
                    .cloned()
                    .collect();
                columns.dedup();
                let mut wanted = Vec::new();
                item.variables(&mut wanted);
                for name in wanted {
                    if !columns.contains(&name) {
                        columns.push(name);
                    }
                }
                let rules = self.about(&collect.condition, |this| {
                    this.reported(&columns, std::slice::from_ref(&collect.condition))
                })?;
                let mut rows = vec![Syntax::Tuple(
                    columns.iter().cloned().map(Syntax::Variable).collect(),
                )];
                rows.extend(rules);
                parts.push(apply(
                    COLLECT,
                    vec![
                        Syntax::Variable(collect.target.clone()),
                        item.clone(),
                        apply("rows", rows),
                    ],
                ));
                continue;
            }
            let keyed = if collect.call {
                let callee = collect.condition.applies().unwrap_or_default();
                // Collected through a call, an entry is an entry in some
                // definition's head: the callee's definitions agree on
                // it, as their heads are one relation's.
                self.queries
                    .get(callee)
                    .into_iter()
                    .flatten()
                    .filter_map(|tree| items(tree).first())
                    .any(|head| at(head, &collect.place).is_some_and(entry))
            } else {
                // A concept's field is a value: its key, where it has
                // one, is a field of its own, and an entry is collected by
                // naming the read, `(distinct {?k ?b} (read …))`.
                false
            };
            let item = if keyed {
                Syntax::Map(vec![(
                    Syntax::Variable(format!("[collect-{index}-key]")),
                    Syntax::Variable(format!("[collect-{index}-value]")),
                )])
            } else {
                Syntax::Variable(format!("[collect-{index}]"))
            };
            let condition = replaced(&collect.condition, &collect.place, item.clone());
            let source = if collect.call {
                apply("call", vec![condition])
            } else {
                let mut shared = Vec::new();
                replaced(&collect.condition, &collect.place, Syntax::Blank).variables(&mut shared);
                let mut columns = variables(std::iter::once(&Syntax::Tuple(
                    shared.into_iter().map(Syntax::Variable).collect(),
                )));
                columns.extend(variables([&item]));
                // A refusal says the read as its author wrote it, never
                // the variable the compiler put where it collects.
                let rewritten = condition.to_string();
                let made = item.to_string();
                let written = collect.condition.to_string();
                let term = at(&collect.condition, &collect.place)
                    .map(|term| term.to_string())
                    .unwrap_or_default();
                let rules = self
                    .about(&collect.condition, |this| {
                        this.reported(&columns, std::slice::from_ref(&condition))
                    })
                    .map_err(|error| {
                        error.said(&|text| text.replace(&rewritten, &written).replace(&made, &term))
                    })?;
                let mut rows = vec![Syntax::Tuple(
                    columns.iter().cloned().map(Syntax::Variable).collect(),
                )];
                rows.extend(rules);
                apply("rows", rows)
            };
            parts.push(apply(
                COLLECT,
                vec![Syntax::Variable(collect.target.clone()), item, source],
            ));
        }
        for (target, shape) in &body.shapes {
            parts.push(apply(
                "is",
                vec![Syntax::Variable(target.clone()), shape.clone()],
            ));
        }
        if let Some((target, template)) = &body.view {
            parts.push(apply(
                "view",
                vec![
                    Syntax::Variable(target.clone()),
                    self.typed_paths(template)?,
                ],
            ));
        }
        reached.push((name.to_string(), apply("query", parts)));
        Ok(())
    }

    /// The primitive rules that report what `conditions` bind, a column a
    /// variable of `columns` in order, `c0` and on, under the entity the
    /// conditions are about; with more than one column beside it, as one
    /// record under [`ROW_FIELD`] too.
    fn reported(
        &mut self,
        columns: &[String],
        conditions: &[Syntax],
    ) -> Result<Vec<Syntax>, Error> {
        if columns.is_empty() {
            return Err(Error::Unsupported(format!(
                "{}: conditions that bind no variable are a check, and a query of one is not \
                 built yet",
                conditions
                    .iter()
                    .map(Syntax::to_string)
                    .collect::<Vec<_>>()
                    .join(" ")
            )));
        }
        let mut terms: BTreeMap<String, Syntax> = columns
            .iter()
            .enumerate()
            .map(|(at, name)| (format!("c{at}"), Syntax::Variable(name.clone())))
            .collect();
        // A row is reported under the entity its reads are about, so a
        // change to that entity's facts is maintained for that entity
        // alone. Each column is a field. Where more than one column is
        // not the entity, two rows of one entity could be read crossed,
        // a field of one beside a field of the other, so the row is
        // also one record, which is one value and keeps them together.
        let about = about(conditions)
            .filter(|about| matches!(about, Syntax::Variable(name) if columns.contains(name)));
        let rule = match about {
            Some(about) => {
                if columns.len() > 2 {
                    terms.insert(
                        ROW_FIELD.into(),
                        Syntax::Map(
                            columns
                                .iter()
                                .enumerate()
                                .map(|(at, name)| {
                                    (
                                        Syntax::Reference(format!("c{at}")),
                                        Syntax::Variable(name.clone()),
                                    )
                                })
                                .collect(),
                        ),
                    );
                }
                let mut parts = vec![apply(
                    "report",
                    vec![Syntax::Application(
                        Box::new(Syntax::Reference(ROW.into())),
                        Parameters {
                            items: vec![about],
                            terms,
                        },
                    )],
                )];
                parts.extend(conditions.iter().cloned());
                apply("rule", parts)
            }
            // Reads of no entity a variable names: the row is told apart
            // by an entity made of all its values.
            None => {
                let row = Syntax::Variable(ROW_ENTITY.into());
                let head = apply(
                    "report",
                    vec![Syntax::Application(
                        Box::new(Syntax::Reference(ROW.into())),
                        Parameters {
                            items: vec![row.clone()],
                            terms: terms.clone(),
                        },
                    )],
                );
                let mut parts = vec![head];
                parts.extend(conditions.iter().cloned());
                parts.push(Syntax::Application(
                    Box::new(Syntax::Reference("id".into())),
                    Parameters {
                        items: vec![row],
                        terms,
                    },
                ));
                apply("rule", parts)
            }
        };
        let mut rules = Vec::new();
        self.each(&rule, &mut rules)?;
        // Read through several definitions, each is a rule of its own;
        // they are told they report one part, so that they derive one
        // relation, and one query reads every row of the part.
        if rules.len() > 1 {
            let part = Syntax::Constant(crate::data::text(rule.reference()?.to_string()));
            rules = rules.iter().map(|each| parted(each, &part)).collect();
        }
        Ok(rules)
    }
}

/// A primitive rule that reports a query's row, with the row naming
/// `part`.
fn parted(rule: &Syntax, part: &Syntax) -> Syntax {
    let mut rule = rule.clone();
    if let Syntax::Application(_, operand) = &mut rule
        && let Some(Syntax::Application(_, report)) = operand.items.first_mut()
        && let Some(Syntax::Application(_, row)) = report.items.first_mut()
    {
        row.terms.insert(PART.into(), part.clone());
    }
    rule
}

/// The entity a query's conditions are about: the variable most of the
/// reads among them are of, the first of those that tie. A read is a
/// concept, an attribute or a domain applied to its entity first.
fn about(conditions: &[Syntax]) -> Option<Syntax> {
    let mut counted: Vec<(String, usize)> = Vec::new();
    for condition in conditions {
        if condition.is_formula() || condition.applies().is_none() {
            continue;
        }
        if let Some(Syntax::Variable(entity)) = items(condition).first() {
            match counted.iter_mut().find(|(name, _)| name == entity) {
                Some((_, count)) => *count += 1,
                None => counted.push((entity.clone(), 1)),
            }
        }
    }
    let most = counted.iter().map(|(_, count)| *count).max()?;
    counted
        .into_iter()
        .find(|(_, count)| *count == most)
        .map(|(name, _)| Syntax::Variable(name))
}

/// The head's variables a call gives a value for: its entity and each
/// field, where the call writes a constant.
fn bound_by(call: &Syntax, head: Option<&Syntax>) -> BTreeMap<String, Syntax> {
    let mut given = BTreeMap::new();
    let (Some(wanted), Some(own)) = (call.operand(), head.and_then(Syntax::operand)) else {
        return given;
    };
    let mut pair = |term: &Syntax, own: &Syntax| {
        if let (Syntax::Constant(_), Syntax::Variable(variable)) = (term, own) {
            given.insert(variable.clone(), term.clone());
        }
    };
    for (term, own) in wanted.items.iter().zip(&own.items) {
        pair(term, own);
    }
    for (label, term) in &wanted.terms {
        if let Some(own) = own.terms.get(label) {
            pair(term, own);
        }
    }
    given
}

/// What a query of an entity whose body only collects is refused with
/// where nothing gives the entity.
fn only_collects(head: &Syntax) -> Error {
    Error::Refused(format!(
        "{head} answers of an entity and its body only collects: nothing says which entities it \
         answers for. Ask it of one, a read that does not collect says that, or a query of no \
         entity, `(query (table/directory is: ?d) …)`, answers once"
    ))
}

/// Refuse, when a query is asked, a collecting read one of whose terms
/// is an input the ask left unbound: an input stands where the ask's
/// constants were put in, so a variable still there is given by nothing.
fn collected_inputs(head: &Syntax, body: &Body) -> Result<(), Error> {
    let mut bound: Vec<String> = variables(
        body.required
            .iter()
            .filter(|condition| condition.applies() != Some("unless")),
    );
    bound.extend(variables(&body.calls));
    let inputs = inputs(head);
    if let Some(Syntax::Variable(entity)) = items(head).first()
        && !bound.contains(entity)
        && body.collects.iter().any(|collect| {
            let mut held = Vec::new();
            replaced(&collect.condition, &collect.place, Syntax::Blank).variables(&mut held);
            held.contains(entity)
        })
    {
        return Err(only_collects(head));
    }
    for collect in &body.collects {
        let mut held = Vec::new();
        replaced(&collect.condition, &collect.place, Syntax::Blank).variables(&mut held);
        if let Some(free) = held
            .iter()
            .find(|name| inputs.contains(name) && !bound.contains(name))
        {
            let label = head
                .operand()
                .and_then(|operand| {
                    operand.terms.iter().find_map(|(label, term)| {
                        matches!(term, Syntax::Variable(name) if name == free).then_some(label)
                    })
                })
                .cloned()
                .unwrap_or_default();
            return Err(Error::Refused(format!(
                "{} collects, and ?{free} in it is `{label}:` of {head}, which the ask gives: \
                 ask with `{label}:` bound",
                collect.condition
            )));
        }
    }
    Ok(())
}

/// The variables of `head`'s entity and of its terms other than its
/// answer, `is:`: the parameters an asker may give.
fn inputs(head: &Syntax) -> Vec<String> {
    let mut inputs = Vec::new();
    if let Some(Syntax::Variable(entity)) = items(head).first() {
        inputs.push(entity.clone());
    }
    if let Some(operand) = head.operand() {
        for (label, term) in &operand.terms {
            if label != "is" {
                term.variables(&mut inputs);
            }
        }
    }
    inputs
}

/// The variables a query's body builds rather than reads: the target
/// of each `(is ?v …)` and `(view ?v …)`, and each `(distinct ?v)`.
fn built(tree: &Syntax) -> BTreeSet<String> {
    let mut built = BTreeSet::new();
    for condition in items(tree).iter().skip(1) {
        if matches!(condition.applies(), Some("is" | "view"))
            && let Some(Syntax::Variable(target)) = items(condition).first()
        {
            built.insert(target.clone());
        }
    }
    for found in collects_in(tree) {
        if let Some(Syntax::Variable(target)) = items(found).first() {
            built.insert(target.clone());
        }
    }
    built
}

/// Refuse a function of what was collected other than `count`.
fn functions(shape: &Syntax) -> Result<(), Error> {
    match shape {
        Syntax::Application(_, operand) => {
            if shape.applies() != Some(COUNT) {
                return Err(unknown_function(shape));
            }
            operand.items.iter().try_for_each(functions)
        }
        Syntax::Map(entries) => entries.iter().try_for_each(|(key, value)| {
            functions(key)?;
            functions(value)
        }),
        Syntax::Tuple(items) => items.iter().try_for_each(functions),
        _ => Ok(()),
    }
}

/// The type word `variable` is wrapped in somewhere in `tree`,
/// `(natural: ?s)`.
fn typed_in(tree: &Syntax, variable: &str) -> Option<String> {
    let Syntax::Application(operator, operand) = tree else {
        return None;
    };
    if let (Some(word), [Syntax::Variable(inner)]) = (operator.as_label(), operand.items.as_slice())
        && inner == variable
        && crate::primitive::TYPES.contains(&word)
    {
        return Some(word.to_string());
    }
    operand
        .items
        .iter()
        .chain(operand.terms.values())
        .find_map(|tree| typed_in(tree, variable))
}
