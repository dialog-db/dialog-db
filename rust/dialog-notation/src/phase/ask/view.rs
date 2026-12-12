//! A view in the agreed spelling laid out as a plan: the queries of the
//! analyzer's machinery its template is kept by, so that a select of it
//! compiles to a plan the engine keeps, and each change to its data is
//! the edits of what changed (`design/views/direction.md`), never the
//! page drawn again.
//!
//! The view keeps its expansion to rules, which compute its markup as a
//! value for any other reader. This is a second reading of the same
//! form, made only by an analyzer that keeps views as plans
//! ([`crate::Analyzer::with_view_plans`]).

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;

use crate::Error;
use crate::syntax::{Parameters, Syntax};
use crate::written::{Path, Segment};

use super::super::claim::Relations;
use super::super::{Refusal, apply, formula_parts, member};
use super::{Asking, repeated_in};

/// What `value` says of a view's markup, `{:html ?h}`: the term under
/// `:html`, where that is all it says.
fn html_of(value: &Syntax) -> Option<&Syntax> {
    match value {
        Syntax::Map(entries) => match entries.as_slice() {
            [(key, html)] if member(key) == Some("html") => Some(html),
            _ => None,
        },
        _ => None,
    }
}

/// `read`, where it is a read of a view kept as a plan, `(?p :todo/page
/// {:html ?h})`: its subject, the query its template is laid out by, and
/// the term its markup is read into.
pub(super) fn viewed<'a>(
    read: &'a Syntax,
    relations: &'a Relations,
) -> Option<(&'a Syntax, &'a str, Syntax)> {
    let Syntax::Application(subject, operand) = read else {
        return None;
    };
    let [relation, value] = operand.items.as_slice() else {
        return None;
    };
    if !operand.terms.is_empty() {
        return None;
    }
    let query = relations.view(relation.as_label()?)?;
    let html = html_of(value)?;
    Some((subject, query, html.clone()))
}

/// A view in the agreed spelling whose head says its markup alone,
/// `(view (?s :todo/row {:html ?h}) premise… (?h = MARKUP))`, taken
/// apart.
pub(crate) struct ViewParts<'a> {
    /// Its head's subject, a variable or a constant.
    subject: &'a Syntax,
    /// Its relation's short name, `todo/row`: the name of the query its
    /// template is laid out by.
    pub(crate) name: String,
    /// The variable its markup is bound to.
    html: String,
    /// Where its premises start among the form's items.
    from: usize,
}

/// The parts of `tree`, a `view` form, where it is one whose head says
/// its markup alone and whose markup is one constraint among its
/// premises; `None` for any other form, which is kept by its rules
/// alone.
pub(crate) fn view_parts(tree: &Syntax) -> Option<ViewParts<'_>> {
    if tree.applies() != Some("view") {
        return None;
    }
    let items = &tree.operand()?.items;
    let (Some(subject), relation, value) = super::super::fact_parts(items.first()?)? else {
        return None;
    };
    if !matches!(subject, Syntax::Variable(_) | Syntax::Constant(_)) {
        return None;
    }
    let name = relation.as_label()?.to_string();
    let Some(Syntax::Variable(html)) = html_of(&value) else {
        return None;
    };
    let mut from = 1;
    while from + 1 < items.len() && !matches!(items[from], Syntax::Application(..)) {
        from += 2;
    }
    (markup_at(&items[from..], html).is_some()).then(|| ViewParts {
        subject,
        name,
        html: html.clone(),
        from,
    })
}

/// Where among `premises` the one constraint that binds `html` to markup
/// is, `(?html = [:ul …])`; `None` where there is none, or several.
fn markup_at(premises: &[Syntax], html: &str) -> Option<usize> {
    let mut found = premises.iter().enumerate().filter(|(_, premise)| {
        matches!(formula_parts(premise),
            Some((Syntax::Variable(left), "=", _)) if left == html)
    });
    match (found.next(), found.next()) {
        (Some((at, _)), None) => Some(at),
        _ => None,
    }
}

/// The name of the query the rows of the view `name` repeats are laid
/// out by: `todo/sidebar/rows`.
fn rows_query(name: &str) -> String {
    format!("{name}/rows")
}

/// The markup of the constraint `premise`, `(?html = MARKUP)`.
fn markup_of(premise: &Syntax) -> Syntax {
    formula_parts(premise)
        .map(|(_, _, markup)| markup.clone())
        .unwrap_or(Syntax::Blank)
}

/// The member `wanted` of `record`, a map.
fn part(record: &Syntax, wanted: &str) -> Option<Syntax> {
    match record {
        Syntax::Map(entries) => entries
            .iter()
            .find(|(key, _)| member(key) == Some(wanted))
            .map(|(_, value)| value.clone()),
        _ => None,
    }
}

/// The queries of the analyzer's machinery a view in the agreed spelling
/// is laid out by, its own first: its markup a template, its premises,
/// as the engine reads them, the conditions.
///
/// ```clj
/// (view (cfg:list :todo/list {:html ?html})
///   (cfg:list :list/top _)
///   (cfg:list :list/at {?key ?todo})
///   (?todo :todo/title ?title)
///   (?html = [:ul (... [:li {:onclick (:todo/pick! {:item ?todo})} ?title])]))
/// ; is laid out by
/// (query (todo/list cfg:list is: ?html)
///   (… cfg:list top: …)
///   (todo/list/rows _ is: (distinct ?rows))
///   (view ?html [:ul ?rows]))
/// (query (todo/list/rows ?key is: ?row)
///   (… cfg:list at: {?key ?todo})
///   (… ?todo title: ?title)
///   (view ?row [:li {:on/click (todo/pick! item: ?todo)} ?title]))
/// ```
///
/// A repeat, `(... X)`, is a query of its own, collected where it stood:
/// its premises are those only `X` names, as the expansion splits them
/// (`syntax/repeat`), and its rows are told apart and ordered by what the
/// expansion lists them by, the key of the first keyed read among them,
/// or, where none is keyed, the entity of the first of its reads, the
/// row's own. A variable subject is given to it as `subject:`. A read of
/// another view kept as a plan, `(cfg:list :todo/list {:html ?list})`,
/// is a call of its query, its template put where `?list` stands. A
/// handler is the event of the template that posts its command
/// ([`events`]): the command is built where the event fires, from the
/// row as it is then, so no entity of it is derived here.
pub(crate) fn view_queries(tree: &Syntax, relations: &Relations) -> Result<Vec<Syntax>, Refusal> {
    let Some(parts) = view_parts(tree) else {
        return Ok(Vec::new());
    };
    let whole = |error: Error| (Path::new(), error);
    let items = tree
        .operand()
        .map(|operand| operand.items.as_slice())
        .unwrap_or_default();
    let head = &items[0];
    let body: Vec<Syntax> = items[parts.from..].to_vec();
    let asking = Asking {
        relations,
        fresh: Cell::new(0),
        counts: RefCell::new(Vec::new()),
        invocations: RefCell::new(super::super::expand::Invocations::of(tree)),
        keys: RefCell::new(super::super::compile::Keys::default()),
        views: true,
    };
    let html = Syntax::Variable(parts.html.clone());
    let unmarked = || whole(Error::Refused(format!("{tree} draws no markup")));
    let at = markup_at(&body, &parts.html).ok_or_else(unmarked)?;
    let written_at = vec![Segment::Item(parts.from + at)];
    let mut found = Vec::new();
    repeated_in(&markup_of(&body[at]), &mut found).map_err(|error| (written_at.clone(), error))?;
    let name = parts.name.clone();
    let mut queries = Vec::new();
    let (premises, shell) = if found.is_empty() {
        // Each premise where it was written.
        let mut written = items.to_vec();
        let markup = markup_of(&written.remove(parts.from + at));
        (asking.premises(&written, parts.from, &Path::new())?, markup)
    } else {
        let row = Syntax::Variable(crate::syntax::tagged("row", "view"));
        let rows = Syntax::Variable(crate::syntax::tagged("rows", "view"));
        let named = |name: &str| Syntax::Reference(name.to_string());
        let input = Syntax::Map(vec![
            (named("head"), head.clone()),
            (named("body"), Syntax::Tuple(body.clone())),
            (named("row"), row.clone()),
            (named("rows"), rows.clone()),
        ]);
        let split = super::super::expand::formula::evaluate("syntax/repeat", &input)
            .map_err(whole)?
            .ok_or_else(unmarked)?;
        let listed = |wanted: &str| match part(&split, wanted) {
            Some(Syntax::Tuple(items)) => items,
            _ => Vec::new(),
        };
        let (each, rest) = (listed("each"), listed("rest"));
        let repeated = part(&split, "markup").unwrap_or(Syntax::Blank);
        // What the rows are told apart and ordered by: the key of the
        // first keyed read, or the entity of the first read of the rows'
        // own.
        let by = match part(&split, "by") {
            Some(by) if by != row => by,
            _ => {
                let mut outside = Vec::new();
                head.variables(&mut outside);
                each.iter()
                    .find_map(|read| match read {
                        Syntax::Application(subject, _)
                            if super::super::is_fact(read)
                                && matches!(&**subject, Syntax::Variable(name)
                                    if !outside.contains(name)) =>
                        {
                            Some((**subject).clone())
                        }
                        _ => None,
                    })
                    .ok_or_else(|| {
                        whole(Error::Unsupported(format!(
                            "(... {repeated}) repeats over rows that read no entity of their \
                             own, and a row of a view is told apart by its key or its entity"
                        )))
                    })?
            }
        };
        let item = Syntax::Variable(crate::syntax::tagged("item", "view"));
        let query = rows_query(&name);
        let mut terms = BTreeMap::from([("is".to_string(), item.clone())]);
        let mut call_terms =
            BTreeMap::from([("is".to_string(), apply("distinct", vec![rows.clone()]))]);
        if let Syntax::Variable(subject) = parts.subject {
            terms.insert("subject".into(), Syntax::Variable(subject.clone()));
            call_terms.insert("subject".into(), Syntax::Variable(subject.clone()));
        }
        let mut each = asking
            .premises(&each, 0, &Path::new())
            .map_err(|(_, error)| whole(error))?;
        each.push(apply(
            "view",
            vec![
                item,
                events(&repeated).map_err(|error| (written_at.clone(), error))?,
            ],
        ));
        let mut rows_parts = vec![Syntax::Application(
            Box::new(Syntax::Reference(query.clone())),
            Parameters {
                items: vec![by],
                terms,
            },
        )];
        rows_parts.extend(each);
        queries.push(apply("query", rows_parts));
        let at = markup_at(&rest, &parts.html).ok_or_else(unmarked)?;
        let others: Vec<Syntax> = rest
            .iter()
            .enumerate()
            .filter(|(index, _)| *index != at)
            .map(|(_, premise)| premise.clone())
            .collect();
        let mut premises = asking
            .premises(&others, 0, &Path::new())
            .map_err(|(_, error)| whole(error))?;
        premises.push(Syntax::Application(
            Box::new(Syntax::Reference(query)),
            Parameters {
                items: vec![Syntax::Blank],
                terms: call_terms,
            },
        ));
        (premises, markup_of(&rest[at]))
    };
    asking
        .uncounted("a view kept as a plan")
        .map_err(|(_, error)| whole(error))?;
    let mut parts_of = vec![Syntax::Application(
        Box::new(Syntax::Reference(name)),
        Parameters {
            items: vec![parts.subject.clone()],
            terms: BTreeMap::from([("is".to_string(), html.clone())]),
        },
    )];
    parts_of.extend(premises);
    parts_of.push(apply(
        "view",
        vec![
            html,
            events(&shell).map_err(|error| (written_at.clone(), error))?,
        ],
    ));
    queries.insert(0, apply("query", parts_of));
    Ok(queries)
}

/// The paths into an event a handler's field may read: what a page
/// gives of an event, and nothing past it (`view::markup`, `readable`).
pub(crate) const EVENT_READS: &str = "`.target.value`, `.currentTarget.value`, \
                                      `.target.checked`, `.currentTarget.checked`, `.key`, \
                                      `.timeStamp`, `.submitter.value`, \
                                      `.currentTarget.elements.<name>.value`, and `.detail` \
                                      and a path under it";

/// `markup` with each handler in it, an attribute `:on<kind>` holding a
/// send, `(:todo/rename! {:item ?todo :title .target.value})`, or the
/// send beside what the page does with the event, `{:assert SEND
/// :prevent-default true :stop-propagation true}`, written as the event
/// of a template, `:on/<kind> (todo/rename! item: ?todo title:
/// .target.value)`. A field is a variable of the row, a value, or a path
/// into the event of [`EVENT_READS`]. Anything else under an `on…`
/// attribute is refused: a page would run it.
fn events(markup: &Syntax) -> Result<Syntax, Error> {
    let Syntax::Tuple(items) = markup else {
        return Ok(markup.clone());
    };
    let mut lowered = Vec::with_capacity(items.len());
    for (index, item) in items.iter().enumerate() {
        lowered.push(match (index, item) {
            (1, Syntax::Map(entries)) => Syntax::Map(
                entries
                    .iter()
                    .map(|(key, value)| match key {
                        Syntax::Reference(name)
                            if name.len() > 2
                                && name.starts_with("on")
                                && !name.starts_with("on/") =>
                        {
                            Ok((
                                Syntax::Reference(format!("on/{}", &name[2..])),
                                handler(name, value)?,
                            ))
                        }
                        _ => Ok((key.clone(), value.clone())),
                    })
                    .collect::<Result<_, Error>>()?,
            ),
            _ => events(item)?,
        });
    }
    Ok(Syntax::Tuple(lowered))
}

/// The event a handler under `:{name}` is, as a template writes it.
fn handler(name: &str, value: &Syntax) -> Result<Syntax, Error> {
    let refused = || {
        Error::Refused(format!(
            ":{name} {value}: a handler is a send, `:{name} (:todo/rename! {{:item ?todo :title \
             .target.value}})`, or a send under `:assert` beside `:prevent-default` and \
             `:stop-propagation`, `:{name} {{:assert (:todo/add! {{:title \
             .currentTarget.elements.title.value}}) :prevent-default true}}`"
        ))
    };
    if let Syntax::Map(entries) = value {
        let mut lowered = Vec::new();
        let mut sent = false;
        for (key, entry) in entries {
            match (member(key), entry) {
                (Some("assert"), send) if !sent => {
                    sent = true;
                    lowered.push((key.clone(), handler(name, send)?));
                }
                (
                    Some("prevent-default" | "stop-propagation"),
                    Syntax::Constant(dialog_corpus::Value::Boolean(_)),
                ) => lowered.push((key.clone(), entry.clone())),
                _ => return Err(refused()),
            }
        }
        if !sent {
            return Err(refused());
        }
        return Ok(Syntax::Map(lowered));
    }
    let Syntax::Application(relation, operand) = value else {
        return Err(refused());
    };
    let Some(command) = relation.as_label().filter(|command| command.contains('/')) else {
        return Err(refused());
    };
    if !operand.items.is_empty() {
        return Err(refused());
    }
    for (label, term) in &operand.terms {
        match term {
            Syntax::Variable(_) | Syntax::Constant(_) => {}
            Syntax::Reference(path) if path.starts_with('.') => {
                let steps: Vec<&str> = path[1..].split('.').collect();
                let readable = steps.iter().all(|step| !step.is_empty())
                    && matches!(
                        steps.as_slice(),
                        ["target" | "currentTarget", "value" | "checked"]
                            | ["key"]
                            | ["timeStamp"]
                            | ["submitter", "value"]
                            | ["currentTarget", "elements", _, "value"]
                            | ["detail", ..]
                    );
                if !readable {
                    return Err(Error::Refused(format!(
                        ":{name}: {label}: `{path}` is no read a page gives of an event: a field \
                         reads {EVENT_READS}"
                    )));
                }
            }
            other => {
                return Err(Error::Refused(format!(
                    ":{name}: {label}: {other} is no variable, value or path into the event"
                )));
            }
        }
    }
    Ok(Syntax::Application(
        Box::new(Syntax::Reference(command.to_string())),
        Parameters {
            items: Vec::new(),
            terms: operand.terms.clone(),
        },
    ))
}
