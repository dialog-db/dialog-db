//! Asking a query: rows in, a tree out.
//!
//! A query is the second layer. Rules and concepts give rows, may
//! recurse and never collect. A query reads them, nests, and collects:
//!
//! ```clj
//! (query (todo/card ?t is: ?card)
//!   (todo ?t title: ?title)
//!   (todo/tag ?t tag: (distinct ?tags))
//!   (is ?card {:title ?title :tags ?tags}))
//!
//! (select (todo/card ?t is: ?card))
//! ```
//!
//! Dialog-DB cannot state a fold in a query, so a query is evaluated
//! here, over rows Dialog-DB gives. What it reads is ordinary queries:
//! the conditions every answer needs as one, and each read that
//! collects as one more. A [`Selection`] holds them, and the queries
//! each query it reaches calls. Whoever runs it runs every one of
//! [`Selection::queries`] on a branch, and [`Selection::answer`] puts
//! the rows together in memory: a read that collects is grouped by the
//! terms it shares with the rest, and a call to a query takes that
//! query's rows where its fields agree with the call.
//!
//! The analyzed tree a selection is compiled from says all of it:
//!
//! ```clj
//! (dialog.n.select CALL
//!   (query HEAD
//!     (required [?t ?title] RULE…)       ; every answer needs these
//!     (call CALL)                         ; and a row of this query
//!     (collect ?tags ?g (rows [?t ?g] RULE…))       ; the whole of a read
//!     (collect ?chips ?c (call (todo/chip ?t is: ?c))) ; of a call
//!     (is ?card SHAPE)))
//! ```
//!
//! A `RULE` is a primitive rule that reports a column for each variable
//! the vector names, in its order, under `c0`, `c1` and on.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use dialog_corpus::Value;
use dialog_query::reduce::{Aggregator, Reduce, ReduceEntry};
use dialog_query::rule::DeductiveRule;
use dialog_query::{ConceptQuery, Fold, FoldConclusion, Term};

use crate::Error;
use crate::compile::{Query, Step, compile, written};
use crate::data;
use crate::syntax::{Parameters, Syntax};

/// What a query's analyzed tree is applied as.
pub const SELECTED: &str = crate::syntax::namespaced!("select");

/// The relation a query's conditions are reported in, a column a
/// variable.
pub const ROW: &str = crate::syntax::namespaced!("query.row");

/// The field a row of a query's conditions is reported under as one
/// record, where more than one of its columns is not its entity.
pub const ROW_FIELD: &str = "row";

/// The field a query's row of a part read through several definitions
/// names the part by, so that each definition derives one relation.
pub const PART: &str = "part";

/// The one function of a collection there is yet.
pub const COUNT: &str = "count";

/// What a query's analyzed tree collects a repeat with, `(repeat ?x
/// ITEM SOURCE)`, and what a shape splices it in with, `(... ?x)`: markup
/// written `(... X)` repeats `X` once per row (`design/relations/haiku/
/// guide.md`, "Pages").
pub const REPEAT: &str = "repeat";

/// The text of each part in turn, `(str "/todos/" ?todo)`: a function a
/// shape may apply, which markup builds an address with.
pub const STR: &str = "str";

/// What collects the whole of a field.
pub const COLLECT: &str = "collect";

/// What a read gathers is marked with: `(distinct ?x)`, the set of the
/// distinct values the field takes, Datomic's word. `collect`, the word
/// before it, names the gathering in the analyzed tree, and a document
/// that writes it is refused ([`COLLECT`]).
pub const DISTINCT: &str = "distinct";

/// A row: what each variable was bound to.
pub type Row = BTreeMap<String, Syntax>;

/// Whether a tree is a set: a map whose every key is the empty name.
pub fn is_set(tree: &Syntax) -> bool {
    match tree {
        Syntax::Map(entries) => {
            !entries.is_empty()
                && entries
                    .iter()
                    .all(|(key, _)| matches!(key, Syntax::Reference(name) if name.is_empty()))
        }
        _ => false,
    }
}

/// The empty set, `#{}`: a set whose one member is blank. No set of
/// values has a blank member, so the tree says no member.
pub fn empty_set() -> Syntax {
    Syntax::Map(vec![(Syntax::Reference(String::new()), Syntax::Blank)])
}

/// Whether a tree is the empty set, `#{}`.
pub fn is_empty_set(tree: &Syntax) -> bool {
    matches!(tree, Syntax::Map(entries) if matches!(
        entries.as_slice(),
        [(Syntax::Reference(name), Syntax::Blank)] if name.is_empty()
    ))
}

/// The entries of what was collected, a map or a set: none for the
/// empty set.
pub fn entries_of(tree: &Syntax) -> Option<&[(Syntax, Syntax)]> {
    match tree {
        _ if is_empty_set(tree) => Some(&[]),
        Syntax::Map(entries) => Some(entries),
        _ => None,
    }
}

/// What a collection of `entries` is: a map when `set` is not, and a
/// set otherwise, `#{}` when it has none.
fn collection(entries: Vec<(Syntax, Syntax)>, set: bool) -> Syntax {
    if set && entries.is_empty() {
        empty_set()
    } else {
        Syntax::Map(gathered(entries))
    }
}

/// The order of two values: by value where both are constants that
/// compare, and by how they are written otherwise.
pub fn order(a: &Syntax, b: &Syntax) -> Ordering {
    if let (Syntax::Constant(a), Syntax::Constant(b)) = (a, b)
        && let Some(ordering) = a.partial_cmp(b)
    {
        return ordering;
    }
    a.to_string().cmp(&b.to_string())
}

/// Whether `tree` is `(distinct ?x)`, and the variable if so.
pub fn collected(tree: &Syntax) -> Option<Result<&str, Error>> {
    if tree.applies() != Some(DISTINCT) {
        return None;
    }
    Some(match tree.operand() {
        Some(Parameters { items, terms }) if terms.is_empty() => match items.as_slice() {
            [Syntax::Variable(name)] => Ok(name.as_str()),
            _ => Err(Error::Refused(format!(
                "{tree}: distinct takes one variable, what the whole of the field is bound to"
            ))),
        },
        _ => Err(Error::Refused(format!(
            "{tree}: distinct takes one variable, what the whole of the field is bound to"
        ))),
    })
}

/// Rows from Dialog-DB: the queries that give them, and the variable
/// each column is.
#[derive(Clone, Debug)]
struct Rows {
    columns: Vec<String>,
    /// The columns only optional fields bind: a row may have them
    /// absent.
    optional: BTreeSet<String>,
    /// Indices into [`Selection::queries`]; their rows are one union.
    runs: Vec<usize>,
}

/// Where the whole of a field comes from.
#[derive(Clone, Debug)]
enum Source {
    /// A read, run once and grouped by the terms it shares.
    Rows(Rows),
    /// A query, called with each row.
    Call(Syntax),
}

/// A read that collects.
#[derive(Clone, Debug)]
struct Collect {
    /// What the whole is bound to.
    target: String,
    /// One of what is collected: a variable, or an entry `{?k ?v}`.
    item: Syntax,
    source: Source,
    /// The fold Dialog-DB gives the whole by, where it gives it.
    folded: Option<Lowered>,
    /// Whether the whole is a repeat, `(... X)` in markup: a list of the
    /// item built once per row the source matches, in the order it
    /// answers them, rather than the set of the distinct items.
    repeat: bool,
}

/// A read that collects, as Dialog-DB folds it.
#[derive(Clone, Debug)]
struct Lowered {
    /// An index into [`Selection::folds`].
    fold: usize,
    /// The terms it groups by.
    shared: Vec<String>,
    /// Where what is collected is an entry `{?k ?v}`: the fields of the
    /// record each member is that hold its key and its value.
    entry: Option<(String, String)>,
}

/// The prefix of a variable a fold's groups read that no column is.
const GROUPS: &str = "[groups]";

/// The prefix of a variable a fold's inputs read that no column is.
const INPUTS: &str = "[inputs]";

/// The field a fold counts the whole of `target` in.
fn counted(target: &str) -> String {
    format!("count.{target}")
}

/// A read that collects, as Dialog-DB folds it: the conditions every
/// answer needs as the groups, the read as the inputs, each group
/// folded to the distinct values of the read and how many there are.
/// A group the read matches nothing of is folded over inputs all
/// absent: the empty set, and 0.
#[derive(Clone, Debug)]
#[cfg_attr(not(feature = "repository"), allow(dead_code))]
pub struct Folded {
    /// The rules the two queries read, laid over the branch for the
    /// fold alone.
    #[cfg(feature = "inspect")]
    pub rules: Vec<DeductiveRule>,
    #[cfg(not(feature = "inspect"))]
    pub(crate) rules: Vec<DeductiveRule>,
    /// The fold.
    #[cfg(feature = "inspect")]
    pub fold: Fold<ConceptQuery, ConceptQuery>,
    #[cfg(not(feature = "inspect"))]
    pub(crate) fold: Fold<ConceptQuery, ConceptQuery>,
}

impl Folded {
    /// A folded row, as each term it groups by and each fold, by its
    /// name, and the value it was bound to.
    pub fn values(&self, row: &FoldConclusion) -> BTreeMap<String, Value> {
        row.values()
            .iter()
            .filter_map(|(name, value)| Some((name.clone(), value.clone()?)))
            .collect()
    }
}

/// A read that collects, as [`Selection::folded`] says Dialog-DB folds
/// it.
#[derive(Clone, Debug, PartialEq)]
pub struct FoldedPart {
    /// The variable the whole is bound to.
    pub target: String,
    /// Its fold, by its index in [`Selection::folds`].
    pub fold: usize,
    /// The terms the fold groups by: a folded row binds each of them.
    pub shared: Vec<String>,
    /// The field of a folded row that holds how many the whole holds.
    pub count: String,
    /// Whether what is collected is an entry `{?k ?v}`.
    pub entry: bool,
}

/// A query, as its analyzed tree says it.
#[derive(Clone, Debug)]
struct Defined {
    head: Syntax,
    required: Option<Rows>,
    calls: Vec<Syntax>,
    /// For each call, the comparisons checked of each row it joins: what
    /// they compare a call binds ([`crate::expand::query`]).
    checks: Vec<Vec<Syntax>>,
    collects: Vec<Collect>,
    shapes: Vec<(String, Syntax)>,
}

/// A query asked: the call, the queries it reaches, and the Dialog-DB
/// queries their rows come from.
#[derive(Clone, Debug)]
pub struct Selection {
    /// What is asked: a query's head applied.
    #[cfg(feature = "inspect")]
    pub call: Syntax,
    #[cfg(not(feature = "inspect"))]
    pub(crate) call: Syntax,
    /// Every Dialog-DB query the answer needs. Each is run once, and its
    /// rows read with [`Query::values`].
    #[cfg(feature = "inspect")]
    pub queries: Vec<Query>,
    #[cfg(not(feature = "inspect"))]
    pub(crate) queries: Vec<Query>,
    /// Every read that collects that Dialog-DB folds. Each is run once,
    /// and its rows read with [`Folded::values`].
    #[cfg(feature = "inspect")]
    pub folds: Vec<Folded>,
    #[cfg(not(feature = "inspect"))]
    pub(crate) folds: Vec<Folded>,
    /// Each query reached, by name: the definitions of the name some call
    /// reached, one for each signature. Each is a query of its own, and a
    /// call is answered by the one it fits.
    defined: BTreeMap<String, Vec<Defined>>,
    /// The derived attributes the tree it was compiled of names, by
    /// Dialog-DB's name for each: what is said of it is said by these.
    /// Only the live driver reads them, which needs `repository`.
    #[cfg_attr(not(feature = "repository"), allow(dead_code))]
    names: BTreeMap<String, String>,
}

fn malformed(tree: &Syntax) -> Error {
    Error::Refused(format!("{tree} is not a query as analysis gives one"))
}

fn items(tree: &Syntax) -> &[Syntax] {
    tree.operand().map_or(&[], |operand| &operand.items)
}

/// The variables a vector names.
/// The columns `tree` lists, and those of them written optional,
/// `(:optional ?r)`.
fn names(tree: &Syntax) -> Result<(Vec<String>, BTreeSet<String>), Error> {
    let Syntax::Tuple(items) = tree else {
        return Err(malformed(tree));
    };
    let mut columns = Vec::new();
    let mut optional = BTreeSet::new();
    for item in items {
        match item {
            Syntax::Variable(name) => columns.push(name.clone()),
            Syntax::Application(operator, operand)
                if operator.as_label() == Some(crate::primitive::OPTIONAL) =>
            {
                let [Syntax::Variable(name)] = operand.items.as_slice() else {
                    return Err(malformed(item));
                };
                columns.push(name.clone());
                optional.insert(name.clone());
            }
            other => return Err(malformed(other)),
        }
    }
    Ok((columns, optional))
}

impl Selection {
    /// The parameter names of the query asked that an answer may have
    /// absent: each a head term whose variable only optional fields bind,
    /// in its rows or in the queries it calls.
    #[cfg(feature = "inspect")]
    pub fn optional(&self) -> Vec<String> {
        let mut optional: Vec<String> = self
            .optional_of(&self.call, &mut Vec::new())
            .into_iter()
            .collect();
        optional.sort();
        optional
    }

    /// The definitions reached under the name `call` applies that answer
    /// it, each with its index among them: the one whose head's
    /// signature the call fits ([`Signature::fits`]), or the one there
    /// is. The analyzer reaches a definition only for a call it answers,
    /// and refuses a call that fits several, so at most one answers.
    ///
    /// [`Signature::fits`]: crate::syntax::Signature::fits
    fn answering(&self, call: &Syntax) -> Result<Vec<(usize, &Defined)>, Error> {
        let name = call.applies().ok_or_else(|| malformed(call))?;
        let definitions = self
            .defined
            .get(name)
            .ok_or_else(|| Error::Unknown(name.to_string()))?;
        if let [one] = definitions.as_slice() {
            return Ok(vec![(0, one)]);
        }
        Ok(definitions
            .iter()
            .enumerate()
            .filter(|(_, defined)| {
                crate::syntax::Signature::of(&defined.head, "query")
                    .is_some_and(|signature| signature.fits(call))
            })
            .collect())
    }

    fn optional_of(&self, call: &Syntax, calling: &mut Vec<String>) -> BTreeSet<String> {
        let mut labels = BTreeSet::new();
        let Some(name) = call.applies() else {
            return labels;
        };
        if calling.iter().any(|on| on == name) {
            return labels;
        }
        calling.push(name.to_string());
        let answering: Vec<&Defined> = self
            .answering(call)
            .unwrap_or_default()
            .into_iter()
            .map(|(_, defined)| defined)
            .collect();
        for defined in answering {
            let mut absent: BTreeSet<String> = defined
                .required
                .iter()
                .flat_map(|rows| rows.optional.iter().cloned())
                .collect();
            for call in &defined.calls {
                let Some(operand) = call.operand() else {
                    continue;
                };
                let of = self.optional_of(call, calling);
                for (label, term) in &operand.terms {
                    if let (true, Syntax::Variable(variable)) = (of.contains(label), term) {
                        absent.insert(variable.clone());
                    }
                }
            }
            if let Some(operand) = defined.head.operand() {
                for (label, term) in &operand.terms {
                    if matches!(term, Syntax::Variable(variable) if absent.contains(variable)) {
                        labels.insert(label.clone());
                    }
                }
            }
        }
        calling.pop();
        labels
    }

    /// The variables `call` says of parameters its query may answer
    /// absent: the terms an answer of it may leave out.
    fn absent_in(&self, call: &Syntax) -> BTreeSet<String> {
        let Some(operand) = call.operand() else {
            return BTreeSet::new();
        };
        let labels = self.optional_of(call, &mut Vec::new());
        operand
            .terms
            .iter()
            .filter(|(label, _)| labels.contains(*label))
            .filter_map(|(_, term)| match term {
                Syntax::Variable(variable) => Some(variable.clone()),
                _ => None,
            })
            .collect()
    }

    /// The derived attributes the selection names, by Dialog-DB's name
    /// for each.
    #[cfg_attr(not(feature = "repository"), allow(dead_code))]
    pub(crate) fn names(&self) -> &BTreeMap<String, String> {
        &self.names
    }

    /// The selection an analyzed `(dialog.n.select …)` tree says.
    pub fn compile(tree: &Syntax) -> Result<Selection, Error> {
        let [call, defined @ ..] = items(tree) else {
            return Err(malformed(tree));
        };
        let mut selection = Selection {
            call: call.clone(),
            queries: Vec::new(),
            folds: Vec::new(),
            defined: BTreeMap::new(),
            names: crate::syntax::derived_names(tree),
        };
        for query in defined {
            let [head, parts @ ..] = items(query) else {
                return Err(malformed(query));
            };
            let name = head.applies().ok_or_else(|| malformed(head))?.to_string();
            let mut defined = Defined {
                head: head.clone(),
                required: None,
                calls: Vec::new(),
                checks: Vec::new(),
                collects: Vec::new(),
                shapes: Vec::new(),
            };
            for part in parts {
                match (part.applies(), items(part)) {
                    (Some("required"), [columns, rules @ ..]) => {
                        defined.required = Some(selection.rows(columns, rules)?);
                    }
                    (Some("call"), [call, checks @ ..]) => {
                        defined.calls.push(call.clone());
                        defined.checks.push(checks.to_vec());
                    }
                    (
                        Some(word @ ("collect" | REPEAT)),
                        [Syntax::Variable(target), item, source],
                    ) => {
                        let source = match (source.applies(), items(source)) {
                            (Some("rows"), [columns, rules @ ..]) => {
                                Source::Rows(selection.rows(columns, rules)?)
                            }
                            (Some("call"), [call]) => Source::Call(call.clone()),
                            _ => return Err(malformed(source)),
                        };
                        defined.collects.push(Collect {
                            target: target.clone(),
                            item: item.clone(),
                            source,
                            folded: None,
                            repeat: word == REPEAT,
                        });
                    }
                    (Some("is"), [Syntax::Variable(target), shape]) => {
                        defined.shapes.push((target.clone(), shape.clone()));
                    }
                    (Some("view"), _) => {
                        return Err(Error::Unsupported(format!(
                            "the answer of {name} is markup, and a query whose answer is not \
                             markup collects it or calls it"
                        )));
                    }
                    _ => return Err(malformed(part)),
                }
            }
            let required = defined.required.clone();
            for collect in &mut defined.collects {
                collect.folded = required
                    .as_ref()
                    .and_then(|required| selection.fold(required, collect));
            }
            selection.defined.entry(name).or_default().push(defined);
        }
        Ok(selection)
    }

    /// The fold of a read that collects, where Dialog-DB can give it:
    /// the read is one query, and the terms it shares with the rest are
    /// bound by the conditions every answer needs, which are one query
    /// too.
    ///
    /// Each query reports its rows under the entity they are about, a
    /// field a column, and, where more than one column is not that
    /// entity, the whole row as one record beside. A field beside
    /// another can be read crossed with a row of the same entity, so the
    /// fold groups by fields that cannot be: the entity, or a field of a
    /// query with no record. A member is the field of the variable
    /// collected, folded to its distinct values, which crossing leaves
    /// as they are. An entry `{?k ?v}` is the record, which keeps its
    /// key beside its value, and is counted by its distinct keys.
    fn fold(&mut self, required: &Rows, collect: &Collect) -> Option<Lowered> {
        let Source::Rows(rows) = &collect.source else {
            return None;
        };
        // A repeat keeps every row in order, which a fold to the
        // distinct values does not.
        if collect.repeat {
            return None;
        }
        let (groups, inputs) = (self.one(required)?, self.one(rows)?);
        let mut wanted = Vec::new();
        collect.item.variables(&mut wanted);
        let shared: Vec<String> = rows
            .columns
            .iter()
            .filter(|column| !wanted.contains(column))
            .cloned()
            .collect();
        let (groups, inputs) = (&self.queries[groups], &self.queries[inputs]);
        // Dialog-DB folds over a query's rule, and a query asking a
        // formula whose code is the notation's has none: what it gathers
        // is gathered here, from its rows.
        if groups.asked.is_some() || inputs.asked.is_some() {
            return None;
        }
        let label = |columns: &[String], name: &str| {
            columns
                .iter()
                .position(|column| column == name)
                .map(|at| format!("c{at}"))
        };
        let recorded = |query: &Query| query.bound(ROW_FIELD).is_some();
        let mut grouped = Vec::new();
        let mut read = Vec::new();
        for term in &shared {
            grouped.push((label(&required.columns, term)?, term.clone()));
            read.push((label(&rows.columns, term)?, term.clone()));
        }
        let loose = grouped
            .iter()
            .filter(|(field, _)| groups.about() != Some(field.as_str()))
            .count();
        if recorded(groups) && loose > 1 {
            return None;
        }
        if recorded(inputs)
            && read
                .iter()
                .any(|(field, _)| inputs.about() != Some(field.as_str()))
        {
            return None;
        }
        let (member, counted_by, entry) = match &collect.item {
            Syntax::Variable(member) => {
                read.push((label(&rows.columns, member)?, member.clone()));
                (member.clone(), member.clone(), None)
            }
            Syntax::Map(pair) => match pair.as_slice() {
                [(Syntax::Variable(key), Syntax::Variable(value))] if recorded(inputs) => {
                    let record = format!("{INPUTS}{ROW_FIELD}");
                    read.push((ROW_FIELD.to_string(), record.clone()));
                    read.push((label(&rows.columns, key)?, key.clone()));
                    let fields = (label(&rows.columns, key)?, label(&rows.columns, value)?);
                    (record, key.clone(), Some(fields))
                }
                _ => return None,
            },
            _ => return None,
        };
        let reduce = Reduce::new(
            shared.clone(),
            vec![
                ReduceEntry::new(
                    collect.target.clone(),
                    Aggregator::Distinct,
                    Term::var(member.as_str()),
                ),
                ReduceEntry::new(
                    counted(&collect.target),
                    Aggregator::CountDistinct,
                    Term::var(counted_by.as_str()),
                ),
            ],
        );
        let fold = Fold::new(
            groups.renamed(&grouped, GROUPS)?,
            inputs.renamed(&read, INPUTS)?,
            reduce,
        );
        let rules = required
            .runs
            .iter()
            .chain(&rows.runs)
            .filter_map(|run| self.queries[*run].rule.clone())
            .collect();
        self.folds.push(Folded { rules, fold });
        Some(Lowered {
            fold: self.folds.len() - 1,
            shared,
            entry,
        })
    }

    /// The reads of the query `name` that collect and that Dialog-DB
    /// folds, each with the fold that gives its whole.
    pub fn folded(&self, name: &str) -> Vec<FoldedPart> {
        self.defined
            .get(name)
            .map(|definitions| {
                definitions
                    .iter()
                    .flat_map(|defined| &defined.collects)
                    .filter_map(|collect| {
                        let lowered = collect.folded.as_ref()?;
                        Some(FoldedPart {
                            target: collect.target.clone(),
                            fold: lowered.fold,
                            shared: lowered.shared.clone(),
                            count: counted(&collect.target),
                            entry: lowered.entry.is_some(),
                        })
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    /// The one query that reads every row of a part, by its index in
    /// [`Selection::queries`]: its one run, or the first of several that
    /// select one relation, each deriving a part of it.
    fn one(&self, rows: &Rows) -> Option<usize> {
        let (first, rest) = rows.runs.split_first()?;
        let selected = &self.queries[*first].select;
        rest.iter()
            .all(|run| self.queries[*run].select == *selected)
            .then_some(*first)
    }

    /// Which of `Selection::queries` [`Selection::answer`] reads the
    /// rows of: those of the conditions every answer needs, and those of
    /// a collecting read Dialog-DB does not fold. The rows of a query
    /// only a fold reads may be given as none.
    pub fn read(&self) -> Vec<bool> {
        let mut read = vec![false; self.queries.len()];
        for defined in self.defined.values().flatten() {
            let parts = defined
                .required
                .iter()
                .chain(defined.collects.iter().filter_map(|collect| {
                    match (&collect.source, &collect.folded) {
                        (Source::Rows(rows), None) => Some(rows),
                        _ => None,
                    }
                }));
            for rows in parts {
                for run in &rows.runs {
                    read[*run] = true;
                }
            }
        }
        read
    }

    /// The rules of a part compiled, each a query of its own.
    fn rows(&mut self, columns: &Syntax, rules: &[Syntax]) -> Result<Rows, Error> {
        let (columns, optional) = names(columns)?;
        let mut runs = Vec::new();
        for rule in rules {
            match compile(rule)?.as_slice() {
                [Step::Query(query)] => {
                    runs.push(self.queries.len());
                    self.queries.push((**query).clone());
                }
                other => {
                    return Err(Error::Refused(format!(
                        "{rule} compiles to {} steps, not one query",
                        other.len()
                    )));
                }
            }
        }
        Ok(Rows {
            columns,
            optional,
            runs,
        })
    }

    /// The answers, given the rows of each of `Selection::queries` and
    /// of each of `Selection::folds` in its order: the call, filled
    /// once an answer.
    pub fn answer(
        &self,
        results: &[Vec<BTreeMap<String, Value>>],
        folded: &[Vec<BTreeMap<String, Value>>],
    ) -> Result<Vec<Syntax>, Error> {
        if results.len() != self.queries.len() || folded.len() != self.folds.len() {
            return Err(Error::Refused(format!(
                "a selection of {} queries and {} folds is given the rows of {} and {}",
                self.queries.len(),
                self.folds.len(),
                results.len(),
                folded.len()
            )));
        }
        let mut evaluation = Evaluation {
            selection: self,
            results,
            folded,
            folds: BTreeMap::new(),
            done: BTreeMap::new(),
            read: BTreeMap::new(),
            grouped: BTreeMap::new(),
            indexed: BTreeMap::new(),
        };
        let absent = self.absent_in(&self.call);
        let mut answers: Vec<Syntax> = evaluation
            .called(&self.call, &Row::new())?
            .iter()
            .map(|row| fill(&self.call, row, &absent))
            .collect::<Result<_, _>>()?;
        answers.sort_by(order);
        answers.dedup();
        Ok(answers)
    }
}

/// Whether `row` holds where each of `checks` does: a comparison as the
/// analyzer writes one, `(> ?k : "a")` or `(!= ?k is: "a")`, of what a
/// call bound. Each is decided by the constraint Dialog-DB reads it as,
/// so a check of a joined row and a premise of a rule never disagree.
fn checked(checks: &[Syntax], row: &Row) -> Result<bool, Error> {
    use crate::expand::query::{AT_LEAST, AT_MOST, GREATER, LESS};
    use crate::primitive::UNEQUAL;
    use dialog_query::constraint::{AtLeast, AtMost, Equality, GreaterThan, LessThan};
    for check in checks {
        // A side's value, `None` where the row has none (an optional
        // member the answer leaves out), and whether it is a literal of
        // the check. A row holds a value as it is written
        // ([`written`]): a symbol as its name, and bytes as the list of
        // them, which a list is too. Which of the two a list is the row
        // does not say, and Dialog-DB decides the two otherwise, so a
        // check of one is refused rather than decided otherwise.
        let side = |term: Option<&Syntax>| match term {
            Some(Syntax::Variable(name)) => match row.get(name) {
                None => Ok(None),
                Some(Syntax::Constant(value)) => Ok(Some((value.clone(), false))),
                Some(Syntax::Reference(symbol)) => symbol
                    .parse()
                    .map(|symbol| Some((Value::Symbol(symbol), false)))
                    .map_err(|_| malformed(check)),
                Some(other) => Err(Error::Refused(format!(
                    "{check} compares ?{name}, which a query this one reads answers with \
                     {other}, which is no scalar: a comparison of what a query it reads \
                     answers is decided of scalars only, as the answer does not say whether a \
                     list is bytes"
                ))),
            },
            Some(Syntax::Constant(value)) => Ok(Some((value.clone(), true))),
            _ => Err(malformed(check)),
        };
        let operand = check.operand();
        let with = match check.applies() {
            Some(UNEQUAL) => "is",
            _ => "",
        };
        let of = side(operand.and_then(|operand| operand.items.first()))?;
        let with = side(operand.and_then(|operand| operand.terms.get(with)))?;
        // As Dialog-DB reads a row: a side with no value orders against
        // nothing, and is unequal to a side with one.
        let holds = match (check.applies(), of, with) {
            (Some(UNEQUAL), Some((of, _)), Some((with, _))) => !Equality::holds(&of, &with),
            (Some(UNEQUAL), of, with) => of.is_some() != with.is_some(),
            (Some(LESS | AT_MOST | GREATER | AT_LEAST), None, _)
            | (Some(LESS | AT_MOST | GREATER | AT_LEAST), _, None) => false,
            (Some(LESS), Some((of, a)), Some((with, b))) => LessThan::holds(&of, a, &with, b),
            (Some(AT_MOST), Some((of, a)), Some((with, b))) => AtMost::holds(&of, a, &with, b),
            (Some(GREATER), Some((of, a)), Some((with, b))) => GreaterThan::holds(&of, a, &with, b),
            (Some(AT_LEAST), Some((of, a)), Some((with, b))) => AtLeast::holds(&of, a, &with, b),
            _ => return Err(malformed(check)),
        };
        if !holds {
            return Ok(false);
        }
    }
    Ok(true)
}

/// What tells rows apart, and groups them: how each value is written.
fn keyed<'a>(values: impl Iterator<Item = Option<&'a Syntax>>) -> String {
    values
        .map(|value| value.map(ToString::to_string).unwrap_or_default())
        .collect::<Vec<_>>()
        .join("\u{1f}")
}

/// One answering: the rows each query gives, worked out once, and the
/// indexes they are looked up by.
struct Evaluation<'a> {
    selection: &'a Selection,
    results: &'a [Vec<BTreeMap<String, Value>>],
    /// The rows of each fold.
    folded: &'a [Vec<BTreeMap<String, Value>>],
    /// The rows of each fold by the terms it groups by.
    folds: BTreeMap<usize, HashMap<String, usize>>,
    /// The rows of each definition, by the query's name and the
    /// definition's place among its definitions.
    done: BTreeMap<(String, usize), Vec<Row>>,
    /// The rows of each part's queries, by its first query.
    read: BTreeMap<usize, Vec<Row>>,
    /// The rows of a collecting read grouped by the terms it shares, by
    /// its first query.
    grouped: BTreeMap<usize, HashMap<String, Vec<usize>>>,
    /// The answers of a query by the value of its entity.
    indexed: BTreeMap<(String, usize), HashMap<String, Vec<usize>>>,
}

impl Evaluation<'_> {
    /// The rows of a part's queries, each column as its variable, each
    /// once; worked out once a part.
    fn rows(&mut self, rows: &Rows) -> Result<Vec<Row>, Error> {
        let Some(first) = rows.runs.first() else {
            return Ok(Vec::new());
        };
        if let Some(read) = self.read.get(first) {
            return Ok(read.clone());
        }
        let mut all: Vec<Row> = Vec::new();
        let mut seen = HashSet::new();
        for run in &rows.runs {
            for values in &self.results[*run] {
                // A row of several columns is reported as one record.
                let record = match values.get(ROW_FIELD) {
                    Some(record) => Some(data::entries(record)?.ok_or_else(|| {
                        Error::Refused(format!(
                            "a row reported as one record is {record:?}, which is no record"
                        ))
                    })?),
                    None => None,
                };
                let row: Row = rows
                    .columns
                    .iter()
                    .enumerate()
                    .filter_map(|(at, name)| {
                        let label = format!("c{at}");
                        // An optional column is kept out of the record, and
                        // is absent where the row has no value for it.
                        match &record {
                            Some(record) => {
                                data::field(record, &label).or_else(|| values.get(&label))
                            }
                            None => values.get(&label),
                        }
                        .map(|value| (name.clone(), written(value)))
                    })
                    .collect();
                if seen.insert(format!("{:?}", canonical_row(&row))) {
                    all.push(row);
                }
            }
        }
        self.read.insert(*first, all.clone());
        Ok(all)
    }

    /// Every row of the definition `at` of the query named `name`: what
    /// each variable of its head and body is bound to.
    fn query(&mut self, name: &str, at: usize) -> Result<(), Error> {
        let key = (name.to_string(), at);
        if self.done.contains_key(&key) {
            return Ok(());
        }
        let defined = self
            .selection
            .defined
            .get(name)
            .and_then(|definitions| definitions.get(at))
            .ok_or_else(|| Error::Unknown(name.to_string()))?;
        let mut rows = match &defined.required {
            Some(required) => self.rows(required)?,
            None => vec![Row::new()],
        };
        for (call, checks) in defined.calls.iter().zip(&defined.checks) {
            let mut joined = Vec::new();
            for row in &rows {
                for extended in self.called(call, row)? {
                    if checked(checks, &extended)? {
                        joined.push(extended);
                    }
                }
            }
            rows = joined;
        }
        for collect in &defined.collects {
            for row in &mut rows {
                if let Some(lowered) = &collect.folded {
                    let (whole, count) = self.fold(lowered, &collect.target, row)?;
                    row.insert(collect.target.clone(), whole);
                    row.insert(counted(&collect.target), count);
                    continue;
                }
                let whole = self.whole(collect, row)?;
                row.insert(collect.target.clone(), whole);
            }
        }
        // The variables only a field that may be missing binds: a row
        // may have them absent.
        let mut optional: BTreeSet<String> = defined
            .required
            .iter()
            .flat_map(|rows| rows.optional.iter().cloned())
            .collect();
        for call in &defined.calls {
            optional.extend(self.selection.absent_in(call));
            optional.extend(options_in(call));
        }
        for (target, shape) in &defined.shapes {
            for row in &mut rows {
                let built = build(shape, row, &optional)?;
                row.insert(target.clone(), built);
            }
        }
        let mut kept: Vec<Row> = Vec::new();
        let mut seen = HashSet::new();
        for row in rows {
            if seen.insert(format!("{:?}", canonical_row(&row))) {
                kept.push(row);
            }
        }
        // The answers in the order of their values, the order a select
        // reports them in: a repeat over a call lists its rows so.
        let head = &defined.head;
        let mut keyed: Vec<(String, Row)> = kept
            .into_iter()
            .map(|row| {
                let answer = fill(head, &row, &optional)
                    .map(|answer| answer.to_string())
                    .unwrap_or_default();
                (answer, row)
            })
            .collect();
        keyed.sort_by(|(a, _), (b, _)| a.cmp(b));
        self.done
            .insert(key, keyed.into_iter().map(|(_, row)| row).collect());
        Ok(())
    }

    /// The answers of the query `name` whose entity is `entity`, by an
    /// index made once.
    fn answers_of(
        &mut self,
        key: &(String, usize),
        head: &Syntax,
        entity: &Syntax,
    ) -> Result<Vec<usize>, Error> {
        if !self.indexed.contains_key(key) {
            let answers = self.done.get(key).map(Vec::as_slice).unwrap_or_default();
            let mut index: HashMap<String, Vec<usize>> = HashMap::new();
            let own = head.operand().and_then(|operand| operand.items.first());
            for (at, answer) in answers.iter().enumerate() {
                let value = own
                    .map(|own| fill(own, answer, &BTreeSet::new()))
                    .transpose()?;
                index
                    .entry(keyed(std::iter::once(value.as_ref())))
                    .or_default()
                    .push(at);
            }
            self.indexed.insert(key.clone(), index);
        }
        Ok(self
            .indexed
            .get(key)
            .and_then(|index| index.get(&keyed(std::iter::once(Some(entity)))))
            .cloned()
            .unwrap_or_default())
    }

    /// The rows `row` extends to where `call` holds: one for each answer
    /// of the query it applies whose head agrees with the call's terms.
    /// A query has one body: of the definitions reached under its name,
    /// the call is answered by the one it fits
    /// ([`Selection::answering`]), and other definitions of the name are
    /// other queries. Where the call's entity is bound, only the answers
    /// of that entity are looked at.
    fn called(&mut self, call: &Syntax, row: &Row) -> Result<Vec<Row>, Error> {
        let name = call.applies().ok_or_else(|| malformed(call))?;
        let heads: Vec<(usize, Syntax)> = self
            .selection
            .answering(call)?
            .into_iter()
            .map(|(at, defined)| (at, defined.head.clone()))
            .collect();
        let mut extended = Vec::new();
        let mut seen = HashSet::new();
        for (at, head) in &heads {
            for joined in self.called_by(call, row, name, *at, head)? {
                if seen.insert(format!("{:?}", canonical_row(&joined))) {
                    extended.push(joined);
                }
            }
        }
        Ok(extended)
    }

    /// The rows `row` extends to where `call` holds of the definition
    /// `at` of the query `name`, whose head is `head`.
    fn called_by(
        &mut self,
        call: &Syntax,
        row: &Row,
        name: &str,
        at: usize,
        head: &Syntax,
    ) -> Result<Vec<Row>, Error> {
        self.query(name, at)?;
        let key = (name.to_string(), at);
        let (Some(wanted), Some(given)) = (call.operand(), head.operand()) else {
            return Err(malformed(call));
        };
        let bound = wanted.items.first().and_then(|term| match term {
            Syntax::Variable(variable) => row.get(variable).cloned(),
            Syntax::Constant(_) => Some(term.clone()),
            _ => None,
        });
        let candidates: Vec<usize> = match (&bound, given.items.first()) {
            (Some(entity), Some(Syntax::Variable(_))) => self.answers_of(&key, head, entity)?,
            _ => (0..self.done.get(&key).map(Vec::len).unwrap_or_default()).collect(),
        };
        let answers = self.done.get(&key).map(Vec::as_slice).unwrap_or_default();
        let mut extended = Vec::new();
        'answers: for at in candidates {
            let answer = &answers[at];
            let mut joined = row.clone();
            for (at, term) in wanted.items.iter().enumerate() {
                let Some(value) = given.items.get(at) else {
                    return Err(Error::Refused(format!(
                        "{call} names an entity, and the query {name} answers of none"
                    )));
                };
                if !unify(term, &fill(value, answer, &BTreeSet::new())?, &mut joined) {
                    continue 'answers;
                }
            }
            for (label, term) in &wanted.terms {
                let Some(value) = given.terms.get(label) else {
                    return Err(Error::Refused(format!(
                        "{call} says `{label}:`, which the query {name} has no field of"
                    )));
                };
                // An optional parameter the answer has absent leaves a
                // variable of the caller's not yet bound absent too; a
                // value the caller says, or has bound, equals no absent.
                if matches!(value, Syntax::Variable(variable) if !answer.contains_key(variable)) {
                    match term {
                        Syntax::Blank => continue,
                        Syntax::Variable(variable) if !joined.contains_key(variable) => continue,
                        _ => continue 'answers,
                    }
                }
                if !unify(term, &fill(value, answer, &BTreeSet::new())?, &mut joined) {
                    continue 'answers;
                }
            }
            extended.push(joined);
        }
        Ok(extended)
    }

    /// The whole of `target` Dialog-DB folded for `row`, a set, and how
    /// many it holds: the folded row whose groups agree with `row`. A
    /// row no fold gives is of a group the conditions did not give, and
    /// holds nothing.
    fn fold(
        &mut self,
        lowered: &Lowered,
        target: &str,
        row: &Row,
    ) -> Result<(Syntax, Syntax), Error> {
        let shared = &lowered.shared;
        let folded = &self.folded[lowered.fold];
        let index = self.folds.entry(lowered.fold).or_insert_with(|| {
            folded
                .iter()
                .enumerate()
                .map(|(at, found)| {
                    let values: Vec<Syntax> = shared
                        .iter()
                        .map(|term| found.get(term).map(written).unwrap_or(Syntax::Blank))
                        .collect();
                    (keyed(values.iter().map(Some)), at)
                })
                .collect()
        });
        let found = index
            .get(&keyed(shared.iter().map(|term| row.get(term))))
            .map(|at| &folded[*at]);
        let members = match found.and_then(|found| found.get(target)) {
            Some(whole) => data::items(whole)?.ok_or_else(|| {
                Error::Refused(format!(
                    "the whole of {target} a fold gave is {whole:?}, which is no list"
                ))
            })?,
            None => Vec::new(),
        };
        let count = found
            .and_then(|found| found.get(&counted(target)).cloned())
            .unwrap_or(Value::UnsignedInt(0));
        let entries = members
            .iter()
            .map(|member| match &lowered.entry {
                // An entry is the record of the row it was read from.
                Some((key, value)) => {
                    let refused = || {
                        Error::Refused(format!(
                            "an entry of {target} a fold gave is {member:?}, which is no record \
                             of {key} and {value}"
                        ))
                    };
                    let record = data::entries(member)?.ok_or_else(refused)?;
                    Ok((
                        written(data::field(&record, key).ok_or_else(refused)?),
                        written(data::field(&record, value).ok_or_else(refused)?),
                    ))
                }
                None => Ok((Syntax::Reference(String::new()), written(member))),
            })
            .collect::<Result<Vec<_>, Error>>()?;
        Ok((
            collection(entries, lowered.entry.is_none()),
            Syntax::Constant(count),
        ))
    }

    /// The whole of what a collecting read gives for `row`: a map of
    /// key to value for entries, a set otherwise. Nothing is `{}`. A
    /// read's rows are grouped once by the terms it shares with the rest.
    fn whole(&mut self, collect: &Collect, row: &Row) -> Result<Syntax, Error> {
        let matched: Vec<Row> = match &collect.source {
            Source::Rows(rows) => {
                let mut wanted = Vec::new();
                collect.item.variables(&mut wanted);
                let shared: Vec<String> = rows
                    .columns
                    .iter()
                    .filter(|column| !wanted.contains(column))
                    .cloned()
                    .collect();
                let first = rows.runs.first().copied().unwrap_or_default();
                if !self.read.contains_key(&first) {
                    self.rows(rows)?;
                }
                let read = self.read.get(&first).map(Vec::as_slice).unwrap_or_default();
                let groups = self.grouped.entry(first).or_insert_with(|| {
                    let mut groups: HashMap<String, Vec<usize>> = HashMap::new();
                    for (at, found) in read.iter().enumerate() {
                        groups
                            .entry(keyed(shared.iter().map(|column| found.get(column))))
                            .or_default()
                            .push(at);
                    }
                    groups
                });
                groups
                    .get(&keyed(shared.iter().map(|column| row.get(column))))
                    .map(|found| found.iter().map(|at| read[*at].clone()).collect())
                    .unwrap_or_default()
            }
            Source::Call(call) => self.called(call, row)?,
        };
        let absent = match &collect.source {
            Source::Rows(rows) => rows.optional.clone(),
            Source::Call(call) => self.selection.absent_in(call),
        };
        if collect.repeat {
            // The rows of a read in the order of their values, column by
            // column; a call's in the order of its answers.
            let mut matched = matched;
            if let Source::Rows(rows) = &collect.source {
                matched.sort_by_key(|found| {
                    rows.columns
                        .iter()
                        .map(|column| {
                            found
                                .get(column)
                                .map(ToString::to_string)
                                .unwrap_or_default()
                        })
                        .collect::<Vec<_>>()
                });
            }
            let items = matched
                .iter()
                .map(|found| build(&collect.item, found, &absent))
                .collect::<Result<Vec<_>, Error>>()?;
            return Ok(Syntax::Tuple(items));
        }
        let mut entries: Vec<(Syntax, Syntax)> = Vec::new();
        for found in &matched {
            let entry = match &collect.item {
                Syntax::Map(pair) => match pair.as_slice() {
                    [(key, value)] => (fill(key, found, &absent)?, fill(value, found, &absent)?),
                    _ => return Err(malformed(&collect.item)),
                },
                member => (
                    Syntax::Reference(String::new()),
                    fill(member, found, &absent)?,
                ),
            };
            entries.push(entry);
        }
        let set = !matches!(collect.item, Syntax::Map(_));
        Ok(collection(entries, set))
    }
}

/// Entries put in order, each once: a map by its keys, and a set, whose
/// keys are all the empty parameter name, by its members. Of two entries under
/// one key the first is kept.
fn gathered(mut entries: Vec<(Syntax, Syntax)>) -> Vec<(Syntax, Syntax)> {
    entries.sort_by(|(a, x), (b, y)| order(a, b).then_with(|| order(x, y)));
    let set = entries
        .iter()
        .all(|(key, _)| matches!(key, Syntax::Reference(name) if name.is_empty()));
    entries.dedup_by(|(b, y), (a, x)| if set { y == x } else { a == b });
    entries
}

/// `row` with every map in it in the order of its keys: what two rows
/// that say the same are told apart by, whatever order their maps were
/// built in.
fn canonical_row(row: &Row) -> Row {
    fn canonical(tree: &Syntax) -> Syntax {
        match tree {
            Syntax::Map(entries) => {
                let mut entries: Vec<(Syntax, Syntax)> = entries
                    .iter()
                    .map(|(key, value)| (canonical(key), canonical(value)))
                    .collect();
                entries.sort_by(|(a, x), (b, y)| order(a, b).then_with(|| order(x, y)));
                Syntax::Map(entries)
            }
            Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(canonical).collect()),
            Syntax::Application(operator, operand) => Syntax::Application(
                Box::new(canonical(operator)),
                crate::syntax::Parameters {
                    items: operand.items.iter().map(canonical).collect(),
                    terms: operand
                        .terms
                        .iter()
                        .map(|(label, term)| (label.clone(), canonical(term)))
                        .collect(),
                },
            ),
            other => other.clone(),
        }
    }
    row.iter()
        .map(|(name, value)| (name.clone(), canonical(value)))
        .collect()
}

/// Whether `pattern` holds of `value`, binding in `row` the variables
/// it holds that are not bound yet.
fn unify(pattern: &Syntax, value: &Syntax, row: &mut Row) -> bool {
    match pattern {
        Syntax::Blank => true,
        Syntax::Variable(name) => match row.get(name) {
            Some(bound) => bound == value,
            None => {
                row.insert(name.clone(), value.clone());
                true
            }
        },
        Syntax::Map(patterns) => {
            let Syntax::Map(entries) = value else {
                return false;
            };
            // A record that names some members and holds the others,
            // `{:title ?x ... _}`: a use of a query that asks for fewer
            // members than its answer has. What follows `...` takes the
            // members not named, as a record.
            if let Some(at) = patterns.iter().position(|(key, _)| rest(key)) {
                // A member named `(option ?x)` may be missing: where the
                // record holds it, `?x` is its value, and where it does
                // not, `?x` is left with none.
                let mut named: Vec<(Syntax, Syntax)> = Vec::new();
                for (index, (key, wanted)) in patterns.iter().enumerate() {
                    if index == at {
                        continue;
                    }
                    match crate::phase::option(wanted) {
                        Some(inner) => {
                            if entries.iter().any(|(given, _)| given == key) {
                                named.push((key.clone(), inner.clone()));
                            }
                        }
                        None => named.push((key.clone(), wanted.clone())),
                    }
                }
                let optional: Vec<&Syntax> = patterns
                    .iter()
                    .filter(|(_, wanted)| crate::phase::option(wanted).is_some())
                    .map(|(key, _)| key)
                    .collect();
                let others: Vec<(Syntax, Syntax)> = entries
                    .iter()
                    .filter(|(given, _)| {
                        !named.iter().any(|(key, _)| key == given) && !optional.contains(&given)
                    })
                    .cloned()
                    .collect();
                let held: Vec<(Syntax, Syntax)> = entries
                    .iter()
                    .filter(|(given, _)| named.iter().any(|(key, _)| key == given))
                    .cloned()
                    .collect();
                return unify(&Syntax::Map(named), &Syntax::Map(held), row)
                    && unify(&patterns[at].1, &Syntax::Map(others), row);
            }
            if patterns.len() != entries.len() {
                return false;
            }
            // A record says the same in any order: an entry is found by
            // its key. An entry whose key is a variable, `{?k ?v}`, is the
            // map's one entry.
            if let ([(key @ Syntax::Variable(_), wanted)], [(given, value)]) =
                (patterns.as_slice(), entries.as_slice())
            {
                return unify(key, given, row) && unify(wanted, value, row);
            }
            patterns.iter().all(|(key, wanted)| {
                entries
                    .iter()
                    .find(|(given, _)| given == key)
                    .is_some_and(|(_, value)| unify(wanted, value, row))
            })
        }
        Syntax::Tuple(patterns) => match value {
            Syntax::Tuple(items) if items.len() == patterns.len() => patterns
                .iter()
                .zip(items)
                .all(|(wanted, item)| unify(wanted, item, row)),
            _ => false,
        },
        literal => literal == value,
    }
}

/// The variables `tree` reads as members that may be missing, `(option
/// ?x)`.
fn options_in(tree: &Syntax) -> Vec<String> {
    let mut found = Vec::new();
    fn walk(tree: &Syntax, found: &mut Vec<String>) {
        if let Some(Syntax::Variable(name)) = crate::phase::option(tree) {
            found.push(name.clone());
            return;
        }
        match tree {
            Syntax::Application(_, operand) => {
                operand.items.iter().for_each(|item| walk(item, found));
                operand.terms.values().for_each(|term| walk(term, found));
            }
            Syntax::Map(entries) => entries.iter().for_each(|(_, value)| walk(value, found)),
            Syntax::Tuple(items) => items.iter().for_each(|item| walk(item, found)),
            _ => {}
        }
    }
    walk(tree, &mut found);
    found
}

/// Whether `key` is `...`, what takes the members of a record not named.
fn rest(key: &Syntax) -> bool {
    matches!(key, Syntax::Reference(name) if name == crate::pattern::REST)
}

/// A tree with each variable a row binds put in by what it is bound to.
/// A term whose variable is an optional column the row holds no value
/// for is left out, as a select of a concept leaves out an absent field.
/// Any other variable the row does not bind is refused: an answer with a
/// variable in it would say nothing true.
fn fill(tree: &Syntax, row: &Row, absent: &BTreeSet<String>) -> Result<Syntax, Error> {
    Ok(match tree {
        Syntax::Variable(name) => row.get(name).cloned().ok_or_else(|| {
            Error::Refused(format!(
                "an answer leaves ?{name} unbound, which no optional field binds"
            ))
        })?,
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(fill(operator, row, absent)?),
            Parameters {
                items: operand
                    .items
                    .iter()
                    .map(|item| fill(item, row, absent))
                    .collect::<Result<_, _>>()?,
                terms: operand
                    .terms
                    .iter()
                    .filter(|(_, term)| {
                        !matches!(term, Syntax::Variable(name) if absent.contains(name) && !row.contains_key(name))
                    })
                    .map(|(label, term)| Ok((label.clone(), fill(term, row, absent)?)))
                    .collect::<Result<_, Error>>()?,
            },
        ),
        // A record that holds members it does not name, `... _`, is
        // answered with those it names.
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .filter(|(key, value)| !(rest(key) && matches!(value, Syntax::Blank)))
                .map(|(key, value)| Ok((fill(key, row, absent)?, fill(value, row, absent)?)))
                .collect::<Result<_, Error>>()?,
        ),
        Syntax::Tuple(items) => Syntax::Tuple(
            items
                .iter()
                .map(|item| fill(item, row, absent))
                .collect::<Result<_, _>>()?,
        ),
        other => other.clone(),
    })
}

/// What `(is ?x shape)` binds `?x` to in `row`: a record, a function of
/// what was collected, or a term. `optional` holds the variables only a
/// field that may be missing binds, which `row` may have absent.
///
/// Markup is built so too (`design/relations/haiku/guide.md`, "Pages"):
///
/// - an element, a list whose first item is a keyword, that uses an
///   optional variable with no value is left out of what holds it;
/// - `(... ?x)`, where a repeat was collected, puts each item of it in
///   place, so `[:ul (... ?rows)]` holds one `[:li …]` per row, and none
///   where nothing matched.
fn build(shape: &Syntax, row: &Row, optional: &BTreeSet<String>) -> Result<Syntax, Error> {
    let build = |shape: &Syntax| build(shape, row, optional);
    Ok(match shape {
        Syntax::Variable(name) => row
            .get(name)
            .cloned()
            .ok_or_else(|| Error::Refused(format!("?{name} is bound by nothing the query says")))?,
        // A member whose variable has no value in the row, one only an
        // optional field binds, is left out of the record, as a record
        // a rule builds leaves out an absent optional member.
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .filter(|(_, value)| {
                    !matches!(value, Syntax::Variable(name) if !row.contains_key(name))
                })
                .map(|(key, value)| Ok((build(key)?, build(value)?)))
                .collect::<Result<_, Error>>()?,
        ),
        Syntax::Tuple(items) => {
            let mut built = Vec::new();
            for item in items {
                if let Some(Syntax::Variable(whole)) = spliced(item) {
                    match row.get(whole) {
                        Some(Syntax::Tuple(each)) => built.extend(each.iter().cloned()),
                        Some(other) => {
                            return Err(Error::Refused(format!(
                                "{item} repeats ?{whole}, which is {other} and no list of rows"
                            )));
                        }
                        None => {
                            return Err(Error::Refused(format!(
                                "{item} repeats ?{whole}, which nothing collected"
                            )));
                        }
                    }
                    continue;
                }
                if element(item) && absent_in(item, row, optional) {
                    continue;
                }
                built.push(build(item)?);
            }
            Syntax::Tuple(built)
        }
        Syntax::Application(..) if shape.applies() == Some(STR) => {
            let mut text = String::new();
            for part in items(shape) {
                match build(part)? {
                    Syntax::Constant(Value::String(part)) => text.push_str(&part),
                    Syntax::Constant(Value::Entity(entity)) => text.push_str(entity.as_str()),
                    Syntax::Constant(part @ (Value::UnsignedInt(_)
                    | Value::SignedInt(_)
                    | Value::Float(_)
                    | Value::Boolean(_))) => text.push_str(&Syntax::Constant(part).to_string()),
                    other => {
                        return Err(Error::Refused(format!(
                            "{shape}: {other} is no text, entity, number or boolean, which is \
                             what `str` puts in text"
                        )));
                    }
                }
            }
            Syntax::Constant(Value::String(text))
        }
        Syntax::Application(..) if shape.applies() == Some(COUNT) => match items(shape) {
            // The whole of a read Dialog-DB folded, which counted it.
            [Syntax::Variable(whole)] if row.contains_key(&counted(whole)) => {
                row[&counted(whole)].clone()
            }
            [whole] => match build(whole)? {
                built if entries_of(&built).is_some() => Syntax::Constant(Value::UnsignedInt(
                    (entries_of(&built).map_or(0, <[_]>::len) as u64).into(),
                )),
                other => {
                    return Err(Error::Refused(format!(
                        "{shape}: {other} is not the whole of a field, and count counts what was \
                         gathered, `(distinct ?x)`, which is a set: equal values are one. To \
                         count entities, gather something that holds each, a record with the \
                         entity in it, and count that: `(query (item/card ?t is: ?c) (item ?t \
                         title: ?x) (is ?c {{:id ?t :title ?x}}))`, then `(item/card _ is: \
                         (distinct ?cards))` and `(count ?cards)`"
                    )));
                }
            },
            _ => {
                return Err(Error::Refused(format!(
                    "{shape}: count takes one collection"
                )));
            }
        },
        Syntax::Application(..) => return Err(unknown_function(shape)),
        other => other.clone(),
    })
}

/// The variable `(... ?x)` splices in, where `item` is that.
fn spliced(item: &Syntax) -> Option<&Syntax> {
    match item {
        Syntax::Application(operator, operand)
            if matches!(&**operator, Syntax::Reference(word) if word == crate::pattern::REST)
                && operand.terms.is_empty() =>
        {
            match operand.items.as_slice() {
                [whole @ Syntax::Variable(_)] => Some(whole),
                _ => None,
            }
        }
        _ => None,
    }
}

/// Whether `item` is an element of markup: a list whose first item is a
/// keyword, its tag, `[:p "Due " ?due]`.
fn element(item: &Syntax) -> bool {
    matches!(item, Syntax::Tuple(items) if items.first().is_some_and(|tag| tag.as_label().is_some()))
}

/// Whether `tree` uses a variable of `optional` that `row` has no value
/// for.
fn absent_in(tree: &Syntax, row: &Row, optional: &BTreeSet<String>) -> bool {
    let mut names = Vec::new();
    tree.variables(&mut names);
    names
        .iter()
        .any(|name| optional.contains(name) && !row.contains_key(name))
}

/// What a function of a collection other than `count` is refused with.
pub fn unknown_function(shape: &Syntax) -> Error {
    Error::Unsupported(format!(
        "{shape}: the one function of what was collected there is yet is `(count ?x)`, the \
         size of the set; `count-distinct`, `sum`, `min`, `max` and `avg` are not there yet"
    ))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::{Row, Syntax, fill};
    use crate::{Error, parse};

    fn call(text: &str) -> Syntax {
        parse(text).unwrap().remove(0)
    }

    /// `fill` leaves out a term whose variable the row lacks only when
    /// that variable is an optional column; any other unbound term is
    /// refused, never handed on as an answer.
    #[test]
    fn it_leaves_out_only_an_optional_term_a_row_lacks() {
        let tree = call("(account/retired ?a is: ?r)");
        let mut row = Row::new();
        row.insert("a".into(), call("account:bob"));
        let optional = BTreeSet::from(["r".to_string()]);
        assert_eq!(
            fill(&tree, &row, &optional).unwrap().to_string(),
            "(account/retired account:bob)"
        );
        assert!(matches!(
            fill(&tree, &row, &BTreeSet::new()),
            Err(Error::Refused(message)) if message.contains("?r")
        ));
        assert!(matches!(
            fill(&call("(account/retired ?b is: ?r)"), &row, &optional),
            Err(Error::Refused(message)) if message.contains("?b")
        ));
    }
}
