//! Formulas the engine declares and a crate of dialog's own supplies.
//!
//! The formulas and resolvers the engine knows are a closed set, and
//! each is on every replica: a query that asks one means the same
//! wherever it runs, whoever embeds dialog. Four more are declared here,
//! by name and by their cells, and their code is not the engine's:
//!
//! | declared | of | gives a row for |
//! |---|---|---|
//! | the formula `syntax/read` | `text` | each form read: `at`, `tree`, and its range |
//! | the formula `syntax/expand` | `tree` | the form: `expanded`, the forms it expands to by the prelude's rules about syntax, and `said`, what is refused of it |
//! | the resolver `syntax/analyze` | `forms` | each thing said of a form of the document: `at`, `severity`, `code`, `message`, `path` |
//! | the resolver `syntax/stored` | `of` and `like`, or either, or nothing | each definition stored: `of`, its entity, `is`, its form, and `found`, what stands where `like` names a part |
//!
//! Their implementation is supplied by the crate that has it, the
//! notation, to the environment a query runs in (`supply_read`,
//! `supply_expand`, `supply_analyze`, `supply_stored`, hidden from these docs: for dialog's own crates
//! alone), which holds it ([`Holds`](dialog_common::Holds)), and a premise asking
//! one finds it there when it is evaluated. A row it computes is held to
//! the cells declared here before it is written: a value for a cell not
//! declared as an output ([`EvaluationError::UndeclaredOutput`](crate::error::EvaluationError::UndeclaredOutput)), an
//! output left out ([`EvaluationError::MissingOutput`](crate::error::EvaluationError::MissingOutput)) or a value its
//! cell's type does not admit ([`EvaluationError::MistypedOutput`](crate::error::EvaluationError::MistypedOutput))
//! fails the query, naming the formula and the cell. A premise asking
//! one where the environment holds no implementation fails the query,
//! naming it ([`EvaluationError::Unsupplied`](crate::error::EvaluationError::Unsupplied)), before any row is read:
//! never a query that answers nothing.
//!
//! What is locked and what is not:
//!
//! - **Locked:** the names and the cells are the engine's. No crate adds
//!   a formula: a premise names one of these or one of the built-ins,
//!   and nothing else deserializes.
//! - **Not locked:** [`Holds`](dialog_common::Holds) is open, so any code holding the
//!   environment can supply an implementation under these names. That
//!   is not offered as an extension point and not stable; it is how the
//!   notation's code reaches the engine without the engine depending on
//!   it.
//!
//! **No rule holds one, for now.** A built-in formula is on every
//! replica. One whose implementation comes from another crate is only
//! where that crate is linked, and what it does would become part of
//! what a stored rule means. So a rule holding any of them is refused when it
//! is compiled ([`TypeError::SuppliedInRule`](crate::error::TypeError::SuppliedInRule)), and they are asked in a
//! [`PremiseQuery`](crate::query::PremiseQuery) alone. Opening rules to
//! them later is that one refusal removed, once two things are true: what
//! the implementation does is versioned in what a replica stores, as a
//! rule's body format is, so a stored rule says which reading it means;
//! and a replica whose environment holds no implementation judges such a
//! rule when the rule set is assembled, as a rule it does not evaluate
//! (`RuleError`, the quarantine every rule a replica cannot compile
//! goes to), not as an [`EvaluationError`](crate::error::EvaluationError) when a query asks it.

use std::fmt;
use std::sync::{Arc, LazyLock};

use dialog_capability::Provider;
use dialog_common::{ConditionalSend, ConditionalSync, Holds};
use dialog_corpus::selector::Constrained;
use dialog_corpus::{Entity, Fact, FactViewStream as _, Select, Selector};
use futures_util::TryStreamExt as _;
#[cfg(not(target_arch = "wasm32"))]
use futures_util::future::BoxFuture;
#[cfg(target_arch = "wasm32")]
use futures_util::future::LocalBoxFuture;
use serde::{Deserialize, Serialize};

use crate::corpus::Type as ValueType;
use crate::error::{EvaluationError, TypeError};
use crate::formula::bindings::Bindings;
use crate::formula::cell::Cells;
use crate::formula::query::{FormulaQuery, PARAM_COST};
use crate::resolver::rows;
use crate::scope::Scope;
use crate::selection::{Match, Selection};
use crate::source::PassedOver;
use crate::term::Term;
use crate::type_system::Type as Kind;
use crate::types::Any;
use crate::{Binding, Parameters, Value, try_stream};

/// The formula that reads a text's forms.
pub const READ: &str = "syntax/read";

/// The formula that expands a form by the rules about syntax of the
/// notation's prelude.
pub const EXPAND: &str = "syntax/expand";

/// The resolver that says what is refused of a form, and what is said
/// of it without refusing.
pub const ANALYZE: &str = "syntax/analyze";

/// The resolver that gives each definition stored as the form it is.
pub const STORED: &str = "syntax/stored";

/// One row an implementation gives: the value of each output cell, by
/// the cell's name.
pub type Output = Vec<(&'static str, Value)>;

/// What [`SyntaxAnalyze::analyze`] gives: the rows, once it has read
/// what it needs. `Send` where the target has threads.
#[cfg(not(target_arch = "wasm32"))]
pub type Selected<'s> = BoxFuture<'s, Result<Vec<Output>, EvaluationError>>;
/// What [`SyntaxAnalyze::analyze`] gives: the rows, once it has read
/// what it needs.
#[cfg(target_arch = "wasm32")]
pub type Selected<'s> = LocalBoxFuture<'s, Result<Vec<Output>, EvaluationError>>;

/// What [`Facts::select`] gives: the facts a selector matches. `Send`
/// where the target has threads.
#[cfg(not(target_arch = "wasm32"))]
pub type Matched<'s> = BoxFuture<'s, Result<Vec<Fact>, EvaluationError>>;
/// What [`Facts::select`] gives: the facts a selector matches.
#[cfg(target_arch = "wasm32")]
pub type Matched<'s> = LocalBoxFuture<'s, Result<Vec<Fact>, EvaluationError>>;

/// What [`Facts::pass_over`] gives. `Send` where the target has threads.
#[cfg(not(target_arch = "wasm32"))]
pub type Passed<'s> = BoxFuture<'s, ()>;
/// What [`Facts::pass_over`] gives.
#[cfg(target_arch = "wasm32")]
pub type Passed<'s> = LocalBoxFuture<'s, ()>;

/// The facts of the revision a query reads, as an implementation reads
/// them: through the query's own environment, so what it reads is the
/// query's demand, as a scan's is, and a subscription is evaluated again
/// when what it read changes.
pub trait Facts: ConditionalSync {
    /// The facts `selector` matches.
    fn select(&self, selector: Selector<Constrained>) -> Matched<'_>;

    /// Says that the stored definition `of` is left out of the answer, and
    /// why.
    fn pass_over(&self, of: Entity, why: String) -> Passed<'_>;
}

/// The implementation of `syntax/read`: the rows for a text, one a
/// form, each of the cells declared for it.
pub trait SyntaxRead: fmt::Debug + ConditionalSend + ConditionalSync {
    /// The forms of `text`. The same text gives the same rows.
    fn read(&self, text: &str) -> Result<Vec<Output>, EvaluationError>;
}

/// The implementation of `syntax/expand`: the one row for a form as
/// data, of the cells declared for it. What it gives is a function of
/// the form alone, and of the rules about syntax the implementation
/// is built with: it reads nothing else.
pub trait SyntaxExpand: fmt::Debug + ConditionalSend + ConditionalSync {
    /// What `tree` expands to, and what is refused of it. The same tree
    /// gives the same row.
    fn expand(&self, tree: &Value) -> Result<Output, EvaluationError>;
}

/// The implementation of `syntax/analyze`: the rows for a document,
/// one a thing said of one of its forms, each of the cells declared for
/// it. It is given the document's forms at once, in the order written,
/// so what it says of one form may depend on the others: a rule on the
/// concept a form above it defines. Each row's `at` is the place of the
/// form it is about among `forms`, from zero, as `syntax/read`'s `at`
/// is among the forms it reads. It may read the facts it needs, the
/// definitions a form uses that the document does not, through `facts`.
pub trait SyntaxAnalyze: fmt::Debug + ConditionalSend + ConditionalSync {
    /// What is said of the forms of a document, read against `facts`.
    fn analyze<'s>(&'s self, forms: &'s [Value], facts: &'s dyn Facts) -> Selected<'s>;
}

/// The implementation of `syntax/stored`: a row for each definition the
/// revision holds, each of the cells declared for it.
pub trait SyntaxStored: fmt::Debug + ConditionalSend + ConditionalSync {
    /// The definitions stored, or the one stored under `of` where it is
    /// given, read through `facts`: where `like` is given, those alone that
    /// are like it, one row for each way.
    fn stored<'s>(
        &'s self,
        of: Option<&'s Entity>,
        like: Option<&'s Value>,
        facts: &'s dyn Facts,
    ) -> Selected<'s>;
}

/// The key the environment holds a reader under.
const READER: &str = "dialog-query/supplied/syntax/read";

/// The key the environment holds an expander under.
const EXPANDER: &str = "dialog-query/supplied/syntax/expand";

/// The key the environment holds an analyzer under.
const ANALYZER: &str = "dialog-query/supplied/syntax/analyze";

/// The key the environment holds what says the definitions stored under.
const STORE: &str = "dialog-query/supplied/syntax/stored";

struct Store(Arc<dyn SyntaxStored>);

struct Reader(Arc<dyn SyntaxRead>);

struct Expander(Arc<dyn SyntaxExpand>);

struct Analyzer(Arc<dyn SyntaxAnalyze>);

/// Hold `implementation` in `env` as what `syntax/read` asks, in place
/// of any held before.
///
/// For dialog's own crates, the notation's, and nobody else: whatever
/// `env` holds here is what every query run through it means by
/// `syntax/read`, so another implementation makes a query's answer
/// depend on which code is linked where it runs, which no replica can
/// see. It is hidden from the docs for that reason; see the module's.
#[doc(hidden)]
pub fn supply_read(env: &(impl Holds + ?Sized), implementation: Arc<dyn SyntaxRead>) {
    env.hold(READER.into(), Arc::new(Reader(implementation)));
}

/// Hold `implementation` in `env` as what `syntax/expand` asks, in
/// place of any held before.
///
/// For dialog's own crates, the notation's, and nobody else, as
/// [`supply_read`] is: hidden from the docs for the same reason.
#[doc(hidden)]
pub fn supply_expand(env: &(impl Holds + ?Sized), implementation: Arc<dyn SyntaxExpand>) {
    env.hold(EXPANDER.into(), Arc::new(Expander(implementation)));
}

/// Hold `implementation` in `env` as what `syntax/analyze` asks, in
/// place of any held before.
///
/// For dialog's own crates, the notation's, and nobody else: whatever
/// `env` holds here is what every query run through it means by
/// `syntax/analyze`, so another implementation makes a query's answer
/// depend on which code is linked where it runs, which no replica can
/// see. It is hidden from the docs for that reason; see the module's.
#[doc(hidden)]
pub fn supply_analyze(env: &(impl Holds + ?Sized), implementation: Arc<dyn SyntaxAnalyze>) {
    env.hold(ANALYZER.into(), Arc::new(Analyzer(implementation)));
}

/// Hold `implementation` in `env` as what `syntax/stored` asks, in
/// place of any held before.
///
/// For dialog's own crates, the notation's, and nobody else, as
/// [`supply_read`] is: hidden from the docs for the same reason.
#[doc(hidden)]
pub fn supply_stored(env: &(impl Holds + ?Sized), implementation: Arc<dyn SyntaxStored>) {
    env.hold(STORE.into(), Arc::new(Store(implementation)));
}

/// What says the definitions stored, if `env` holds one.
fn store(env: &(impl Holds + ?Sized)) -> Option<Arc<dyn SyntaxStored>> {
    let held = env.held(STORE)?;
    held.downcast_ref::<Store>().map(|store| store.0.clone())
}

/// The reader `env` holds, if one.
pub(crate) fn reader(env: &(impl Holds + ?Sized)) -> Option<Arc<dyn SyntaxRead>> {
    let held = env.held(READER)?;
    held.downcast_ref::<Reader>().map(|reader| reader.0.clone())
}

/// The expander `env` holds, if one.
pub(crate) fn expander(env: &(impl Holds + ?Sized)) -> Option<Arc<dyn SyntaxExpand>> {
    let held = env.held(EXPANDER)?;
    held.downcast_ref::<Expander>()
        .map(|expander| expander.0.clone())
}

/// The analyzer `env` holds, if one.
pub(crate) fn analyzer(env: &(impl Holds + ?Sized)) -> Option<Arc<dyn SyntaxAnalyze>> {
    let held = env.held(ANALYZER)?;
    held.downcast_ref::<Analyzer>()
        .map(|analyzer| analyzer.0.clone())
}

/// The cells of a range, beside a formula's own.
const RANGE: [(&str, &str); 4] = [
    ("start-line", "the line it starts on, from zero"),
    (
        "start-character",
        "the UTF-16 unit it starts at on that line, from zero",
    ),
    ("end-line", "the line it ends on, from zero"),
    (
        "end-character",
        "the UTF-16 unit just past its end on that line, from zero",
    ),
];

fn natural() -> Option<Kind> {
    Some(Kind::from(ValueType::UnsignedInt))
}

fn text() -> Option<Kind> {
    Some(Kind::from(ValueType::String))
}

pub(crate) static READ_CELLS: LazyLock<Cells> = LazyLock::new(|| {
    Cells::define(|builder| {
        builder.cell("text", text()).the("the text").required();
        builder
            .cell("at", natural())
            .the("the form's place among the forms read, from zero")
            .output(0);
        builder.cell("tree", None).the("the form as data").output(0);
        for (cell, about) in RANGE {
            builder.cell(cell, natural()).the(about).output(0);
        }
    })
});

const READ_OUTPUTS: [&str; 6] = [
    "at",
    "tree",
    "start-line",
    "start-character",
    "end-line",
    "end-character",
];

pub(crate) static EXPAND_CELLS: LazyLock<Cells> = LazyLock::new(|| {
    Cells::define(|builder| {
        builder
            .cell("tree", None)
            .the("the form as data, as `syntax/read` gives a form's `tree`")
            .required();
        builder
            .cell("expanded", Some(Kind::from(ValueType::Tuple)))
            .the(
                "the forms it expands to, each as data, in order: the claim it declares \
                 beside its rule, where it declares one, then its core form; empty where \
                 it is refused, and where no rule applies to it and it is no core form",
            )
            .output(0);
        builder
            .cell("said", Some(Kind::from(ValueType::Tuple)))
            .the(
                "what is refused of it, each a record of `code`, the kind of refusal as \
                 a word, `message` and `path`, the way to the part refused; empty where \
                 nothing is",
            )
            .output(0);
    })
});

const EXPAND_OUTPUTS: [&str; 2] = ["expanded", "said"];

pub(crate) static ANALYZE_CELLS: LazyLock<Cells> = LazyLock::new(|| {
    Cells::define(|builder| {
        builder
            .cell("forms", Some(Kind::from(ValueType::Tuple)))
            .the(
                "the document's forms, in the order written, each as data, as \
                 `syntax/read` gives a form's `tree`",
            )
            .required();
        builder
            .cell("at", natural())
            .the("the place among the forms of the form it is said of, from zero")
            .output(0);
        builder
            .cell("severity", text())
            .the("\"error\" for a refusal, \"warning\" for what is said without refusing")
            .output(0);
        builder
            .cell("code", text())
            .the("the kind of what is said, as a word")
            .output(0);
        builder
            .cell("message", text())
            .the("what is said")
            .output(0);
        builder
            .cell("path", None)
            .the("the way to the part of the form it is said of")
            .output(0);
    })
});

const ANALYZE_OUTPUTS: [&str; 5] = ["at", "severity", "code", "message", "path"];

pub(crate) static STORED_CELLS: LazyLock<Cells> = LazyLock::new(|| {
    Cells::define(|builder| {
        builder
            .cell("of", Some(Kind::from(ValueType::Entity)))
            .the("the entity of the definition: the one asked for, where it is known")
            .output(0);
        builder
            .cell("is", None)
            .the("the form of the definition, as data")
            .output(0);
        builder
            .cell("like", None)
            .the("what the definition is to be like, as the notation says it: any, where left out")
            .output(0);
        builder
            .cell("found", None)
            .the("what stands in the form for each part `like` names, a map by its name")
            .output(0);
    })
});

const STORED_OUTPUTS: [&str; 3] = ["of", "is", "found"];

/// `rows`, each held to the outputs and the cells declared for
/// `formula`: a value for a cell not declared as an output, an output
/// left out, or a value its cell's type does not admit fails the query.
fn checked(
    formula: &'static str,
    outputs: &[&'static str],
    cells: &Cells,
    rows: Vec<Output>,
) -> Result<Vec<Output>, EvaluationError> {
    for row in &rows {
        for (cell, value) in row {
            if !outputs.contains(cell) {
                return Err(EvaluationError::UndeclaredOutput {
                    formula: formula.into(),
                    cell: (*cell).into(),
                });
            }
            if let Some(kind) = cells.get(cell).and_then(|cell| cell.content_type().clone())
                && !kind.admits(value)
            {
                return Err(EvaluationError::MistypedOutput {
                    formula: formula.into(),
                    cell: (*cell).into(),
                    expected: Box::new(kind),
                    actual: value.data_type(),
                });
            }
        }
        if let Some(cell) = outputs
            .iter()
            .find(|cell| !row.iter().any(|(given, _)| given == *cell))
        {
            return Err(EvaluationError::MissingOutput {
                formula: formula.into(),
                cell: (*cell).into(),
            });
        }
    }
    Ok(rows)
}

/// A premise asking `syntax/read`: the terms of its cells.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "Parameters", into = "Parameters")]
pub struct SyntaxReadQuery {
    terms: Parameters,
}

impl SyntaxReadQuery {
    /// `syntax/read` applied to `terms`, held to its cells.
    pub fn new(terms: Parameters) -> Result<Self, TypeError> {
        Ok(Self {
            terms: READ_CELLS.conform(terms)?,
        })
    }

    /// The terms of its cells.
    pub fn terms(&self) -> &Parameters {
        &self.terms
    }

    /// What one row in costs, for planning.
    pub(crate) fn cost() -> usize {
        PARAM_COST * READ_CELLS.count()
    }

    /// The matches the reader's rows make of `matched`: each row held to
    /// the cells declared for `syntax/read`, then written to its own
    /// copy of the row in, a row whose value disagrees with what it
    /// binds already filtered, as every formula's is. A text the row in
    /// does not bind as text is a row that does not match.
    pub(crate) fn expand(
        &self,
        matched: Match,
        reader: &dyn SyntaxRead,
    ) -> Result<Vec<Match>, EvaluationError> {
        let mut bindings = Bindings::new(
            Arc::new(FormulaQuery::SyntaxRead(self.clone())),
            matched,
            self.terms.clone(),
        );
        let text: String = match bindings.read("text") {
            Ok(text) => text,
            Err(
                EvaluationError::Conflict { .. }
                | EvaluationError::Absent { .. }
                | EvaluationError::TypeMismatch { .. },
            ) => return Ok(Vec::new()),
            Err(error) => return Err(error),
        };
        let rows = checked(READ, &READ_OUTPUTS, &READ_CELLS, reader.read(&text)?)?;
        written(&bindings, rows)
    }
}

/// The matches `rows` make of the row in `bindings` holds: each written
/// to its own copy of the row in, a row whose value disagrees with what
/// it binds already filtered, as every formula's is.
fn written(bindings: &Bindings, rows: Vec<Output>) -> Result<Vec<Match>, EvaluationError> {
    let mut matches = Vec::new();
    for output in rows {
        let mut row = bindings.clone();
        // An output the premise gives no term is one its asker did not
        // ask for.
        let written = output
            .iter()
            .filter(|(cell, _)| bindings.terms().get(cell).is_some())
            .try_for_each(|(cell, value)| row.write(cell, value));
        match written {
            Ok(()) => matches.push(row.source),
            // The value disagrees with what the row binds already: the
            // row does not match.
            Err(EvaluationError::Conflict { .. }) => continue,
            Err(error) => return Err(error),
        }
    }
    Ok(matches)
}

impl TryFrom<Parameters> for SyntaxReadQuery {
    type Error = TypeError;

    fn try_from(terms: Parameters) -> Result<Self, TypeError> {
        Self::new(terms)
    }
}

impl From<SyntaxReadQuery> for Parameters {
    fn from(query: SyntaxReadQuery) -> Self {
        query.terms
    }
}

/// A premise asking `syntax/expand`: the terms of its cells.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "Parameters", into = "Parameters")]
pub struct SyntaxExpandQuery {
    terms: Parameters,
}

impl SyntaxExpandQuery {
    /// `syntax/expand` applied to `terms`, held to its cells.
    pub fn new(terms: Parameters) -> Result<Self, TypeError> {
        Ok(Self {
            terms: EXPAND_CELLS.conform(terms)?,
        })
    }

    /// The terms of its cells.
    pub fn terms(&self) -> &Parameters {
        &self.terms
    }

    /// What one row in costs, for planning.
    pub(crate) fn cost() -> usize {
        PARAM_COST * EXPAND_CELLS.count()
    }

    /// The match the expander's row makes of `matched`, the row held to
    /// the cells declared for `syntax/expand` and written as
    /// [`SyntaxReadQuery::expand`] writes the reader's. A row in that
    /// binds no tree is a row that does not match.
    pub(crate) fn expand(
        &self,
        matched: Match,
        expander: &dyn SyntaxExpand,
    ) -> Result<Vec<Match>, EvaluationError> {
        let mut bindings = Bindings::new(
            Arc::new(FormulaQuery::SyntaxExpand(self.clone())),
            matched,
            self.terms.clone(),
        );
        let tree = match bindings.resolve("tree") {
            Ok(tree) => tree,
            Err(EvaluationError::Conflict { .. } | EvaluationError::Absent { .. }) => {
                return Ok(Vec::new());
            }
            Err(error) => return Err(error),
        };
        let rows = checked(
            EXPAND,
            &EXPAND_OUTPUTS,
            &EXPAND_CELLS,
            vec![expander.expand(&tree)?],
        )?;
        written(&bindings, rows)
    }
}

impl TryFrom<Parameters> for SyntaxExpandQuery {
    type Error = TypeError;

    fn try_from(terms: Parameters) -> Result<Self, TypeError> {
        Self::new(terms)
    }
}

impl From<SyntaxExpandQuery> for Parameters {
    fn from(query: SyntaxExpandQuery) -> Self {
        query.terms
    }
}

static BLANK: LazyLock<Term<Any>> = LazyLock::new(Term::blank);

/// A premise asking `syntax/analyze`: the terms of its cells. Its
/// `forms` is a list the asker gives, a constant or one a fact holds:
/// no fold builds an ordered list from rows, so a query cannot gather
/// it from `syntax/read`'s.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "Parameters", into = "Parameters")]
pub struct SyntaxAnalyzeQuery {
    terms: Parameters,
}

impl SyntaxAnalyzeQuery {
    /// `syntax/analyze` applied to `terms`, held to its cells.
    pub fn new(terms: Parameters) -> Result<Self, TypeError> {
        Ok(Self {
            terms: ANALYZE_CELLS.conform(terms)?,
        })
    }

    /// The terms of its cells.
    pub fn terms(&self) -> &Parameters {
        &self.terms
    }

    /// The term of the forms it analyzes: what a join binds before it
    /// can be asked.
    pub(crate) fn forms(&self) -> &Term<Any> {
        self.terms.get("forms").unwrap_or(&BLANK)
    }

    /// Replace each term `terms` names; the others keep theirs.
    pub(crate) fn replace(&mut self, terms: &Parameters) {
        for (cell, term) in terms.iter() {
            self.terms.insert(cell.clone(), term.clone());
        }
    }

    /// The rows `analyzer` gives for each row of `selection`, read
    /// through `env`, held to the cells declared for `syntax/analyze`.
    /// A row in that binds no forms, or binds them to a value that is not
    /// a list, gives none, as a formula's row in whose input does not
    /// read as its cell's type does not match.
    pub(crate) fn evaluate<'a, Env, M: Selection + 'a>(
        self,
        env: &'a Env,
        selection: M,
    ) -> impl Selection + 'a
    where
        Env: Scope<'a>,
    {
        let held = analyzer(env);
        try_stream! {
            let analyzer = held.ok_or_else(|| EvaluationError::Unsupplied {
                formula: ANALYZE.into(),
            })?;
            let facts = Through(env);
            for await candidate in selection {
                let base = candidate?;
                let document = match self.forms() {
                    Term::Constant(value) => value.clone(),
                    term => match base.lookup(term) {
                        Ok(Binding::Present(value)) => value,
                        _ => continue,
                    },
                };
                let forms: Vec<Value> = match &document {
                    Value::Composite(list) if list.is_tuple() => list.items().collect(),
                    _ => continue,
                };
                let produced = checked(
                    ANALYZE,
                    &ANALYZE_OUTPUTS,
                    &ANALYZE_CELLS,
                    analyzer.analyze(&forms, &facts).await?,
                )?;
                let projected = produced
                    .into_iter()
                    .map(|row| {
                        row.into_iter()
                            .filter_map(|(cell, value)| Some((self.terms.get(cell)?, Some(value))))
                            .collect()
                    })
                    .collect();
                for row in rows(&base, projected)? {
                    yield row;
                }
            }
        }
    }
}

impl TryFrom<Parameters> for SyntaxAnalyzeQuery {
    type Error = TypeError;

    fn try_from(terms: Parameters) -> Result<Self, TypeError> {
        Self::new(terms)
    }
}

impl From<SyntaxAnalyzeQuery> for Parameters {
    fn from(query: SyntaxAnalyzeQuery) -> Self {
        query.terms
    }
}

/// A premise asking `syntax/stored`: the terms of its cells. It needs none
/// of them bound: with no `of` it gives every definition stored.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "Parameters", into = "Parameters")]
pub struct SyntaxStoredQuery {
    terms: Parameters,
}

impl SyntaxStoredQuery {
    /// `syntax/stored` applied to `terms`, held to its cells.
    pub fn new(terms: Parameters) -> Result<Self, TypeError> {
        Ok(Self {
            terms: STORED_CELLS.conform(terms)?,
        })
    }

    /// The terms of its cells.
    pub fn terms(&self) -> &Parameters {
        &self.terms
    }

    /// The term of the definition's entity.
    pub(crate) fn of(&self) -> &Term<Any> {
        self.terms.get("of").unwrap_or(&BLANK)
    }

    /// The term of what the definition is to be like.
    pub(crate) fn like(&self) -> &Term<Any> {
        self.terms.get("like").unwrap_or(&BLANK)
    }

    /// Replace each term `terms` names; the others keep theirs.
    pub(crate) fn replace(&mut self, terms: &Parameters) {
        for (cell, term) in terms.iter() {
            self.terms.insert(cell.clone(), term.clone());
        }
    }

    /// The rows given for each row of `selection`, read through `env`, held
    /// to the cells declared for `syntax/stored`: of the one entity the row
    /// binds, or of every definition where it binds none. A row in that
    /// binds a value that is no entity matches none.
    pub(crate) fn evaluate<'a, Env, M: Selection + 'a>(
        self,
        env: &'a Env,
        selection: M,
    ) -> impl Selection + 'a
    where
        Env: Scope<'a>,
    {
        let held = store(env);
        try_stream! {
            let store = held.ok_or_else(|| EvaluationError::Unsupplied {
                formula: STORED.into(),
            })?;
            let facts = Through(env);
            // Every row in that binds no entity is given the same rows, for
            // one thing to be like.
            let mut every: Option<(Option<Value>, Vec<Output>)> = None;
            for await candidate in selection {
                let base = candidate?;
                let value = |term: &Term<Any>| match term {
                    Term::Constant(value) => Some(value.clone()),
                    term => match base.lookup(term) {
                        Ok(Binding::Present(value)) => Some(value),
                        _ => None,
                    },
                };
                let (bound, like) = (value(self.of()), value(self.like()));
                let produced = match (bound, &every) {
                    (Some(Value::Entity(of)), _) => checked(
                        STORED,
                        &STORED_OUTPUTS,
                        &STORED_CELLS,
                        store.stored(Some(&of), like.as_ref(), &facts).await?,
                    )?,
                    (Some(_), _) => continue,
                    (None, Some((given, rows))) if *given == like => rows.clone(),
                    (None, _) => {
                        let rows = checked(
                            STORED,
                            &STORED_OUTPUTS,
                            &STORED_CELLS,
                            store.stored(None, like.as_ref(), &facts).await?,
                        )?;
                        every.insert((like, rows)).1.clone()
                    }
                };
                let projected = produced
                    .into_iter()
                    .map(|row| {
                        row.into_iter()
                            .filter_map(|(cell, value)| Some((self.terms.get(cell)?, Some(value))))
                            .collect()
                    })
                    .collect();
                for row in rows(&base, projected)? {
                    yield row;
                }
            }
        }
    }
}

impl TryFrom<Parameters> for SyntaxStoredQuery {
    type Error = TypeError;

    fn try_from(terms: Parameters) -> Result<Self, TypeError> {
        Self::new(terms)
    }
}

impl From<SyntaxStoredQuery> for Parameters {
    fn from(query: SyntaxStoredQuery) -> Self {
        query.terms
    }
}

/// The query's environment, as [`Facts`].
struct Through<'a, Env>(&'a Env);

impl<'a, Env: Scope<'a>> Facts for Through<'a, Env> {
    fn pass_over(&self, of: Entity, why: String) -> Passed<'_> {
        Box::pin(Provider::<PassedOver>::execute(
            self.0,
            PassedOver { of, why },
        ))
    }

    fn select(&self, selector: Selector<Constrained>) -> Matched<'_> {
        let env = self.0;
        Box::pin(async move {
            let stream = Provider::<Select<'a>>::execute(env, selector).await?;
            Ok(stream.owned().try_collect::<Vec<Fact>>().await?)
        })
    }
}
