//! Formulas the engine declares and a crate of dialog's own supplies.
//!
//! The formulas and resolvers the engine knows are a closed set, and
//! each is on every replica: a query that asks one means the same
//! wherever it runs, whoever embeds dialog. Two more are declared here,
//! by name and by their cells, and their code is not the engine's:
//!
//! | declared | of | gives a row for |
//! |---|---|---|
//! | the formula `notation/read` | `text` | each form read: `at`, `tree`, and its range |
//! | the resolver `notation/analyze` | `forms` | each thing said of a form of the document: `at`, `severity`, `code`, `message`, `path` |
//!
//! Their implementation is supplied by the crate that has it, the
//! notation, to the environment a query runs in (`supply_read`,
//! `supply_analyze`, hidden from these docs: for dialog's own crates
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
//! what a stored rule means. So a rule holding either is refused when it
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
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};

use dialog_capability::Provider;
use dialog_common::{ConditionalSend, ConditionalSync, Holds};
use dialog_corpus::selector::Constrained;
use dialog_corpus::{Fact, FactViewStream as _, Select, Selector};
use futures_util::TryStreamExt as _;
#[cfg(not(target_arch = "wasm32"))]
use futures_util::future::BoxFuture;
#[cfg(target_arch = "wasm32")]
use futures_util::future::LocalBoxFuture;
use serde::{Deserialize, Serialize};

use crate::corpus::Type as ValueType;
use crate::error::{EvaluationError, TypeError};
use crate::formula::bindings::Bindings;
use crate::formula::cache::FormulaCache;
use crate::formula::cell::Cells;
use crate::formula::query::{FormulaQuery, PARAM_COST};
use crate::resolver::rows;
use crate::scope::Scope;
use crate::selection::{Match, Selection};
use crate::term::Term;
use crate::type_system::Type as Kind;
use crate::types::Any;
use crate::{Binding, Parameters, Value, try_stream};

/// The formula that reads a text's forms.
pub const READ: &str = "notation/read";

/// The resolver that says what is refused of a form, and what is said
/// of it without refusing.
pub const ANALYZE: &str = "notation/analyze";

/// One row an implementation gives: the value of each output cell, by
/// the cell's name.
pub type Output = Vec<(&'static str, Value)>;

/// What [`NotationAnalyze::analyze`] gives: the rows, once it has read
/// what it needs. `Send` where the target has threads.
#[cfg(not(target_arch = "wasm32"))]
pub type Selected<'s> = BoxFuture<'s, Result<Vec<Output>, EvaluationError>>;
/// What [`NotationAnalyze::analyze`] gives: the rows, once it has read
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

/// The facts of the revision a query reads, as an implementation reads
/// them: through the query's own environment, so what it reads is the
/// query's demand, as a scan's is, and a subscription is evaluated again
/// when what it read changes.
pub trait Facts: ConditionalSync {
    /// The facts `selector` matches.
    fn select(&self, selector: Selector<Constrained>) -> Matched<'_>;
}

/// The implementation of `notation/read`: the rows for a text, one a
/// form, each of the cells declared for it.
pub trait NotationRead: fmt::Debug + ConditionalSend + ConditionalSync {
    /// The forms of `text`. The same text gives the same rows.
    fn read(&self, text: &str) -> Result<Vec<Output>, EvaluationError>;
}

/// The implementation of `notation/analyze`: the rows for a document,
/// one a thing said of one of its forms, each of the cells declared for
/// it. It is given the document's forms at once, in the order written,
/// so what it says of one form may depend on the others: a rule on the
/// concept a form above it defines. Each row's `at` is the place of the
/// form it is about among `forms`, from zero, as `notation/read`'s `at`
/// is among the forms it reads. It may read the facts it needs, the
/// definitions a form uses that the document does not, through `facts`.
pub trait NotationAnalyze: fmt::Debug + ConditionalSend + ConditionalSync {
    /// What is said of the forms of a document, read against `facts`.
    fn analyze<'s>(&'s self, forms: &'s [Value], facts: &'s dyn Facts) -> Selected<'s>;
}

/// The key the environment holds a reader under.
const READER: &str = "dialog-query/supplied/notation/read";

/// The key the environment holds an analyzer under.
const ANALYZER: &str = "dialog-query/supplied/notation/analyze";

/// The reader an environment holds, and which supplying it was: the
/// rows it read are kept under this, so a reader supplied in its place is
/// never answered with what the one before it read, even where two
/// environments share a cache or a query still holds the old reader.
#[derive(Clone)]
pub(crate) struct Reader {
    generation: u64,
    implementation: Arc<dyn NotationRead>,
}

/// Each supplying of a reader, counted from zero in this process.
static READER_GENERATION: AtomicU64 = AtomicU64::new(0);

/// How many texts the rows `notation/read` gave are kept for, by the
/// reader and the text, so that a text read once is not read again: an
/// editor that evaluates every cell per keystroke reads the cell edited
/// and finds the others kept. The least useful are let go first (SIEVE).
///
/// They are kept apart from the formula cache an environment holds for
/// formulas marked `#[formula(cached)]`, which keeps verified records
/// among others: one editor makes a new text per keystroke, which would
/// let those go.
pub const READ_CACHE_CAPACITY: usize = 128;

/// The key the environment holds the texts' rows under.
const READ_CACHE: &str = "dialog-query/supplied/notation/read/rows";

/// The rows of texts read, as the environment holds them.
struct ReadCache(FormulaCache);

/// A row `notation/read` gave, kept under a type of its own so no other
/// formula's applications share its entries.
struct ReadRow(Output);

struct Analyzer(Arc<dyn NotationAnalyze>);

/// Hold `implementation` in `env` as what `notation/read` asks, in place
/// of any held before.
///
/// For dialog's own crates, the notation's, and nobody else: whatever
/// `env` holds here is what every query run through it means by
/// `notation/read`, so another implementation makes a query's answer
/// depend on which code is linked where it runs, which no replica can
/// see. It is hidden from the docs for that reason; see the module's.
#[doc(hidden)]
pub fn supply_read(env: &(impl Holds + ?Sized), implementation: Arc<dyn NotationRead>) {
    let reader = Reader {
        generation: READER_GENERATION.fetch_add(1, Ordering::Relaxed),
        implementation,
    };
    env.hold(READER.into(), Arc::new(reader));
}

/// Hold `implementation` in `env` as what `notation/analyze` asks, in
/// place of any held before.
///
/// For dialog's own crates, the notation's, and nobody else: whatever
/// `env` holds here is what every query run through it means by
/// `notation/analyze`, so another implementation makes a query's answer
/// depend on which code is linked where it runs, which no replica can
/// see. It is hidden from the docs for that reason; see the module's.
#[doc(hidden)]
pub fn supply_analyze(env: &(impl Holds + ?Sized), implementation: Arc<dyn NotationAnalyze>) {
    env.hold(ANALYZER.into(), Arc::new(Analyzer(implementation)));
}

/// The reader `env` holds, if one.
pub(crate) fn reader(env: &(impl Holds + ?Sized)) -> Option<Reader> {
    let held = env.held(READER)?;
    held.downcast_ref::<Reader>().cloned()
}

/// The rows of texts read that `env` holds, made bounded at
/// [`READ_CACHE_CAPACITY`] if it holds none yet.
pub(crate) fn read_cache(env: &(impl Holds + ?Sized)) -> FormulaCache {
    env.held_or(READ_CACHE, &|| {
        Arc::new(ReadCache(FormulaCache::with_capacity(READ_CACHE_CAPACITY)))
    })
    .downcast_ref::<ReadCache>()
    .map(|held| held.0.clone())
    // Only if something else is held under the key: a cache of this
    // evaluation alone.
    .unwrap_or_else(|| FormulaCache::with_capacity(READ_CACHE_CAPACITY))
}

/// The analyzer `env` holds, if one.
pub(crate) fn analyzer(env: &(impl Holds + ?Sized)) -> Option<Arc<dyn NotationAnalyze>> {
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

pub(crate) static ANALYZE_CELLS: LazyLock<Cells> = LazyLock::new(|| {
    Cells::define(|builder| {
        builder
            .cell("forms", Some(Kind::from(ValueType::List)))
            .the(
                "the document's forms, in the order written, each as data, as \
                 `notation/read` gives a form's `tree`",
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

/// A premise asking `notation/read`: the terms of its cells.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "Parameters", into = "Parameters")]
pub struct NotationReadQuery {
    terms: Parameters,
}

impl NotationReadQuery {
    /// `notation/read` applied to `terms`, held to its cells.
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
    /// the cells declared for `notation/read`, then written to its own
    /// copy of the row in, a row whose value disagrees with what it
    /// binds already filtered, as every formula's is. A text the row in
    /// does not bind as text is a row that does not match.
    pub(crate) fn expand(
        &self,
        matched: Match,
        reader: &Reader,
        cache: &FormulaCache,
    ) -> Result<Vec<Match>, EvaluationError> {
        let mut bindings = Bindings::new(
            Arc::new(FormulaQuery::NotationRead(self.clone())),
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
        // Kept by the reader's supplying and the text: a pure function of
        // them. A read that fails, or rows that break the declaration,
        // are not kept.
        let inputs = [
            Value::UnsignedInt(reader.generation.into()),
            Value::String(text),
        ];
        let Value::String(text) = &inputs[1] else {
            return Ok(Vec::new());
        };
        let rows = cache.outputs(&inputs, || {
            let read = reader.implementation.read(text)?;
            Ok(checked(READ, &READ_OUTPUTS, &READ_CELLS, read)?
                .into_iter()
                .map(ReadRow)
                .collect())
        })?;
        let mut matches = Vec::new();
        for ReadRow(output) in rows.iter() {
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
}

impl TryFrom<Parameters> for NotationReadQuery {
    type Error = TypeError;

    fn try_from(terms: Parameters) -> Result<Self, TypeError> {
        Self::new(terms)
    }
}

impl From<NotationReadQuery> for Parameters {
    fn from(query: NotationReadQuery) -> Self {
        query.terms
    }
}

static BLANK: LazyLock<Term<Any>> = LazyLock::new(Term::blank);

/// A premise asking `notation/analyze`: the terms of its cells. Its
/// `forms` is a list the asker gives, a constant or one a fact holds:
/// no fold builds an ordered list from rows, so a query cannot gather
/// it from `notation/read`'s.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "Parameters", into = "Parameters")]
pub struct NotationAnalyzeQuery {
    terms: Parameters,
}

impl NotationAnalyzeQuery {
    /// `notation/analyze` applied to `terms`, held to its cells.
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
    /// through `env`, held to the cells declared for `notation/analyze`.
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
                    Value::Composite(list) if list.is_list() => list.items().collect(),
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

impl TryFrom<Parameters> for NotationAnalyzeQuery {
    type Error = TypeError;

    fn try_from(terms: Parameters) -> Result<Self, TypeError> {
        Self::new(terms)
    }
}

impl From<NotationAnalyzeQuery> for Parameters {
    fn from(query: NotationAnalyzeQuery) -> Self {
        query.terms
    }
}

/// The query's environment, as [`Facts`].
struct Through<'a, Env>(&'a Env);

impl<'a, Env: Scope<'a>> Facts for Through<'a, Env> {
    fn select(&self, selector: Selector<Constrained>) -> Matched<'_> {
        let env = self.0;
        Box::pin(async move {
            let stream = Provider::<Select<'a>>::execute(env, selector).await?;
            Ok(stream.owned().try_collect::<Vec<Fact>>().await?)
        })
    }
}
