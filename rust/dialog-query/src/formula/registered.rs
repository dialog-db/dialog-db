//! Formulas an application adds to the engine's own.
//!
//! An application derives a [`Formula`] of its own, gives it a name, and
//! registers it when it starts:
//!
//! ```no_run
//! use dialog_query::Formula;
//! use dialog_query::formula::registered::register;
//!
//! /// The kind of thing a selector names.
//! #[derive(Formula, Debug, Clone)]
//! #[formula(name = "shop/kind")]
//! pub struct Kind {
//!     /// The selector.
//!     pub of: String,
//!     /// The part before its first `:`.
//!     #[output(cost = 5)]
//!     pub is: String,
//! }
//!
//! impl Kind {
//!     fn compute(input: KindInput) -> Vec<Self> {
//!         let KindInput { of } = input;
//!         let kind = of.split_once(':').map(|(kind, _)| kind.to_string());
//!         kind.into_iter().map(|is| Kind { of: of.clone(), is }).collect()
//!     }
//! }
//!
//! register::<Kind>()?;
//! # Ok::<(), dialog_query::formula::registered::RegisterError>(())
//! ```
//!
//! From then on a rule laid over a query may hold it, built in Rust or
//! written as data, `{"assert": "shop/kind", "where": {...}}`.
//!
//! # No rule that is stored
//!
//! A stored rule goes wherever its data goes, to devices where the
//! application isn't, or another version of it is, and there it would answer
//! nothing, or something else. So a commit refuses a rule that holds one, and
//! one that a peer stored is set aside and reported. The rule compiles: what
//! decides is where it is held, which a repository knows and this crate
//! doesn't ([`DeductiveRule::application_formula`],
//! [`InductiveRule::application_formula`]).
//!
//! # One set for a process
//!
//! A rule is laid over a query as the bytes it would be stored as, and is
//! read back, compiled and planned with no environment at hand. So the
//! formulas are the process's, and two applications in one share them. A name
//! is registered once and stays: a rule compiled with it goes on meaning what
//! it did.
//!
//! A formula computes from its inputs alone and gives the same for the same.
//! The engine asks it as often as its plan does, and keeps what it answered.
//!
//! [`DeductiveRule::application_formula`]: crate::DeductiveRule::application_formula
//! [`InductiveRule::application_formula`]: crate::InductiveRule::application_formula

use super::cache::FormulaCache;
use super::query::FormulaQuery;
use super::{Bindings, Cells, Formula};
use crate::error::{EvaluationError, TypeError};
use crate::parameters::Parameters;
use crate::resolver::ResolverQuery;
use crate::selection::Match;
use crate::supplied::{EXPAND, READ};
use serde::ser::SerializeStruct;
use serde::{Serialize, Serializer};
use std::any::TypeId;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::{PoisonError, RwLock};
use thiserror::Error;

/// A formula of an application's, under the name it is registered by. Derived
/// with `#[derive(Formula)]` and `#[formula(name = "shop/kind")]`.
pub trait ApplicationFormula: Formula<Application: Into<Parameters>> + 'static {
    /// Its name, `shop/kind`.
    const NAME: &'static str;
}

/// What the engine needs of an application's formula to run it.
pub(crate) struct Registered {
    pub(crate) name: &'static str,
    pub(crate) cells: fn() -> &'static Cells,
    pub(crate) cost: fn() -> usize,
    kind: fn() -> TypeId,
    apply: fn(Parameters) -> Result<Parameters, TypeError>,
    resolve: fn(&mut Bindings) -> Result<Vec<Match>, EvaluationError>,
    resolve_with: fn(&mut Bindings, &FormulaCache) -> Result<Vec<Match>, EvaluationError>,
}

impl Registered {
    const fn of<F: ApplicationFormula>() -> Self {
        Self {
            name: F::NAME,
            cells: F::cells,
            cost: F::cost,
            kind: TypeId::of::<F>,
            apply: |terms| F::apply(terms).map(Into::into),
            resolve: F::resolve,
            resolve_with: F::resolve_with,
        }
    }
}

impl fmt::Debug for Registered {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name)
    }
}

/// A premise asking a formula of an application's: the terms of its cells.
#[derive(Clone, Debug)]
pub struct ApplicationFormulaQuery {
    formula: &'static Registered,
    terms: Parameters,
}

impl PartialEq for ApplicationFormulaQuery {
    fn eq(&self, other: &Self) -> bool {
        self.formula.name == other.formula.name && self.terms == other.terms
    }
}

/// Written as the engine's own are, `{"assert": name, "where": terms}`.
impl Serialize for ApplicationFormulaQuery {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut written = serializer.serialize_struct("FormulaQuery", 2)?;
        written.serialize_field("assert", self.formula.name)?;
        written.serialize_field("where", &self.terms)?;
        written.end()
    }
}

impl ApplicationFormulaQuery {
    /// The premise `query` of `F`.
    pub fn of<F: ApplicationFormula>(query: F::Application) -> Self {
        Self {
            formula: const { &Registered::of::<F>() },
            terms: query.into(),
        }
    }

    /// The formula's name.
    pub fn name(&self) -> &'static str {
        self.formula.name
    }

    /// The terms of its cells.
    pub fn terms(&self) -> &Parameters {
        &self.terms
    }

    pub(crate) fn cells(&self) -> &'static Cells {
        (self.formula.cells)()
    }

    pub(crate) fn cost(&self) -> usize {
        (self.formula.cost)()
    }

    pub(crate) fn resolve(&self, bindings: &mut Bindings) -> Result<Vec<Match>, EvaluationError> {
        (self.formula.resolve)(bindings)
    }

    pub(crate) fn resolve_with(
        &self,
        bindings: &mut Bindings,
        cache: &FormulaCache,
    ) -> Result<Vec<Match>, EvaluationError> {
        (self.formula.resolve_with)(bindings, cache)
    }

    /// The same formula of `terms`.
    pub(crate) fn with_parameters(&self, terms: Parameters) -> Result<Self, TypeError> {
        self.formula.applied(terms)
    }
}

impl Registered {
    /// This formula of `terms`, held to its cells.
    pub(crate) fn applied(
        &'static self,
        terms: Parameters,
    ) -> Result<ApplicationFormulaQuery, TypeError> {
        Ok(ApplicationFormulaQuery {
            formula: self,
            terms: (self.apply)(terms)?,
        })
    }
}

/// Why a formula isn't registered.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum RegisterError {
    /// The name isn't two parts with a slash between.
    #[error(
        "`{name}` names no formula of an application's: write its namespace, one slash and its \
         name, in letters, digits, `-`, `_` and `.`, as in `shop/kind`"
    )]
    Name {
        /// The name.
        name: String,
    },
    /// The name's namespace is one that Dialog-DB keeps its own under.
    #[error("`{name}` is under `{namespace}/`, which Dialog-DB keeps for its own formulas")]
    Reserved {
        /// The name.
        name: String,
        /// Its namespace.
        namespace: String,
    },
    /// Another formula is registered under the name.
    #[error("another formula is registered as `{name}` in this process")]
    Taken {
        /// The name.
        name: String,
    },
}

/// Every formula registered, by its name.
static REGISTERED: RwLock<BTreeMap<&'static str, &'static Registered>> =
    RwLock::new(BTreeMap::new());

/// The namespaces no application registers a formula under although nothing of
/// the engine's own list is there.
const KEPT: [&str; 3] = ["claim", "db", "dialog"];

/// Whether the engine names something of its own under `namespace`.
fn reserved(namespace: &str) -> bool {
    let names = FormulaQuery::NAMES
        .iter()
        .chain(ResolverQuery::NAMES.iter());
    let mut namespaces = names
        .chain([READ, EXPAND].iter())
        .filter_map(|name| name.split_once('/').map(|(namespace, _)| namespace));
    KEPT.contains(&namespace)
        || namespace.starts_with("dialog.")
        || namespaces.any(|kept| kept == namespace)
}

/// Whether `part` is one side of a formula's name.
fn is_part(part: &str) -> bool {
    part.starts_with(|c: char| c.is_ascii_alphabetic())
        && part
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
}

/// Register `F` under its name, for as long as the process lasts. Registering
/// it again does nothing.
///
/// Do so before a repository is opened: a rule read before is remembered as
/// one that names no formula there is.
///
/// # Errors
///
/// Refuses a name that isn't `namespace/name`, one under a namespace of the
/// engine's, and one that another formula has.
pub fn register<F: ApplicationFormula>() -> Result<(), RegisterError> {
    let name = F::NAME;
    match name.split_once('/') {
        Some((namespace, rest)) if is_part(namespace) && is_part(rest) => {
            if reserved(namespace) {
                return Err(RegisterError::Reserved {
                    name: name.into(),
                    namespace: namespace.into(),
                });
            }
        }
        _ => return Err(RegisterError::Name { name: name.into() }),
    }
    let formula: &'static Registered = const { &Registered::of::<F>() };
    let mut registered = REGISTERED.write().unwrap_or_else(PoisonError::into_inner);
    let held = registered.entry(name).or_insert(formula);
    match (held.kind)() == (formula.kind)() {
        true => Ok(()),
        false => Err(RegisterError::Taken { name: name.into() }),
    }
}

/// The formula registered as `name`.
pub(crate) fn find(name: &str) -> Option<&'static Registered> {
    // Every name of the engine's is found before this is asked.
    let registered = REGISTERED.read().unwrap_or_else(PoisonError::into_inner);
    registered.get(name).copied()
}

/// The name of the formula an application registered as `name`.
pub fn registered_name(name: &str) -> Option<&'static str> {
    find(name).map(|formula| formula.name)
}

/// The name of every formula registered, in order.
pub fn registered_names() -> Vec<&'static str> {
    let registered = REGISTERED.read().unwrap_or_else(PoisonError::into_inner);
    registered.keys().copied().collect()
}
