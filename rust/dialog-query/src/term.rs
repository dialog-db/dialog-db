//! Term types for pattern matching and query construction.
//!
//! This module implements the core `Term<T>` type that represents either:
//! - **Variables**: Named or anonymous placeholders that match values of type `T`
//! - **Constants**: Concrete [`Value`]s
//!
//! The type parameter `T` must implement [`Typed`], mapping it to a
//! [`TypeDescriptor`] that is stored inside the `Variable` variant. For
//! concrete types this is a zero-sized type (e.g. [`Text`]), adding no
//! overhead. For [`Any`] it carries a runtime `Option<Type>`.
//!
//! `Term<Any>` is the dynamically-typed term: a variable or constant whose
//! type is carried at runtime rather than in the Rust type.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::Environment;
use crate::Premise;
use crate::attribute::Relation;
use crate::constraint::{Coalesce, Constraint, Equality};
use crate::corpus::{Composite, CorpusRelation, Entity, Type, Value};
use crate::error::{FieldTypeError, TypeError};
use crate::formula::number::Numeric;
use crate::proposition::Proposition;
use crate::rule::body;
use crate::selection;
use crate::type_system;
use crate::types::{Any, Scalar, TypeDescriptor, Typed};
use serde::de::Error as DeserializeError;
use serde::de::{IntoDeserializer as _, MapAccess, SeqAccess, Visitor};
use std::hash::Hash;

static UNIQUE_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Either a concrete value or a named variable placeholder.
///
/// `Term<T>` is the fundamental building block of query patterns. When
/// constructing a premise you fill its parameters with terms:
/// - `Term::Constant(v)`: matches only the exact value `v`.
/// - `Term::Variable { name, descriptor }`: matches any value and, if named,
///   acts as an implicit join across premises that share the same name.
///   Anonymous (blank) variables (`name: None`) match anything but do not
///   participate in joins.
///
/// The type parameter `T` carries a compile-time type constraint, e.g.
/// `Term<String>` can only hold string values. The `descriptor` field
/// carries type metadata: a ZST for concrete types, `Any(Option<Type>)`
/// for dynamically-typed terms.
///
/// # JSON Serialization
/// - Named variable: `{ "?": { "name": "var_name" } }` (typed variables also include `"type"`)
/// - Anonymous variable: `{ "?": {} }`
/// - Constants: Plain JSON values (e.g., `"Alice"`, `42`, `true`)
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Term<T: Typed> {
    /// A variable term: a named or anonymous placeholder that matches values
    /// during query evaluation.
    Variable {
        /// Optional variable name for join across conjuncts.
        /// `None` = anonymous wildcard (blank).
        ///
        /// Shared, not owned: a plan clones its terms for every row it
        /// evaluates, and a name never changes once given.
        name: Option<Arc<str>>,
        /// Type descriptor. For concrete types (e.g. `Text`) this is a ZST.
        /// For `Any` this carries a runtime `Option<Type>`.
        descriptor: <T as Typed>::Descriptor,
    },

    /// A concrete value. All constants are stored as [`Value`] regardless of `T`.
    Constant(Value),
}

/// Anything a variable can be named by. Names are shared
/// ([`Arc<str>`]), so passing one a term already holds costs a reference
/// count, while strings and string slices are copied in once.
pub trait VariableName {
    /// The shared name.
    fn into_name(self) -> Arc<str>;
}

impl VariableName for Arc<str> {
    fn into_name(self) -> Arc<str> {
        self
    }
}

impl VariableName for &Arc<str> {
    fn into_name(self) -> Arc<str> {
        self.clone()
    }
}

impl VariableName for &str {
    fn into_name(self) -> Arc<str> {
        Arc::from(self)
    }
}

impl VariableName for String {
    fn into_name(self) -> Arc<str> {
        Arc::from(self)
    }
}

impl VariableName for &String {
    fn into_name(self) -> Arc<str> {
        Arc::from(self.as_str())
    }
}

/// Core functionality for `Term<T>` where `T` has a known static type.
impl<T> Term<T>
where
    T: Scalar,
{
    /// Creates an equality constraint between this term and another term.
    ///
    /// This method creates a `Constraint::Equality` that enforces equality
    /// between the two terms during query evaluation. The constraint supports
    /// bidirectional inference: if one term is bound, the other will be inferred.
    ///
    /// # Example
    /// ```
    /// use dialog_query::Term;
    ///
    /// // Create a constraint that x equals y
    /// let constraint = Term::<String>::var("x").is(Term::<String>::var("y"));
    /// ```
    pub fn is<Other: Into<Term<T>>>(self, other: Other) -> Premise {
        let this: Term<Any> = Term::<Any>::from(self);
        let is: Term<Any> = Term::<Any>::from(other.into());
        Premise::Assert(Proposition::Constraint(Constraint::Equality(
            Equality::new(this, is),
        )))
    }

    /// Get the constant as a typed value if this term is a constant.
    ///
    /// Attempts to convert the stored `Value` back to `T`.
    /// Returns `None` for variables or if conversion fails.
    pub fn as_typed_constant(&self) -> Option<T>
    where
        T: TryFrom<Value>,
    {
        match self {
            Term::Constant(value) => T::try_from(value.clone()).ok(),
            Term::Variable { .. } => None,
        }
    }

    /// Resolve this term against a match. If the term is a
    /// variable bound to a [`Binding::Present`](crate::Binding::Present)
    /// value, returns a constant term with the bound value.
    /// Otherwise (unbound or `Absent`) returns the term unchanged.
    pub fn resolve(&self, source: &selection::Match) -> Self {
        let Some(name) = self.name() else {
            return self.clone();
        };
        match source.get(name) {
            Some(crate::Binding::Present(value)) => match T::try_from(value.clone()) {
                Ok(converted) => Term::Constant(converted.into()),
                Err(_) => self.clone(),
            },
            _ => self.clone(),
        }
    }

    /// The kind a value bound through this term must inhabit: the
    /// kind this term has once widened to a `Term<Any>`, which is the
    /// kind [`Match::bind`](selection::Match::bind) checks against.
    pub(crate) fn binding_kind(&self) -> Option<type_system::Type> {
        <<T as Typed>::Descriptor>::default().kind()
    }
}

/// Methods available on all `Term<T>` regardless of `T`.
impl<T: Typed> Term<T> {
    /// Create a new variable with the given name.
    ///
    /// The descriptor is default-constructed: for concrete types this is a
    /// ZST carrying the static type, for `Any` it is `Any(None)`.
    pub fn var<N: VariableName>(name: N) -> Self {
        Term::Variable {
            name: Some(name.into_name()),
            descriptor: <T as Typed>::Descriptor::default(),
        }
    }

    /// Create an anonymous variable (wildcard).
    ///
    /// Unlike named variables, blanks do not participate in joins across
    /// conjuncts.
    pub fn blank() -> Self {
        Self::default()
    }

    /// Return a copy of this term carrying `kind` in its
    /// descriptor — the planner's stamp of what rule-level
    /// inference proved about the variable. Descriptors that
    /// cannot store a kind keep their static one; constants are
    /// returned unchanged.
    pub fn with_kind(self, kind: type_system::Type) -> Self {
        match self {
            Term::Variable { name, .. } => Term::Variable {
                name,
                descriptor: <T as Typed>::Descriptor::from_kind(Some(kind)),
            },
            constant => constant,
        }
    }

    /// Create a uniquely-named variable.
    ///
    /// Like a named variable, it participates in bindings, but the name is
    /// auto-generated so it won't collide with user-chosen names.
    pub fn unique() -> Self {
        let id = UNIQUE_COUNTER.fetch_add(1, Ordering::Relaxed);
        Self::var(format!("__{id}"))
    }

    /// Check if this term is a variable (named or unnamed)
    pub fn is_variable(&self) -> bool {
        matches!(self, Term::Variable { .. })
    }

    /// Check if this term is a constant value
    pub fn is_constant(&self) -> bool {
        matches!(self, Term::Constant(_))
    }

    /// Check if this term is an unnamed variable (wildcard).
    ///
    /// Unnamed variables match anything but don't produce bindings.
    pub fn is_blank(&self) -> bool {
        matches!(self, Term::Variable { name: None, .. })
    }

    /// Get the variable name if this is a named variable term.
    ///
    /// Returns None for constants and unnamed variables.
    pub fn name(&self) -> Option<&str> {
        match self {
            Term::Variable {
                name: Some(name), ..
            } => Some(name),
            _ => None,
        }
    }

    /// This term's name as the shared string it is held as, for callers
    /// that keep the name (binding a row) rather than only compare it.
    pub fn shared_name(&self) -> Option<&Arc<str>> {
        match self {
            Term::Variable {
                name: Some(name), ..
            } => Some(name),
            _ => None,
        }
    }

    /// Get the unified type kind for this term.
    ///
    /// For variables: delegates to the descriptor's `kind()`.
    /// For constants: lifts the stored value's type into a
    /// singleton [`type_system::Type::Primitive`].
    pub fn kind(&self) -> Option<type_system::Type> {
        match self {
            Term::Variable { descriptor, .. } => descriptor.kind(),
            Term::Constant(value) => Some(type_system::Type::from(Type::from(value))),
        }
    }

    /// Legacy storage-codec view: collapse the unified kind to its
    /// singleton primitive. Returns `None` for unknown or
    /// non-singleton shapes.
    pub fn content_type(&self) -> Option<Type> {
        self.kind().and_then(|k| k.as_value_type())
    }

    /// Returns `true` iff this term's kind admits the `Nothing`
    /// atom, i.e. the slot is set-widened. Untyped terms (no
    /// kind) return `false`.
    pub fn is_optional(&self) -> bool {
        self.kind().is_some_and(|k| k.is_optional())
    }

    /// Get the constant value if this term is a constant.
    ///
    /// Returns None for variables.
    pub fn as_constant(&self) -> Option<&Value> {
        match self {
            Term::Constant(value) => Some(value),
            Term::Variable { .. } => None,
        }
    }

    /// Returns `true` if this term is bound in the given environment.
    ///
    /// Constants are always bound. Named variables are bound if their name
    /// appears in the environment. Anonymous variables are never bound.
    pub fn is_bound(&self, env: &Environment) -> bool {
        match self {
            Term::Constant(_) => true,
            Term::Variable { name: None, .. } => false,
            Term::Variable { name: Some(n), .. } => env.contains(n),
        }
    }

    /// Returns `true` if this term is a variable whose kind carries a
    /// lexical prefix: not bound, but *ranged*. A ranged attribute
    /// slot constrains a scan on its own (an AEV range over the
    /// prefix), which is what lets a keyed collection's domain scan
    /// plan without any of its slots bound.
    pub fn is_ranged(&self) -> bool {
        matches!(self, Term::Variable { .. })
            && self
                .kind()
                .as_ref()
                .and_then(type_system::Type::refinement)
                .is_some_and(|refinement| refinement.prefix.is_some())
    }

    /// Adds this term's variable name to the environment.
    ///
    /// Only named variables are added; constants and blanks are ignored.
    pub fn bind(&self, env: &mut Environment) {
        if let Term::Variable { name: Some(n), .. } = self {
            env.add(n.as_ref());
        }
    }

    /// Removes this term's variable name from the environment.
    ///
    /// Returns `true` if the name was present. Constants and blanks return `false`.
    pub fn unbind(&self, env: &mut Environment) -> bool {
        match self {
            Term::Variable { name: Some(n), .. } => env.remove(n),
            _ => false,
        }
    }
}

impl<T: Typed> Default for Term<T> {
    fn default() -> Self {
        Term::Variable {
            name: None,
            descriptor: <T as Typed>::Descriptor::default(),
        }
    }
}

impl<T> fmt::Display for Term<T>
where
    T: Typed,
    <T as Typed>::Descriptor: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Term::Constant(value) => write!(f, "{:?}", value),
            Term::Variable {
                name: Some(name),
                descriptor,
            } => {
                if let Some(data_type) = descriptor.kind().and_then(|k| k.as_value_type()) {
                    write!(f, "?{}<{:?}>", name, data_type)
                } else {
                    write!(f, "?{}<Value>", name)
                }
            }
            Term::Variable { name: None, .. } => write!(f, "_"),
        }
    }
}

impl From<CorpusRelation> for Term<CorpusRelation> {
    fn from(attr: CorpusRelation) -> Self {
        Term::Constant(Value::from(attr))
    }
}

impl From<Entity> for Term<Entity> {
    fn from(entity: Entity) -> Self {
        Term::Constant(Value::from(entity))
    }
}

impl From<Relation> for Term<Relation> {
    fn from(the: Relation) -> Self {
        Term::Constant(Value::from(the))
    }
}

impl From<String> for Term<String> {
    fn from(value: String) -> Self {
        Term::Constant(Value::from(value))
    }
}

impl From<&str> for Term<String> {
    fn from(value: &str) -> Self {
        Term::Constant(Value::from(value.to_string()))
    }
}

impl TryFrom<String> for Term<CorpusRelation> {
    type Error = TypeError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        value
            .parse::<CorpusRelation>()
            .map(|a| Term::Constant(Value::from(a)))
            .map_err(|_| TypeError::InvalidAttributeSyntax { actual: value })
    }
}

impl TryFrom<&str> for Term<CorpusRelation> {
    type Error = TypeError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        value
            .parse::<CorpusRelation>()
            .map(|a| Term::Constant(Value::from(a)))
            .map_err(|_| TypeError::InvalidAttributeSyntax {
                actual: value.into(),
            })
    }
}

impl From<u32> for Term<u32> {
    fn from(value: u32) -> Self {
        Term::Constant(Value::from(value))
    }
}

impl From<i32> for Term<i32> {
    fn from(value: i32) -> Self {
        Term::Constant(Value::from(value))
    }
}

impl From<i64> for Term<i64> {
    fn from(value: i64) -> Self {
        Term::Constant(Value::from(value))
    }
}

impl From<bool> for Term<bool> {
    fn from(value: bool) -> Self {
        Term::Constant(Value::from(value))
    }
}

impl From<f32> for Term<f32> {
    fn from(value: f32) -> Self {
        Term::Constant(Value::from(value))
    }
}

impl From<f64> for Term<f64> {
    fn from(value: f64) -> Self {
        Term::Constant(Value::from(value))
    }
}

impl From<Vec<u8>> for Term<Vec<u8>> {
    fn from(value: Vec<u8>) -> Self {
        Term::Constant(Value::from(value))
    }
}

// NOTE: There is no blanket `impl<A: Attribute> From<A> for Term<A::Type>` here.
//
// Such a blanket would be natural (any attribute can become a constant term of
// its inner type), but it prevents adding `impl<T: Scalar> From<T> for Term<Any>`
// because the compiler cannot prove that no `Attribute` type is also `Scalar`
// with `A::Type = Any`. Rust's coherence checker is conservative about associated
// types in blanket impls.
//
// Instead, the `#[derive(Attribute)]` macro generates a per-type impl:
//
//     impl From<Name> for Term<String> { ... }
//
// This achieves the same effect for all derived attributes while keeping
// `Term<Any>` free for the `Scalar` blanket below, which is needed by the
// dynamic attribute API (`the!("a/b").of(entity).is(value)`) to bridge
// concrete values to the `Into<Term<Any>>` bound required by `Into<Premise>`.

/// Support for converting Term references to owned Terms
impl<T: Typed + Clone> From<&Term<T>> for Term<T> {
    fn from(term: &Term<T>) -> Self {
        term.clone()
    }
}

impl<T: Scalar> From<&Option<Term<T>>> for Term<T> {
    fn from(term: &Option<Term<T>>) -> Self {
        if let Some(term) = term {
            term.clone()
        } else {
            Self::default()
        }
    }
}

/// Widen any concrete `Term<T>` to `Term<Any>`, preserving type info in the descriptor.
impl<T: Scalar> From<Term<T>> for Term<Any> {
    fn from(term: Term<T>) -> Self {
        match term {
            Term::Variable { name, .. } => Term::Variable {
                name,
                descriptor: Any(<<T as Typed>::Descriptor>::default().kind()),
            },
            Term::Constant(value) => Term::Constant(value),
        }
    }
}

/// Widen a `Term<T>` reference to `Term<Any>`.
impl<T: Scalar> From<&Term<T>> for Term<Any> {
    fn from(term: &Term<T>) -> Self {
        Term::<Any>::from(term.clone())
    }
}

/// Type-erase a `Term<Option<U>>` to `Term<Any>`. The descriptor
/// is widened to carry the `Nothing` bit so that downstream
/// type-checking (e.g. `Coalesce::validate`) can recognize the
/// term as set-widened. At evaluation time the value flows
/// through the same `Term<Any>` path as any other term, with the
/// row-layer [`Binding::Absent`](crate::Binding::Absent) carrying
/// the absence signal at runtime.
impl<U: Scalar> From<Term<Option<U>>> for Term<Any> {
    fn from(term: Term<Option<U>>) -> Self {
        match term {
            Term::Variable { name, .. } => Term::Variable {
                name,
                descriptor: Any(<<U as Typed>::Descriptor>::default()
                    .kind()
                    .map(|k| k.optional())),
            },
            Term::Constant(value) => Term::Constant(value),
        }
    }
}

/// Borrow form of the optional-to-Any erasure.
impl<U: Scalar> From<&Term<Option<U>>> for Term<Any> {
    fn from(term: &Term<Option<U>>) -> Self {
        Term::<Any>::from(term.clone())
    }
}

/// Builder for a [`Coalesce`](crate::constraint::Coalesce)
/// constraint. Produced by
/// [`Term::<Option<U>>::unwrap_or`](Term::unwrap_or); finalized
/// by [`UnwrapOr::is`].
///
/// The type parameter `U` is the inner scalar type: the source
/// term has kind `Option<U>` and the fallback has kind `U`. The
/// final output term passed to `is` must also have kind `U`,
/// guaranteed by the `impl Into<Term<U>>` bound.
pub struct UnwrapOr<U: Scalar> {
    source: Term<Option<U>>,
    fallback: Term<U>,
}

impl<U: Scalar> Term<Option<U>> {
    /// Begin building a `Coalesce` constraint. Returns a builder
    /// that completes when `.is(output)` is called.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use dialog_query::Term;
    /// let nickname: Term<Option<String>> = Term::var("nickname");
    /// let display_name: Term<String> = Term::var("display_name");
    /// let premise = nickname.unwrap_or("Anon").is(display_name);
    /// ```
    pub fn unwrap_or<F: Into<Term<U>>>(self, fallback: F) -> UnwrapOr<U> {
        UnwrapOr {
            source: self,
            fallback: fallback.into(),
        }
    }
}

impl<U: Scalar> UnwrapOr<U> {
    /// Bind the output term, producing a finished
    /// [`Coalesce`](crate::constraint::Coalesce) constraint
    /// wrapped in a [`Premise`] ready to drop into a rule body.
    pub fn is<O: Into<Term<U>>>(self, output: O) -> Premise {
        let source: Term<Any> = self.source.into();
        let fallback: Term<Any> = self.fallback.into();
        let is: Term<Any> = output.into().into();
        Premise::Assert(Proposition::Constraint(Constraint::Coalesce(
            Coalesce::new(source, fallback, is),
        )))
    }
}

/// Methods specific to `Term<Any>`: the dynamically-typed term.
impl Term<Any> {
    /// Whether this term is a blank that may be left out: one typed by a
    /// listing of entities says which values it is of.
    pub(crate) fn says_nothing(&self) -> bool {
        self.is_blank() && !self.kind().is_some_and(|kind| kind.lists())
    }

    /// Create a named variable with a specific type kind.
    ///
    /// Use `Term::<Any>::var("x")` for an untyped variable
    /// (inherited from `impl<T: Typed> Term<T>`). Use this method
    /// when you need a runtime type kind.
    pub fn typed_var(name: impl VariableName, kind: type_system::Type) -> Self {
        Term::Variable {
            name: Some(name.into_name()),
            descriptor: Any(Some(kind)),
        }
    }

    /// Create a constant term from a scalar value.
    ///
    /// This avoids the verbose `Term::Constant(Value::from(value))` pattern.
    ///
    /// ```
    /// # use dialog_query::{Term, types::Any};
    /// let p = Term::<Any>::constant(42u32);
    /// assert!(p.is_constant());
    /// ```
    pub fn constant<T: Scalar>(value: T) -> Self {
        Term::Constant(value.into())
    }

    /// Narrow a `Term<Any>` to a concrete `Term<T>`.
    ///
    /// Both variables and constants are validated: if the term
    /// carries a known type and `T` has a statically known type,
    /// they must match.
    pub fn narrow<T: Typed>(self) -> Result<Term<T>, FieldTypeError> {
        let target = <<T as Typed>::Descriptor as TypeDescriptor>::TYPE;
        let source = self.content_type();
        if let (Some(expected), Some(actual)) = (target, source)
            && expected != actual
        {
            return Err(FieldTypeError::TypeMismatch {
                expected,
                actual: Box::new(self),
            });
        }
        Ok(match self {
            Term::Variable { name, .. } => Term::Variable {
                name,
                descriptor: Default::default(),
            },
            Term::Constant(v) => Term::Constant(v),
        })
    }
}

/// Convert a raw [`Value`] into a constant `Term<Value>`.
///
/// This enables the dynamic attribute API (`the!("a/b").of(entity).is(value)`)
/// to accept `Value` directly, satisfying the `.is()` bound
/// `V: Typed + Into<Value>, Is: Into<Term<V>>` with `V = Value`.
impl From<Value> for Term<Value> {
    fn from(value: Value) -> Self {
        Term::Constant(value)
    }
}

/// Convert a `Term<Value>` into a `Term<Any>`.
///
/// `Value` implements `Typed` (with `Descriptor = Any`) but not `Scalar`,
/// so it needs its own conversion impl.
impl From<Term<Value>> for Term<Any> {
    fn from(term: Term<Value>) -> Self {
        match term {
            Term::Variable { name, .. } => Term::Variable {
                name,
                descriptor: Any(<<Value as Typed>::Descriptor>::default().kind()),
            },
            Term::Constant(value) => Term::Constant(value),
        }
    }
}

/// Convert a `&Term<Value>` into a `Term<Any>`.
impl From<&Term<Value>> for Term<Any> {
    fn from(term: &Term<Value>) -> Self {
        Term::<Any>::from(term.clone())
    }
}

/// Convert any typed `Term<T>` into `Term<Value>`, erasing the compile-time type.
///
/// This enables formulas with `Value`-typed fields (like `ToString`) to
/// accept any typed term:
///
/// ```
/// use dialog_query::{Term, Value};
///
/// let typed: Term<String> = Term::var("x");
/// let erased: Term<Value> = typed.into();
/// ```
impl<T: Scalar> From<Term<T>> for Term<Value> {
    fn from(term: Term<T>) -> Self {
        match term {
            Term::Variable { name, .. } => Term::Variable {
                name,
                descriptor: Any(None),
            },
            Term::Constant(value) => Term::Constant(value),
        }
    }
}

/// Serde helper for the variable inner object: `{"name": "x", "type": <type_system::Type>}`.
///
/// The `type` field carries the full unified [`type_system::Type`]
/// rather than a legacy [`ValueType`](Type), written by its names (see
/// [`type_system::wire`]); `None` denotes an "untyped" variable.
#[derive(serde::Serialize, serde::Deserialize)]
struct VarInfo {
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    #[serde(rename = "type", skip_serializing_if = "Option::is_none")]
    content_type: Option<type_system::Type>,
}

/// [`VarInfo`] borrowed from the term it spells, for writing: the same
/// keys, so the same bytes, with nothing copied.
#[derive(serde::Serialize)]
struct VarInfoRef<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<&'a str>,
    #[serde(rename = "type", skip_serializing_if = "Option::is_none")]
    content_type: Option<type_system::Type>,
}

/// How a term is written: a variable as `{"?": {"name": "x"}}`, a
/// constant as its value, borrowed from the term so nothing is copied.
#[derive(serde::Serialize)]
#[serde(untagged)]
enum TermReprRef<'a> {
    Variable {
        #[serde(rename = "?")]
        var: VarInfoRef<'a>,
    },
    Constant(&'a Value),
}

impl<T: Typed> serde::Serialize for Term<T> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let repr = match self {
            Term::Variable {
                name, descriptor, ..
            } => TermReprRef::Variable {
                var: VarInfoRef {
                    name: name.as_deref(),
                    content_type: descriptor.kind(),
                },
            },
            Term::Constant(value) => TermReprRef::Constant(value),
        };
        repr.serialize(serializer)
    }
}

impl<'de, T: Typed> serde::Deserialize<'de> for Term<T> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        // Deserialize into raw JSON first so we can handle the variable `{"?": ...}`
        // case and preserve integer types (u128/i128 don't survive serde_json's
        // untagged enum deserialization for Value).
        let raw = buffer(deserializer)?;
        Term::from_json(raw).map_err(DeserializeError::custom)
    }
}

impl<T: Typed> Term<T> {
    /// A number read from a body, in the one type of number this term is
    /// of. A `3` written bare is read as a natural, and as what a floor makes
    /// it is an integer. A number that type does not have (`2.5` for an
    /// integer), any other value, and one of a term of no one number type
    /// are as they were read.
    fn number_of_type(value: Value) -> Value {
        let Some(target) = <<T as Typed>::Descriptor as TypeDescriptor>::TYPE else {
            return value;
        };
        if value.data_type() == target || !target.is_number() {
            return value;
        }
        Numeric::try_from(value.clone())
            .ok()
            .and_then(|number| number.adapt(target))
            .map_or(value, Value::from)
    }

    /// The term `raw` is written as, read as [`Deserialize`](serde::Deserialize)
    /// reads one, from a value already read. A [`Pattern`](crate::Pattern)
    /// looks into what stands where a parameter does before it knows
    /// whether it is a term, and reads it here without reading it again.
    pub(crate) fn from_json(raw: serde_json::Value) -> Result<Self, serde_json::Error> {
        match raw {
            serde_json::Value::Object(mut map) if map.contains_key("?") => {
                let var: VarInfo = body::from_value(map.remove("?").unwrap_or_default())?;
                // A variable is its `?` alone: a key beside it is one a
                // body in a format this release writes does not hold.
                for key in map.keys() {
                    body::unknown(|| key.clone());
                }
                Ok(Term::Variable {
                    name: var.name.map(Arc::from),
                    descriptor: <T as Typed>::Descriptor::from_kind(var.content_type),
                })
            }
            serde_json::Value::Number(n) => {
                let value = if let Some(u) = n.as_u64() {
                    Value::UnsignedInt(u as u128)
                } else if let Some(i) = n.as_i64() {
                    Value::SignedInt(i as i128)
                } else if let Some(f) = n.as_f64() {
                    Value::Float(f)
                } else {
                    return Err(serde_json::Error::custom(format!(
                        "unsupported number: {n}"
                    )));
                };
                Ok(Term::Constant(Self::number_of_type(value)))
            }
            raw => {
                let value: Value = body::from_value(raw)?;
                Ok(Term::Constant(Self::number_of_type(value)))
            }
        }
    }
}

/// What a term, a pattern or a proposition is written as, read before it
/// is known which it is, as JSON holds it. A stored rule body writes a
/// constant composite as its canonical bytes, and JSON holds no bytes:
/// each byte string is read as the composite it is and held as JSON
/// writes that composite, `{"map": [[key, value], ...]}`, `{"tuple":
/// [...]}` or `{"list": [...]}`, which a value reads back as the same composite. Bytes that
/// are no composite are refused. Everything else is held as
/// [`serde_json::Value`] holds it, so a body that holds no composite is
/// read exactly as `serde_json::Value` reads it.
pub(crate) fn buffer<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<serde_json::Value, D::Error> {
    deserializer.deserialize_any(Buffer)
}

/// One part of what [`buffer`] reads.
pub(crate) struct Buffered(pub(crate) serde_json::Value);

impl<'de> serde::Deserialize<'de> for Buffered {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        buffer(deserializer).map(Buffered)
    }
}

struct Buffer;

impl Buffer {
    /// A scalar, as `serde_json::Value` reads it.
    fn json<'de, E: DeserializeError>(
        scalar: impl serde::Deserializer<'de, Error = E>,
    ) -> Result<serde_json::Value, E> {
        <serde_json::Value as serde::Deserialize>::deserialize(scalar)
    }
}

impl<'de> Visitor<'de> for Buffer {
    type Value = serde_json::Value;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("any valid JSON value, or the bytes of a composite")
    }

    fn visit_bool<E: DeserializeError>(self, value: bool) -> Result<Self::Value, E> {
        Buffer::json(value.into_deserializer())
    }

    fn visit_i64<E: DeserializeError>(self, value: i64) -> Result<Self::Value, E> {
        Buffer::json(value.into_deserializer())
    }

    fn visit_i128<E: DeserializeError>(self, value: i128) -> Result<Self::Value, E> {
        Buffer::json(value.into_deserializer())
    }

    fn visit_u64<E: DeserializeError>(self, value: u64) -> Result<Self::Value, E> {
        Buffer::json(value.into_deserializer())
    }

    fn visit_u128<E: DeserializeError>(self, value: u128) -> Result<Self::Value, E> {
        Buffer::json(value.into_deserializer())
    }

    fn visit_f64<E: DeserializeError>(self, value: f64) -> Result<Self::Value, E> {
        Buffer::json(value.into_deserializer())
    }

    fn visit_str<E: DeserializeError>(self, value: &str) -> Result<Self::Value, E> {
        Ok(serde_json::Value::String(value.to_owned()))
    }

    fn visit_string<E: DeserializeError>(self, value: String) -> Result<Self::Value, E> {
        Ok(serde_json::Value::String(value))
    }

    fn visit_none<E: DeserializeError>(self) -> Result<Self::Value, E> {
        Ok(serde_json::Value::Null)
    }

    fn visit_unit<E: DeserializeError>(self) -> Result<Self::Value, E> {
        Ok(serde_json::Value::Null)
    }

    fn visit_some<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Self::Value, D::Error> {
        buffer(deserializer)
    }

    fn visit_bytes<E: DeserializeError>(self, bytes: &[u8]) -> Result<Self::Value, E> {
        let composite = Composite::from_bytes(bytes)
            .map_err(|error| E::custom(format!("bytes that are no map or list: {error}")))?;
        serde_json::to_value(&composite).map_err(E::custom)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut items: A) -> Result<Self::Value, A::Error> {
        let mut array = Vec::new();
        while let Some(Buffered(item)) = items.next_element()? {
            array.push(item);
        }
        Ok(serde_json::Value::Array(array))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut entries: A) -> Result<Self::Value, A::Error> {
        let mut object = serde_json::Map::new();
        while let Some((key, Buffered(value))) = entries.next_entry::<String, Buffered>()? {
            object.insert(key, value);
        }
        Ok(serde_json::Value::Object(object))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::type_system::unifier::Context;
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash as HashTrait, Hasher};

    fn hash_of<T: HashTrait>(t: &T) -> u64 {
        let mut h = DefaultHasher::new();
        t.hash(&mut h);
        h.finish()
    }

    /// Two `Term<Any>` values constructed with the same name in
    /// independent calls hash to the same value. This is the
    /// stability guarantee that container caches (planner plans,
    /// rule registries) depend on.
    #[dialog_common::test]
    fn it_hashes_equivalent_terms_to_same_value() {
        let a: Term<Any> = Term::var("x");
        let b: Term<Any> = Term::var("x");
        assert_eq!(a, b, "structurally equivalent terms must compare equal");
        assert_eq!(
            hash_of(&a),
            hash_of(&b),
            "structurally equivalent terms must hash to the same value"
        );

        let c: Term<Any> = Term::Variable {
            name: Some("x".into()),
            descriptor: Some(Type::String).into(),
        };
        let d: Term<Any> = Term::Variable {
            name: Some("x".into()),
            descriptor: Some(Type::String).into(),
        };
        assert_eq!(c, d);
        assert_eq!(hash_of(&c), hash_of(&d));
    }

    /// The `unwrap_or(...).is(...)` builder yields a Premise
    /// containing a `Constraint::Coalesce` with the three slots
    /// wired correctly. `U`'s static type enforces the source's
    /// inner type, the fallback's type, and the output's type
    /// must all match; call sites with type mismatches fail to
    /// compile.
    #[dialog_common::test]
    fn it_builds_coalesce_via_unwrap_or() {
        let nickname: Term<Option<String>> = Term::var("nickname");
        let display: Term<String> = Term::var("display");
        let premise = nickname.unwrap_or("Anon").is(display);

        match premise {
            Premise::Assert(Proposition::Constraint(Constraint::Coalesce(c))) => {
                assert_eq!(c.source.name(), Some("nickname"));
                assert_eq!(c.is.name(), Some("display"));
                match &c.fallback {
                    Term::Constant(Value::String(s)) => assert_eq!(s, "Anon"),
                    other => panic!("expected fallback constant, got {:?}", other),
                }
                // The source's erased kind must preserve the
                // Nothing bit so downstream type-checking can
                // recognize it as set-widened. Without this,
                // Coalesce::validate would reject the builder's
                // own output with `SourceNotOptional`.
                let source_kind = c.source.kind().expect("erased source has a kind");
                assert!(
                    source_kind.is_optional(),
                    "Term<Option<String>>::into::<Term<Any>>() must preserve Nothing"
                );
            }
            other => panic!(
                "expected Premise::Assert(Constraint::Coalesce), got {:?}",
                other
            ),
        }
    }

    /// The erased Coalesce from the typed builder passes
    /// `Coalesce::validate` against a fresh unifier context.
    /// This is the regression test for the bug where the
    /// `Term<Option<U>> -> Term<Any>` conversion stripped the
    /// Nothing bit.
    #[dialog_common::test]
    fn it_validates_builder_coalesce_end_to_end() {
        let nickname: Term<Option<String>> = Term::var("nickname");
        let display: Term<String> = Term::var("display");
        let premise = nickname.unwrap_or("Anon").is(display);

        match premise {
            Premise::Assert(Proposition::Constraint(Constraint::Coalesce(c))) => {
                let mut ctx = Context::new();
                c.validate(&mut ctx)
                    .expect("builder-produced Coalesce must validate");
            }
            other => panic!("expected Constraint::Coalesce, got {:?}", other),
        }
    }

    #[dialog_common::test]
    fn it_serializes_and_deserializes() {
        // Blank variables serialize as {"?": {}}
        let string = Term::<String>::default();
        let json = serde_json::to_string(&string).unwrap();
        // Concrete types include the type tag
        assert!(json.contains("\"?\""));

        // Named variables serialize with name and type
        let title = Term::<String>::var("title");
        let json = serde_json::to_string(&title).unwrap();
        assert!(json.contains("\"name\":\"title\""));

        // Constants serialize as plain values
        let constant: Term<String> = "hello".into();
        assert_eq!(serde_json::to_string(&constant).unwrap(), r#""hello""#);

        // Deserialization of variable
        let json2 = r#"{"?":{"name":"x"}}"#;
        let term: Term<String> = serde_json::from_str(json2).unwrap();
        assert_eq!(term.name(), Some("x"));
        assert!(term.is_variable());

        // Deserialization of constant
        let json3 = r#""hello""#;
        let term: Term<String> = serde_json::from_str(json3).unwrap();
        assert!(term.is_constant());

        // Parameters handle dynamic serialization
        let param = Term::<Any>::default();
        let json = serde_json::to_string(&param).unwrap();
        assert!(json.contains("\"?\""));

        let param: Term<Any> = Term::Variable {
            name: Some("title".into()),
            descriptor: Any(None),
        };
        let json = serde_json::to_string(&param).unwrap();
        assert!(json.contains("\"name\":\"title\""));
    }

    #[dialog_common::test]
    fn it_integrates_variable_system() {
        let string_term = Term::<String>::var("name");
        let entity_term = Term::<Entity>::var("anything");

        assert!(string_term.is_variable());
        assert!(entity_term.is_variable());

        assert_eq!(string_term.name(), Some("name"));
        assert_eq!(string_term.content_type(), Some(Type::String));

        assert_eq!(entity_term.name(), Some("anything"));
        assert_eq!(entity_term.content_type(), Some(Type::Entity));

        // For untyped variables, use Term<Any>
        let untyped: Term<Any> = Term::Variable {
            name: Some("anything".into()),
            descriptor: Any(None),
        };
        assert_eq!(untyped.content_type(), None);
    }

    #[dialog_common::test]
    fn it_supports_turbofish_syntax() {
        let name_term = Term::<String>::var("name");
        let age_term = Term::<u64>::var("age");

        assert!(name_term.is_variable());
        assert!(age_term.is_variable());

        assert_eq!(name_term.name(), Some("name"));
        assert_eq!(age_term.name(), Some("age"));

        assert_eq!(name_term.content_type(), Some(Type::String));
        assert_eq!(age_term.content_type(), Some(Type::UnsignedInt));
    }

    #[dialog_common::test]
    fn it_converts_from_various_types() {
        let term1: Term<String> = "hello".into();
        let term2: Term<String> = "world".to_string().into();

        assert!(term1.is_constant());
        assert!(term2.is_constant());

        assert_eq!(term1.as_constant(), Some(&Value::String("hello".into())));

        let age_term: Term<u32> = 25u32.into();
        let score_term: Term<f64> = 2.5f64.into();
        let active_term: Term<bool> = true.into();

        assert!(age_term.is_constant());
        assert!(score_term.is_constant());
        assert!(active_term.is_constant());

        assert_eq!(age_term.as_constant(), Some(&Value::UnsignedInt(25)));
    }

    #[dialog_common::test]
    fn it_creates_term_from_variable_reference() {
        let entity_term = Term::<Entity>::var("entity");
        let string_term = Term::<String>::var("name");

        assert!(entity_term.is_variable());
        assert!(string_term.is_variable());
        assert_eq!(entity_term.name(), Some("entity"));
        assert_eq!(entity_term.content_type(), Some(Type::Entity));

        assert_eq!(string_term.name(), Some("name"));
        assert_eq!(string_term.content_type(), Some(Type::String));
    }

    #[dialog_common::test]
    fn it_infers_term_types() {
        let thing = Term::var("hello");

        fn do_thing(_term: &Term<String>) {}

        do_thing(&thing);

        let data_type = thing.content_type();
        assert_eq!(data_type, Some(Type::String));
    }

    #[dialog_common::test]
    fn it_creates_equality_constraint() {
        let x = Term::<String>::var("x");
        let y = Term::<String>::var("y");

        let premise = x.is(y);

        match premise {
            Premise::Assert(Proposition::Constraint(Constraint::Equality(constraint))) => {
                assert_eq!(constraint.this.name(), Some("x"));
                assert_eq!(constraint.is.name(), Some("y"));
            }
            _ => panic!("Expected Constraint premise"),
        }
    }

    #[dialog_common::test]
    fn it_creates_equality_with_constant() {
        let x = Term::<u32>::var("x");
        let constant: Term<u32> = 42u32.into();

        let premise = x.is(constant);

        match premise {
            Premise::Assert(Proposition::Constraint(Constraint::Equality(constraint))) => {
                assert_eq!(constraint.this.name(), Some("x"));
                assert!(constraint.is.is_constant());
            }
            _ => panic!("Expected Constraint premise"),
        }
    }

    #[dialog_common::test]
    fn it_widens_to_any() {
        let typed = Term::<String>::var("x");
        let any: Term<Any> = typed.into();

        assert_eq!(any.name(), Some("x"));
        assert_eq!(any.content_type(), Some(Type::String));

        let constant: Term<String> = "hello".into();
        let any: Term<Any> = constant.into();
        assert!(any.is_constant());
        assert_eq!(any.as_constant(), Some(&Value::String("hello".into())));
    }

    #[dialog_common::test]
    fn it_converts_from_typed_term_to_any() {
        let term = Term::<String>::var("name");
        let param = Term::<Any>::from(term);
        assert_eq!(
            param,
            Term::Variable {
                name: Some("name".into()),
                descriptor: Some(Type::String).into(),
            }
        );
    }

    #[dialog_common::test]
    fn it_converts_blank_term_to_any() {
        let term = Term::<String>::blank();
        let param = Term::<Any>::from(term);
        assert_eq!(
            param,
            Term::Variable {
                name: None,
                descriptor: Some(Type::String).into(),
            }
        );
    }

    #[dialog_common::test]
    fn it_converts_constant_term_to_any() {
        let term = Term::from(42u32);
        let param = Term::<Any>::from(term);
        assert_eq!(param, Term::Constant(Value::UnsignedInt(42)));
    }

    #[dialog_common::test]
    fn it_converts_from_term_ref_to_any() {
        let term = Term::<Entity>::var("entity");
        let param = Term::<Any>::from(&term);
        assert_eq!(
            param,
            Term::Variable {
                name: Some("entity".into()),
                descriptor: Some(Type::Entity).into(),
            }
        );
    }

    #[dialog_common::test]
    fn it_serializes_any_blank() {
        let param = Term::<Any>::blank();
        let json = serde_json::to_value(&param).unwrap();
        assert_eq!(json, serde_json::json!({"?": {}}));
    }

    #[dialog_common::test]
    fn it_serializes_any_with_type() {
        let param: Term<Any> = Term::Variable {
            name: Some("x".into()),
            descriptor: Some(Type::String).into(),
        };
        let json = serde_json::to_value(&param).unwrap();
        // A type is written by its names, never by the lattice's bits.
        assert_eq!(
            json,
            serde_json::json!({"?": {"name": "x", "type": {"type": {"text": {}}}}})
        );
    }

    #[dialog_common::test]
    fn it_serializes_any_without_type() {
        let param: Term<Any> = Term::Variable {
            name: Some("x".into()),
            descriptor: Any(None),
        };
        let json = serde_json::to_value(&param).unwrap();
        assert_eq!(json, serde_json::json!({"?": {"name": "x"}}));
    }

    #[dialog_common::test]
    fn it_serializes_any_constant() {
        let param: Term<Any> = Term::Constant(Value::String("hello".into()));
        let json = serde_json::to_value(&param).unwrap();
        assert_eq!(json, serde_json::json!("hello"));
    }

    #[dialog_common::test]
    fn it_deserializes_any_blank() {
        let json = serde_json::json!({"?": {}});
        let param: Term<Any> = serde_json::from_value(json).unwrap();
        assert_eq!(param, Term::blank());
    }

    #[dialog_common::test]
    fn it_deserializes_any_with_type() {
        let type_value =
            serde_json::to_value(type_system::Type::from(Type::String)).expect("type serializes");
        let json = serde_json::json!({"?": {"name": "x", "type": type_value}});
        let param: Term<Any> = serde_json::from_value(json).unwrap();
        assert_eq!(param.name(), Some("x"));
        assert_eq!(param.content_type(), Some(Type::String));
    }

    #[dialog_common::test]
    fn it_deserializes_any_without_type() {
        let json = serde_json::json!({"?": {"name": "x"}});
        let param: Term<Any> = serde_json::from_value(json).unwrap();
        assert_eq!(
            param,
            Term::Variable {
                name: Some("x".into()),
                descriptor: Any(None)
            }
        );
    }

    #[dialog_common::test]
    fn it_preserves_json_integers() {
        let json = serde_json::json!(42);
        let param: Term<Any> = serde_json::from_value(json).unwrap();
        assert_eq!(param, Term::Constant(Value::UnsignedInt(42)));
    }

    #[dialog_common::test]
    fn it_preserves_negative_integers() {
        let json = serde_json::json!(-5);
        let param: Term<Any> = serde_json::from_value(json).unwrap();
        assert_eq!(param, Term::Constant(Value::SignedInt(-5)));
    }

    #[dialog_common::test]
    fn it_preserves_floats() {
        let json = serde_json::json!(3.15);
        let param: Term<Any> = serde_json::from_value(json).unwrap();
        assert_eq!(param, Term::Constant(Value::Float(3.15)));
    }

    #[dialog_common::test]
    fn it_deserializes_any_string_constant() {
        let json = serde_json::json!("hello");
        let param: Term<Any> = serde_json::from_value(json).unwrap();
        assert_eq!(param, Term::Constant(Value::String("hello".into())));
    }

    #[dialog_common::test]
    fn it_deserializes_any_boolean_constant() {
        let json = serde_json::json!(true);
        let param: Term<Any> = serde_json::from_value(json).unwrap();
        assert_eq!(param, Term::Constant(Value::Boolean(true)));
    }

    #[dialog_common::test]
    fn it_round_trips_any_through_json() {
        let cases = vec![
            Term::<Any>::blank(),
            Term::Variable {
                name: Some("y".into()),
                descriptor: Any(None),
            },
            Term::Constant(Value::String("hello".into())),
            Term::Constant(Value::Boolean(true)),
        ];

        for param in cases {
            let json = serde_json::to_value(&param).unwrap();
            let restored: Term<Any> = serde_json::from_value(json).unwrap();
            assert_eq!(param, restored, "Round-trip failed for {:?}", param);
        }
    }

    #[dialog_common::test]
    fn it_displays_any_correctly() {
        assert_eq!(Term::<Any>::blank().to_string(), "_");
        assert_eq!(
            Term::<Any>::typed_var("x", type_system::Type::from(Type::String)).to_string(),
            "?x<String>"
        );
        assert_eq!(Term::<Any>::var("y").to_string(), "?y<Value>");
    }

    #[dialog_common::test]
    fn it_has_any_helper_methods() {
        let blank = Term::<Any>::blank();
        assert!(blank.is_blank());
        assert!(!blank.is_constant());
        assert!(blank.is_variable());
        assert_eq!(blank.name(), None);
        assert_eq!(blank.content_type(), None);

        let variable: Term<Any> = Term::Variable {
            name: Some("x".into()),
            descriptor: Some(Type::String).into(),
        };
        assert!(!variable.is_blank());
        assert!(!variable.is_constant());
        assert!(variable.is_variable());
        assert_eq!(variable.name(), Some("x"));
        assert_eq!(variable.content_type(), Some(Type::String));

        let constant: Term<Any> = Term::Constant(Value::UnsignedInt(42));
        assert!(!constant.is_blank());
        assert!(constant.is_constant());
        assert!(!constant.is_variable());
        assert_eq!(constant.name(), None);
        assert_eq!(constant.content_type(), Some(Type::UnsignedInt));
        assert_eq!(constant.as_constant(), Some(&Value::UnsignedInt(42)));
    }

    #[test]
    fn it_narrows_variable_to_typed() {
        let var = Term::<Any>::var("x");
        let narrowed: Term<u32> = var.narrow().unwrap();
        assert_eq!(narrowed.name(), Some("x"));
    }

    #[test]
    fn it_narrows_blank_to_typed() {
        let blank = Term::<Any>::blank();
        let narrowed: Term<String> = blank.narrow().unwrap();
        assert!(narrowed.is_blank());
    }

    #[test]
    fn it_narrows_compatible_constant() {
        let term = Term::<Any>::Constant(Value::String("hello".into()));
        let narrowed: Term<String> = term.narrow().unwrap();
        assert_eq!(narrowed.as_constant(), Some(&Value::String("hello".into())));
    }

    #[test]
    fn it_narrows_constant_to_any() {
        let term = Term::<Any>::Constant(Value::String("hello".into()));
        let narrowed: Term<Any> = term.narrow().unwrap();
        assert_eq!(narrowed.as_constant(), Some(&Value::String("hello".into())));
    }

    #[test]
    fn it_rejects_incompatible_narrow() {
        let term = Term::<Any>::Constant(Value::String("hello".into()));
        let result: Result<Term<u32>, _> = term.narrow();
        assert!(result.is_err());
        let err = result.unwrap_err();
        match err {
            FieldTypeError::TypeMismatch { expected, .. } => {
                assert_eq!(expected, Type::UnsignedInt);
            }
            other => panic!("Expected TypeMismatch, got {:?}", other),
        }
    }

    #[test]
    fn it_rejects_int_narrowed_to_string() {
        let term = Term::<Any>::Constant(Value::UnsignedInt(42));
        let result: Result<Term<String>, _> = term.narrow();
        assert!(result.is_err());
    }

    #[test]
    fn it_narrows_unsigned_int_constant() {
        let term = Term::<Any>::Constant(Value::UnsignedInt(42));
        let narrowed: Term<u32> = term.narrow().unwrap();
        assert_eq!(narrowed.as_constant(), Some(&Value::UnsignedInt(42)));
    }

    #[test]
    fn it_narrows_bool_constant() {
        let term = Term::<Any>::Constant(Value::Boolean(true));
        let narrowed: Term<bool> = term.narrow().unwrap();
        assert_eq!(narrowed.as_constant(), Some(&Value::Boolean(true)));
    }

    #[test]
    fn it_rejects_bool_narrowed_to_int() {
        let term = Term::<Any>::Constant(Value::Boolean(true));
        let result: Result<Term<u32>, _> = term.narrow();
        assert!(result.is_err());
    }

    #[test]
    fn it_rejects_typed_variable_narrowed_to_wrong_type() {
        let int_var: Term<u32> = Term::var("before");
        let any: Term<Any> = int_var.into();
        assert_eq!(any.content_type(), Some(Type::UnsignedInt));
        let result: Result<Term<String>, _> = any.narrow();
        assert!(result.is_err());
    }

    #[test]
    fn it_narrows_typed_variable_to_same_type() {
        let int_var: Term<u32> = Term::var("x");
        let any: Term<Any> = int_var.into();
        let narrowed: Term<u32> = any.narrow().unwrap();
        assert_eq!(narrowed.name(), Some("x"));
    }

    #[test]
    fn it_narrows_untyped_variable_to_any_type() {
        let var = Term::<Any>::var("x");
        assert_eq!(var.content_type(), None);
        let narrowed: Term<String> = var.narrow().unwrap();
        assert_eq!(narrowed.name(), Some("x"));
    }
}
