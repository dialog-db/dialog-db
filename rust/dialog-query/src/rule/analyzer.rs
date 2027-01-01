//! Rule analysis: the phase between parsing and planning.
//!
//! The rule pipeline has three phases:
//!
//! 1. **Parse.** A `DeductiveRuleDescriptor` carries the user's
//!    syntactic form: a conclusion and a list of premises with
//!    user-supplied terms.
//! 2. **Analyze.** Type inference runs against the premises'
//!    slots; type errors (`RequiredHeadFromOptional`, Coalesce
//!    contract violations) surface here. The output is an
//!    `AnalyzedRule`: every premise carries a shared, read-only
//!    view of the rule-wide [`TypeEnv`], plus a dependency graph
//!    describing which premise binds and which reads each variable.
//! 3. **Plan.** Given an `AnalyzedRule` and a scope of already-bound
//!    variables, the planner orders the premises by cost and
//!    produces a `Conjunction` ready for execution.
//!
//! Analysis is rule-scoped; the result is immutable. Planning, by
//! contrast, runs repeatedly against the same analyzed rule, once
//! per scope. A scope is the set of head variables that arrive
//! *already bound* from the surrounding query (the binding pattern,
//! not the bound values): a rule invoked with `this` bound plans
//! differently from the same rule invoked with `name` bound,
//! because each premise's feasibility and cost depend on what is
//! bound going in. Two callers that bind the same variables to
//! different values share one plan. This is distinct from
//! [`DeductiveRule::apply`](crate::DeductiveRule), which binds
//! concrete values into the head.

use crate::attribute::{Relation, The};
use crate::concept::descriptor::ConceptDescriptor;
use crate::constraint::Constraint;
use crate::corpus::Type as ValueType;
use crate::error::{AnalysisError, TypeError};
use crate::formula::FormulaQuery;
use crate::formula::decimal::{self, bound, declaration};
use crate::pattern::Pattern;
use crate::planner::categorize;
use crate::premise::Negation;
use crate::proposition::Proposition;
use crate::query::about_head;
use crate::reduce::{Aggregator, ReduceEntry, ReduceSpec};
use crate::resolver::ResolverQuery;
use crate::rule::Rule;
use crate::rule::RuleKind;
use crate::rule::canonical::{Identity, Label, Trigger};
use crate::rule::deductive::rename::{Rename, rename_term};
use crate::rule::types::TypeEnv;
use crate::rule::write::Writes;
use crate::supplied::{ANALYZE, EXPAND, READ, STORED};
use crate::term::Term;
use crate::type_system::decimal::{Decimal, Expression};
use crate::type_system::unifier::Context;
use crate::type_system::{Primitive, Type as Kind};
use crate::types::Any;
use crate::{Entity, Environment, Premise};
#[cfg(test)]
use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::slice::from_ref;
use std::sync::Arc;

/// Variable-usage information for a single premise.
///
/// Computed during analysis by walking the premise's schema and
/// parameters: a variable is in `binds` if the premise will produce
/// a value for it (positive premise; non-blank parameter slot), and
/// in `needs` if the premise reads it without binding (e.g. a
/// required slot the premise can't satisfy on its own, or a value
/// it has to look up). A variable can appear in both sets when the
/// schema lists it under multiple slots with mixed requirements.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PremiseVars {
    /// Variables this premise will bind upon execution.
    pub binds: BTreeSet<String>,
    /// Variables this premise needs already bound to execute.
    pub needs: BTreeSet<String>,
}

/// The dependency structure of a rule body: the partial order `≺`
/// from a SIPS (Sideways Information Passing Strategy), the
/// magic-sets device for deciding how bound values flow between body
/// literals (Alviano Def. 3.1.3). "Sideways information passing"
/// names the idea: once one literal binds a variable, that binding
/// is passed sideways to the other literals that need it.
///
/// Half of a SIPS is the binding function (which variables each
/// premise binds, `feasibility::categorize`); this is the other half,
/// the order/dependency relation. `requires[i]` is the set of premise
/// indices that must execute before premise `i` because they bind a
/// variable in `needs[i]`. Given a binding, the edges name which
/// premises it affects/unblocks: the dependency index the
/// demand-driven incremental work consumes. It is cost-free and
/// order-agnostic: cost-driven reordering happens during planning, not
/// here.
///
/// # Example
///
/// Consider a two-premise body (`?cause` is the attribute query's
/// fourth slot, the causal stamp):
///
/// ```text
/// 0: note/body(?this, ?text, ?cause)  // attribute query
/// 1: text/length(?text, ?len)         // formula: needs ?text, binds ?len
/// ```
///
/// The attribute query's lookup slots (the constant attribute
/// `note/body` plus `?this`/`?text`) form one choice group,
/// and `?cause` is bound by whatever satisfies it.
/// The constant attribute satisfies the group, so every free
/// variable in that premise is a *binding*, not a requirement:
/// premise 0 binds `?this`, `?text`, and `?cause` and needs nothing.
/// Premise 1 reads `?text` without producing it, so it depends on
/// premise 0:
///
/// ```text
/// usage[0].binds = {this, text, cause}   usage[0].needs = {}
/// usage[1].binds = {len}                 usage[1].needs = {text}
///
/// requires[0] = {}     // premise 0 needs nothing
/// requires[1] = {0}    // premise 1 needs ?text, which premise 0 binds
/// ```
///
/// The edge `1 -> 0` (premise 1 requires premise 0) is the only
/// dependency, and it holds regardless of the order the premises were
/// written in: swapping the two lines yields the same edge with the
/// indices relabeled, because `requires` is matched on `needs`/`binds`
/// variable names, not position.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DependencyGraph {
    /// Per-premise variable usage in the original order.
    pub usage: Vec<PremiseVars>,
    /// `requires[i]` lists the premise indices `j` such that
    /// premise `j` binds a variable premise `i` needs.
    pub requires: Vec<BTreeSet<usize>>,
}

impl DependencyGraph {
    /// Returns `true` if no premises were analyzed.
    pub fn is_empty(&self) -> bool {
        self.usage.is_empty()
    }

    /// Number of premises in the graph.
    pub fn len(&self) -> usize {
        self.usage.len()
    }

    /// Compute the dependency graph for a rule's premises.
    ///
    /// The graph is order-independent (each premise's binds/needs come
    /// from its own schema, and the `requires` edges from matching one
    /// premise's needs to another's binds), so it is computed from the
    /// premises directly, before any execution order is chosen. The
    /// per-premise categorization reuses the planner's single
    /// definition of feasibility ([`categorize`]) at empty scope: a
    /// choice group is satisfied only by a constant member here, since
    /// nothing is bound yet.
    pub fn from_premises(premises: &[Premise]) -> Self {
        let empty = Environment::new();
        let usage: Vec<PremiseVars> = premises
            .iter()
            .map(|premise| {
                let is_negation = matches!(premise, Premise::Unless(_));
                let (binds, requires) = categorize(
                    &premise.schema(),
                    &premise.parameters(),
                    is_negation,
                    &empty,
                );
                PremiseVars {
                    binds: binds.iter().map(String::from).collect(),
                    needs: requires.iter().map(String::from).collect(),
                }
            })
            .collect();

        // For each premise i, find every other premise j (j != i)
        // that binds something i needs.
        let mut binding: Vec<(&str, usize)> = Vec::new();
        if usage.iter().any(|vars| !vars.needs.is_empty()) {
            binding.reserve_exact(usage.iter().map(|vars| vars.binds.len()).sum());
            for (j, vars) in usage.iter().enumerate() {
                binding.extend(vars.binds.iter().map(|bind| (bind.as_str(), j)));
            }
            binding.sort_unstable();
        }
        let requires = usage.iter().enumerate().map(|(i, vars)| {
            let binding = vars.needs.iter().flat_map(|need| {
                let from = binding.partition_point(|(bind, _)| *bind < need.as_str());
                binding[from..]
                    .iter()
                    .take_while(move |(bind, _)| bind == need)
            });
            binding.map(|(_, j)| *j).filter(|j| *j != i).collect()
        });
        let requires = requires.collect();

        Self { usage, requires }
    }

    /// The graph of a body that is this one's with its variables renamed, all
    /// at once, as `names` says.
    fn respelled(&self, names: &Rename) -> Self {
        let name = |of: &String| names.get(of).unwrap_or(of).clone();
        let named = |vars: &BTreeSet<String>| vars.iter().map(name).collect();
        let usage = self.usage.iter().map(|vars| PremiseVars {
            binds: named(&vars.binds),
            needs: named(&vars.needs),
        });
        Self {
            usage: usage.collect(),
            requires: self.requires.clone(),
        }
    }
}

/// A rule that has passed analysis. Carries the conclusion, the
/// premises (in their original authored order; analysis never
/// reorders), the rule-wide inferred type environment, and a
/// per-premise dependency graph.
///
/// This is the fact of analysis. The planner reads it (or its
/// pieces) to build per-step plans; future iterations of the
/// planner can consume the dependency graph directly to avoid
/// re-walking schemas on every iteration.
#[derive(Debug, Clone, PartialEq)]
pub struct AnalyzedRule {
    /// The rule's conclusion.
    pub conclusion: ConceptDescriptor,
    /// The premises in the rule's canonical spelling (see
    /// [`canonical`](crate::rule::canonical)): locals renamed by the
    /// body's structure and premises sorted. Planning orders a working
    /// copy per scope.
    pub premises: Vec<Premise>,
    /// The rule-wide inferred type environment. Shared via
    /// [`Arc`] across consumers.
    pub types: Arc<TypeEnv>,
    /// Per-premise variable usage and dependency edges. Indexed
    /// in the same order as `premises`.
    pub graph: DependencyGraph,
    /// The checked `reduce` clause entries, one per reduced head
    /// field, in field-name order. Empty for a plain rule. The
    /// grouping fields are *derived* wherever evaluation needs them
    /// (the head fields not reduced), never stored.
    pub reduce: Vec<ReduceEntry>,
    /// The body as the author spelled it, when it differs from the
    /// canonical spelling: what the rule encodes to for storage and
    /// display, so an author reads back their own names.
    pub authored: Option<Arc<Authored>>,
    /// The rule's canonical spelling (see
    /// [`canonical`](crate::rule::canonical)), which its identity
    /// hashes, when it was taken as the rule compiled: a rule its writer
    /// compiles. `None` for a rule the engine writes for itself, which takes
    /// its spelling on first ask (`DeductiveRule::canonical_spelling`).
    pub canonical: Option<Arc<Identity>>,
    /// The rule's head as a set of writes, over the working spelling's
    /// variables: what it asserts and retracts. `None` for a folding
    /// rule, whose head is `conclusion` and its folds.
    pub writes: Option<Arc<Writes>>,
    /// Whether `conclusion` is the rule's head: a concept whose operands
    /// (`this`, each field and each key) are body variables. A head of
    /// writes about several entities, or holding a constant, is shown
    /// as the concept its writes form ([`Writes::view`]) and is
    /// evaluated by its writes alone.
    pub shaped: bool,
    /// The variable the head concludes, as the author named it, that only
    /// an optional member of a record binds, where a record built of it
    /// takes it as present. The rule concludes from the rows that hold it,
    /// and is refused where it is written
    /// (`DeductiveRule::strict`).
    pub unheld: Option<Box<str>>,
    /// The variables a deduction writes into fields that read a number
    /// differently, one under two names an equality ties included. The body
    /// holds the number as none of the fields types it, and each such write
    /// is evaluated as the rule of it alone.
    pub several: Option<Box<BTreeSet<String>>>,
}

/// A rule body as its author spelled it.
#[derive(Debug, Clone, PartialEq)]
pub struct Authored {
    /// The premises in authored order, under authored names.
    pub premises: Vec<Premise>,
    /// The reduce entries under authored names.
    pub reduce: Vec<ReduceEntry>,
    /// The writes as written, when they differ from the ones the rule
    /// makes: a write holding a pattern, or retracting what a cell
    /// holds, is made by writes of terms over premises of their own
    /// (see `Writes::lowered`).
    pub writes: Option<Arc<Writes>>,
}

impl AnalyzedRule {
    /// Whether the head writes the number `name` holds into fields that read
    /// it differently ([`Self::several`]).
    pub(crate) fn writes_differently(&self, name: &str) -> bool {
        (self.several.as_ref()).is_some_and(|several| several.contains(name))
    }

    /// The analysis of the rule that concludes `conclusion` from `premises`,
    /// where both are this rule's with the variables renamed, all at once, as
    /// `names` says: what analyzing it anew would find. The types and the
    /// dependencies of a body say nothing of what its variables are called.
    /// `conclusion` is the head, whose operands the variables are named by.
    pub(crate) fn respelled(
        &self,
        conclusion: ConceptDescriptor,
        premises: Vec<Premise>,
        names: &Rename,
    ) -> Self {
        AnalyzedRule {
            conclusion,
            premises,
            types: Arc::new(self.types.respelled(names)),
            graph: self.graph.respelled(names),
            reduce: self.folds_as(names),
            authored: None,
            canonical: None,
            writes: None,
            shaped: true,
            unheld: None,
            several: self.several.as_ref().map(|several| {
                let named = several.iter().map(|of| names.get(of).unwrap_or(of).clone());
                Box::new(named.collect())
            }),
        }
    }

    /// The folds of this rule, its variables renamed as `names` says.
    pub(crate) fn folds_as(&self, names: &Rename) -> Vec<ReduceEntry> {
        let term = |term: &Term<Any>| rename_term(term, names);
        let entries = self.reduce.iter().map(|entry| ReduceEntry {
            field: names.get(&entry.field).unwrap_or(&entry.field).clone(),
            input: term(&entry.input),
            by: entry.by.as_ref().map(term),
            with: entry.with.iter().map(term).collect(),
            ..entry.clone()
        });
        entries.collect()
    }

    /// The relations this rule needs derived (see
    /// [`DeductiveRule::needing`](crate::DeductiveRule::needing)): none
    /// for a rule the engine writes for itself.
    pub(crate) fn needs(&self) -> &[String] {
        self.canonical
            .as_ref()
            .map(|identity| identity.needs.as_slice())
            .unwrap_or_default()
    }

    /// Refuse `rule`, whose analysis this is, where its head concludes a
    /// variable only an optional member of a record binds: what a rule that
    /// reads the relation itself is refused for.
    pub(crate) fn strict<T: Into<Rule>>(&self, rule: impl FnOnce() -> T) -> Result<(), TypeError> {
        match &self.unheld {
            None => Ok(()),
            Some(variable) => Err(TypeError::RequiredHeadFromOptional {
                rule: Box::new(rule().into()),
                variable: variable.to_string(),
            }),
        }
    }

    /// This analysis with its rule needing each relation `needs` names
    /// derived, sorted and each once; `None` when it needs just those
    /// already. Each is a relation's name, `domain/name`, and only a rule
    /// its writer compiles, whose head is a set of writes, needs any.
    pub(crate) fn needing(&self, mut needs: Vec<String>) -> Result<Option<Self>, TypeError> {
        needs.sort();
        needs.dedup();
        if needs.as_slice() == self.needs() {
            return Ok(None);
        }
        for need in &needs {
            need.parse::<Relation>()
                .map_err(|_| TypeError::InvalidAttributeSyntax {
                    actual: need.clone(),
                })?;
        }
        let Some(identity) = self
            .canonical
            .as_ref()
            .filter(|identity| identity.writes.is_some())
        else {
            return Err(TypeError::TypeInference {
                reason: "only a rule whose head is a set of writes needs a relation derived"
                    .to_string(),
            });
        };
        let mut analysis = self.clone();
        analysis.canonical = Some(Arc::new(Identity {
            needs,
            ..(**identity).clone()
        }));
        Ok(Some(analysis))
    }

    /// This analysis with its rule triggered as `label` says; `None` when
    /// it is so already. The trigger is a relation's name, and only a rule
    /// its writer compiles, whose head is a set of writes, has one.
    pub(crate) fn labeled(&self, label: Label) -> Result<Option<Self>, TypeError> {
        for name in label.trigger.iter().flat_map(Trigger::relations) {
            name.parse::<Relation>()
                .map_err(|_| TypeError::InvalidAttributeSyntax {
                    actual: name.to_string(),
                })?;
        }
        let Some(identity) = self
            .canonical
            .as_ref()
            .filter(|identity| identity.writes.is_some())
        else {
            return Err(TypeError::TypeInference {
                reason: "only a rule whose head is a set of writes takes a trigger: leave it out"
                    .to_string(),
            });
        };
        if identity.label == label {
            return Ok(None);
        }
        let mut analysis = self.clone();
        analysis.canonical = Some(Arc::new(Identity {
            label,
            ..(**identity).clone()
        }));
        Ok(Some(analysis))
    }

    /// Build a partial, *unanalyzed* rule for display only, used to
    /// embed an in-progress rule in a compile error. Carries the
    /// conclusion and premises but an empty type env and graph; such a
    /// rule is never planned or evaluated.
    pub fn in_progress(conclusion: ConceptDescriptor, premises: Vec<Premise>) -> Self {
        AnalyzedRule {
            conclusion,
            premises,
            types: Arc::new(TypeEnv::new()),
            graph: DependencyGraph::default(),
            reduce: Vec::new(),
            authored: None,
            canonical: None,
            writes: None,
            shaped: true,
            unheld: None,
            several: None,
        }
    }

    /// The rule's head as a set of writes, when it has one.
    pub fn writes(&self) -> Option<&Writes> {
        self.writes.as_deref()
    }

    /// Iterate over the analyzed premises.
    pub fn premises(&self) -> impl Iterator<Item = &Premise> {
        self.premises.iter()
    }

    /// Look up a variable's inferred type by name.
    pub fn type_of(&self, name: &str) -> Option<&Kind> {
        self.types.get(name)
    }

    /// The concepts this rule negates: its *negative IDB edges*.
    /// One entry per `unless` premise over a concept, identified by
    /// the concept's content-addressed URI. Deductive self-negation
    /// is rejected at analysis, so for a deductive rule none of
    /// these is its own conclusion; the global stratification pass
    /// consumes these edges to order (or reject) cycles that span
    /// multiple rules. (An inductive rule may negate its own
    /// conclusion — the idempotence guard — but inductive rules
    /// never feed that pass.)
    pub fn negated_concepts(&self) -> impl Iterator<Item = Entity> + '_ {
        self.premises.iter().filter_map(|premise| match premise {
            Premise::Unless(Negation(Proposition::Concept(query))) => Some(query.predicate.this()),
            _ => None,
        })
    }

    /// Whether every premise reads only the head entity's own facts:
    /// each attribute premise (positive, optional, or negated) is a
    /// lookup `of ?this`, and the remaining premises are row-local
    /// transforms (formulas, constraints) over those bindings.
    ///
    /// For an entity-local rule, a base-fact change for entity `E`
    /// can only affect the rule's rows whose subject is `E` — the
    /// soundness condition for maintaining a subscription by
    /// re-deriving just the touched entities instead of
    /// re-evaluating the whole query. Concept premises are
    /// cross-entity by construction (the target entity is a field
    /// value, not the subject), so any rule carrying one is
    /// non-local. A *reducing* rule is never local regardless of its
    /// premises: its folds read the whole relation, so one entity's
    /// fact change moves its entire group's row.
    pub fn is_entity_local(&self) -> bool {
        // A head of several entities, or of a constant one, has no one
        // subject a fact change is local to.
        self.shaped
            && self.reduce.is_empty()
            && self
                .premises
                .iter()
                .all(|premise| about_head(premise, "this"))
    }
}

/// Run analysis over the rule's premises:
///
/// 1. Infer the rule-wide type environment from each premise's
///    slot kinds.
/// 2. Check that no conclusion variable's inferred type admits
///    `Nothing`: a required head can't accept `Absent`.
/// 3. Validate every Coalesce constraint's type contract.
///
/// Returns the analyzed rule on success, or an [`AnalysisError`]
/// describing the type problem. `DeductiveRule::new` wraps these
/// in the corresponding [`TypeError`](crate::error::TypeError)
/// variants with the planned rule embedded for display.
pub fn analyze(
    conclusion: ConceptDescriptor,
    premises: Vec<Premise>,
    kind: RuleKind,
) -> Result<AnalyzedRule, AnalysisError> {
    analyze_with(conclusion, premises, kind, Vec::new())
}

/// Why a numeric head field of type `declared` does not read every
/// number of `inferred`, with the shape it does not read: `None` when
/// it reads them all. A number is read through the band: a natural
/// reads as an integer and as a float, an integer as a float; an
/// integer does not read as a natural (it may be negative) and a
/// float not as an integer (it may have a fraction). Only a variable
/// the body types as a number is held to the band; one it leaves
/// open, or types outside the numbers, is not judged here.
fn head_mismatch(
    field: &str,
    the: &The,
    declared: &Kind,
    inferred: &Kind,
) -> Option<(ValueType, String)> {
    let present = inferred.clone().required().primitive_part();
    let target = declared.clone().required().primitive_part();
    if let Some(shape) = disjoint(present, target) {
        return Some((
            shape,
            format!(
                "{the} holds no value of the one, so the rule would conclude nothing; bind ?{field} from a value the field reads, or declare the field {inferred}"
            ),
        ));
    }
    // A scaled decimal read has already filtered non-finite values.
    if declaration(declared) == Some(Decimal::Finite) && declaration(inferred).is_some() {
        return None;
    }
    let numbers = Primitive::NUMBERS;
    if present.intersect(numbers) != Some(present) || target.intersect(numbers).is_none() {
        return None;
    }
    for shape in present.iter() {
        if target.contains(shape)
            || (target.contains(ValueType::Decimal)
                && matches!(shape, ValueType::UnsignedInt | ValueType::SignedInt))
        {
            continue;
        }
        let reads = match shape {
            ValueType::UnsignedInt => {
                target.contains(ValueType::SignedInt) || target.contains(ValueType::Float)
            }
            ValueType::SignedInt => target.contains(ValueType::Float),
            _ => false,
        };
        if reads {
            continue;
        }
        let reason = match shape {
            ValueType::SignedInt => format!(
                "it may be negative; narrow it with a comparison such as `?{field} >= 0`, or declare the field integer"
            ),
            ValueType::Float => "it may have a fraction; round it with math/floor, math/round or math/truncate, or declare the field float".to_string(),
            _ => "no number of one type is of the other".to_string(),
        };
        return Some((shape, reason));
    }
    None
}

/// The number types the premises that must hold read `variable` as, each on
/// its own: the variable itself, or one that an equality among them ties to
/// it, directly or along a chain. A premise that leaves it open says none.
fn read_as(premises: &[Premise], variable: &str) -> Vec<Kind> {
    let positive = || {
        premises.iter().filter_map(|premise| match premise {
            Premise::Assert(proposition) => Some((premise, proposition)),
            Premise::Unless(_) => None,
        })
    };
    let ties: Vec<(&str, &str)> = positive()
        .filter_map(|(_, proposition)| match proposition {
            Proposition::Constraint(Constraint::Equality(equality)) => {
                match (&equality.this, &equality.is) {
                    (Pattern::Term(this), Pattern::Term(is)) => Some((this.name()?, is.name()?)),
                    _ => None,
                }
            }
            _ => None,
        })
        .collect();
    let mut tied = BTreeSet::from([variable]);
    loop {
        let known = tied.len();
        for (this, is) in &ties {
            if tied.contains(this) || tied.contains(is) {
                tied.extend([*this, *is]);
            }
        }
        if tied.len() == known {
            break;
        }
    }
    let numbers = Primitive::NUMBERS;
    positive()
        .filter_map(|(premise, _)| TypeEnv::infer(from_ref(premise)).ok())
        .flat_map(|types| {
            tied.iter()
                .filter_map(|name| types.get(name).cloned())
                .collect::<Vec<_>>()
        })
        .flat_map(|kind| {
            // A sized type lists every number type and reads each as the
            // one it is stored as.
            let sized: Vec<Kind> = match &kind {
                Kind::Refined(_, refinement) => refinement
                    .views
                    .iter()
                    .map(|view| Kind::from(view.storage()))
                    .collect(),
                Kind::Primitive(_) => Vec::new(),
            };
            if sized.is_empty() { vec![kind] } else { sized }
        })
        .filter(|kind| {
            let present = kind.clone().required().primitive_part();
            present.intersect(numbers) == Some(present) && present != numbers
        })
        .collect()
}

/// A shape of `present`, the types the body binds a head field's
/// variable to, when the field's declared types, `target`, read none of
/// them: the rule could conclude nothing the field holds. Numbers are
/// one stratum, keyed by value whatever type wrote them, so a number
/// field reads every number here and [`head_mismatch`] judges them
/// through the band. Every other type is a stratum of its own: a text
/// field reads no symbol and no entity. `None` when the body binds
/// nothing it knows (an empty set) or something the field reads.
fn disjoint(present: Primitive, target: Primitive) -> Option<ValueType> {
    let mut readable = target;
    if target.intersect(Primitive::NUMBERS).is_some() {
        readable = readable.union(Primitive::NUMBERS);
    }
    if present.is_empty() || present.intersect(readable).is_some() {
        return None;
    }
    present.iter().next()
}

/// [`analyze`] with a `reduce` clause: `(field, spec)` pairs in
/// head-field order, empty for a plain rule.
///
/// Beyond the plain-rule checks, the reduce clause adds:
///
/// 1. Every reduced field must be a head field (defense in depth —
///    the descriptor enforces this at construction).
/// 2. No body premise may mention a variable named as a reduced
///    field: the fold defines that field, so a body binding would be
///    a second definition ([`AnalysisError::ReducedFieldCollision`]).
/// 3. Each entry is constructed through the *checked*
///    [`ReduceEntry::try_new`] against the body-inferred type of its
///    input variable, so an incompatible aggregator/input pair is a
///    type error here, not a fold-time failure.
/// 4. Each entry's output type must unify (present parts meet) with
///    the head field's declared content type.
/// 5. Each entry's output type is recorded in the [`TypeEnv`] under
///    the field's name, so the *existing* required-head optionality
///    check fires when an identity-less fold (`min`/`max`/`avg`)
///    over an optional input feeds a required head field — no new
///    rule for that case.
pub fn analyze_with(
    conclusion: ConceptDescriptor,
    premises: Vec<Premise>,
    kind: RuleKind,
    reduce: Vec<(String, ReduceSpec)>,
) -> Result<AnalyzedRule, AnalysisError> {
    let analysis = analyze_head(conclusion, premises, kind, reduce, None)?;
    let negated = (kind == RuleKind::Deductive)
        .then(|| self_negation(&analysis.conclusion, &analysis.premises, None))
        .flatten();
    match negated {
        Some(error) => Err(error),
        None => Ok(analysis),
    }
}

/// One variable a head reads, with what the head declares of it: the
/// relation it is written into, its declared type, and whether the head
/// writes it only where the body binds it.
#[derive(Clone)]
struct HeadOperand {
    variable: String,
    the: The,
    declared: Option<Kind>,
    optional: bool,
    /// Whether it is a value the head writes, and no entity or key.
    value: bool,
}

/// The variables a head reads: a concept's `this` and fields, or each
/// write's entity, value and key. A write's layer is read where it is
/// bound and checked nowhere else, as a concept field's is.
fn head_operands(conclusion: &ConceptDescriptor, writes: Option<&Writes>) -> Vec<HeadOperand> {
    match writes {
        None => conclusion
            .with()
            .iter()
            .map(|(field, descriptor)| HeadOperand {
                variable: field.to_string(),
                the: descriptor.the().clone(),
                declared: descriptor.content_type().map(Kind::from),
                optional: descriptor.is_optional(),
                value: true,
            })
            .collect(),
        Some(writes) => writes
            .iter()
            .flat_map(|(_, write)| {
                let mut operands = Vec::new();
                if let Some(name) = write.value().name() {
                    operands.push(HeadOperand {
                        variable: name.to_string(),
                        the: write.the().clone(),
                        declared: write.attribute.content_type().map(Kind::from),
                        optional: write.optional,
                        value: true,
                    });
                }
                for term in [Some(&write.of), write.key.as_ref()].into_iter().flatten() {
                    if let Some(name) = term.name() {
                        operands.push(HeadOperand {
                            variable: name.to_string(),
                            the: write.the().clone(),
                            declared: None,
                            optional: false,
                            value: false,
                        });
                    }
                }
                operands
            })
            .collect(),
    }
}

/// The key of each entry of a collection a head writes: the operand it is,
/// what the head gives for it, and the collection. A concept's key is the
/// variable named as the operand, and a write says its own, whatever its
/// value is, a constant too. A retraction is a write like another: a match
/// with a key that names no cell writes nothing, its assertions included.
fn head_keys(
    conclusion: &ConceptDescriptor,
    writes: Option<&Writes>,
) -> Vec<(String, Term<Any>, The)> {
    match writes {
        None => conclusion
            .collections()
            .map(|(name, field)| {
                let key = The::key_operand(name);
                (key.clone(), Term::var(key), field.the().clone())
            })
            .collect(),
        Some(writes) => writes
            .iter()
            .filter_map(|(_, write)| {
                let name = write.value().name().unwrap_or(ConceptDescriptor::VALUE);
                let key = write.key.clone()?;
                Some((The::key_operand(name), key, write.the().clone()))
            })
            .collect(),
    }
}

/// The concept `conclusion` and `writes` conclude that one of `premises`
/// tests the absence of, if one does.
///
/// A *deductive* rule that negates its own conclusion is a negative
/// self-loop: it would derive a row exactly when it doesn't, and no
/// stratification can order it. This is the local, always detectable case;
/// negation over *other* derived concepts is a negative IDB edge, surfaced
/// per rule by [`AnalyzedRule::negated_concepts`] for the global
/// stratification pass to consume.
///
/// Asked of a rule its author wrote, who is refused. Not of one the engine
/// writes for itself while it reads: a head split from a rule of several
/// relations may negate the one it concludes where the rule as written
/// negates part of its conclusion, and the program analysis is what sets
/// that rule aside. An error here would fail the read instead.
///
/// An *inductive* rule is exempt: its `unless` reads the pre-transition
/// state while its head asserts into the next one, so "assert P unless P
/// exists" is the standard idempotence guard (Dedalus `P@next :- body, not
/// P@now`), stratified by the time step rather than paradoxical. Inductive
/// rules never join deductive resolution, so the head is base data to the
/// same-instant program and no global negative edge arises either.
pub(crate) fn self_negation(
    conclusion: &ConceptDescriptor,
    premises: &[Premise],
    writes: Option<&Writes>,
) -> Option<AnalysisError> {
    // A head of writes concludes each write's relation, and its concept is
    // the one its writes form: negating either is negating what the rule
    // concludes.
    let mut concluded: Vec<Entity> = vec![conclusion.this()];
    if let Some(writes) = writes {
        concluded.extend(
            writes
                .iter()
                .map(|(_, write)| ConceptDescriptor::of_attribute(&write.field()).this()),
        );
    }
    premises.iter().find_map(|premise| match premise {
        Premise::Unless(Negation(Proposition::Concept(query)))
            if concluded.contains(&query.predicate.this()) =>
        {
            Some(AnalysisError::SelfNegation {
                concept: query.predicate.this().to_string(),
            })
        }
        _ => None,
    })
}

/// [`analyze_with`] for a rule whose head is a set of writes, when
/// `writes` is given: the head's checks read each write's terms, not the
/// fields of `conclusion`, which is then only how the head is shown.
pub(crate) fn analyze_head(
    conclusion: ConceptDescriptor,
    premises: Vec<Premise>,
    kind: RuleKind,
    reduce: Vec<(String, ReduceSpec)>,
    writes: Option<&Writes>,
) -> Result<AnalyzedRule, AnalysisError> {
    #[cfg(test)]
    ANALYSES.with(|count| count.set(count.get() + 1));
    let mut operands = head_operands(&conclusion, writes);
    let several = match kind {
        RuleKind::Deductive => several_types(&premises, &operands),
        RuleKind::Inductive => BTreeSet::new(),
    };
    if !several.is_empty() {
        let typed = |operand: &HeadOperand| {
            operand.declared.is_some() && several.contains(&operand.variable)
        };
        // Each of them is checked beside the rest of the head, as it would
        // be without the others.
        for at in (0..operands.len()).filter(|at| typed(&operands[*at])) {
            let mut alone = operands.clone();
            for (other, operand) in alone.iter_mut().enumerate() {
                if other != at && typed(operand) {
                    operand.declared = None;
                }
            }
            analyze_operands(
                conclusion.clone(),
                premises.clone(),
                kind,
                reduce.clone(),
                writes,
                &alone,
            )?;
        }
        for operand in operands.iter_mut().filter(|operand| typed(operand)) {
            operand.declared = None;
        }
    }
    let analyzed = analyze_operands(conclusion, premises, kind, reduce, writes, &operands)?;
    Ok(AnalyzedRule {
        several: (!several.is_empty()).then(|| Box::new(several)),
        ..analyzed
    })
}

/// The variables among `operands`, a head's, that it writes into fields that
/// read a number differently: through more than one number type, or through
/// one and as the body holds it. Those an equality of `premises` ties count as
/// one.
fn several_types(premises: &[Premise], operands: &[HeadOperand]) -> BTreeSet<String> {
    let number = |operand: &HeadOperand| {
        operand.declared.as_ref().is_some_and(|declared| {
            Primitive::NUMBERS.includes(declared.clone().required().primitive_part())
        })
    };
    let values: Vec<&HeadOperand> = operands
        .iter()
        .filter(|operand| operand.value && (operand.declared.is_none() || number(operand)))
        .collect();
    let mut several = BTreeSet::new();
    if values
        .iter()
        .all(|operand| operand.declared == values[0].declared)
    {
        return several;
    }
    for (at, operand) in values.iter().enumerate() {
        let tied = TypeEnv::tied_names(premises, &operand.variable);
        for other in &values[at + 1..] {
            if operand.declared != other.declared && tied.contains(other.variable.as_str()) {
                several.insert(operand.variable.clone());
                several.insert(other.variable.clone());
            }
        }
    }
    several
}

/// [`analyze_head`] of a head whose fields read `operands`.
fn analyze_operands(
    conclusion: ConceptDescriptor,
    mut premises: Vec<Premise>,
    kind: RuleKind,
    reduce: Vec<(String, ReduceSpec)>,
    writes: Option<&Writes>,
    operands: &[HeadOperand],
) -> Result<AnalyzedRule, AnalysisError> {
    // No rule holds a formula or resolver the engine declares and another
    // crate supplies (`crate::supplied`). A built-in formula is on every
    // replica. One whose implementation comes from another crate is only
    // where that crate is linked, and what it does would become part of
    // what the stored rule means.
    //
    // Opening rules to them is this refusal removed, once what an
    // implementation does is versioned in what a replica stores, and a
    // replica holding no implementation judges such a rule when its rule
    // set is assembled (a `RuleError`, quarantined as every rule it cannot
    // compile is), not when a query asks it (an `EvaluationError`).
    if let Some(formula) = premises.iter().find_map(|premise| {
        let proposition = match premise {
            Premise::Assert(proposition) | Premise::Unless(Negation(proposition)) => proposition,
        };
        match proposition {
            Proposition::Formula(FormulaQuery::SyntaxRead(_)) => Some(READ),
            Proposition::Formula(FormulaQuery::SyntaxExpand(_)) => Some(EXPAND),
            Proposition::Resolver(resolver)
                if matches!(**resolver, ResolverQuery::SyntaxAnalyze(_)) =>
            {
                Some(ANALYZE)
            }
            Proposition::Resolver(resolver)
                if matches!(**resolver, ResolverQuery::SyntaxStored(_)) =>
            {
                Some(STORED)
            }
            _ => None,
        }
    }) {
        return Err(AnalysisError::SuppliedInRule {
            formula: formula.to_string(),
        });
    }
    let head: Vec<(String, Kind)> = operands
        .iter()
        .filter_map(|operand| {
            let declared = operand.declared.clone()?;
            let declared = if operand.optional {
                declared.optional()
            } else {
                declared
            };
            Some((operand.variable.clone(), declared))
        })
        .collect();
    // What a `max` or a `min` ranks by, the value itself in `(max ?y)`: a row
    // without it is not picked, so the head requires it as it does a value
    // it says.
    let ranked: Vec<String> = reduce
        .iter()
        .filter(|(_, spec)| matches!(spec.apply, Aggregator::Max | Aggregator::Min))
        .filter_map(|(_, spec)| spec.by.as_ref()?.name())
        .map(str::to_string)
        .collect();
    // Every variable the head concludes nothing without: a concept's entity
    // and each entry's key as much as its values.
    let required: Vec<String> = match writes {
        None => conclusion.required_operands().collect(),
        Some(_) => operands
            .iter()
            .filter(|operand| !operand.optional)
            .map(|operand| operand.variable.clone())
            .collect(),
    };
    let required: Vec<String> = ranked.into_iter().chain(required).collect();
    let requires = |name: &str| required.iter().any(|required| required == name);
    // What a rule deduces is what a read of the field reads, whatever number
    // type the body read it in. An effect writes a decimal the field's type
    // does not have as the number it is.
    let decimals = matches!(kind, RuleKind::Deductive);
    let mut types =
        TypeEnv::infer_requiring(&premises, &head, &requires, decimals).map_err(|err| {
            AnalysisError::Inference {
                reason: err.to_string(),
            }
        })?;

    // Premises can be written in any order. A producer may establish
    // a tighter bound for an intermediate after its consumer was seen.
    // Only positive premises establish bounds for other premises.
    let mut scales = BTreeMap::new();
    let declares = decimal::declares(&types);
    loop {
        let mut changed = false;
        let mut failure = None;
        for premise in &mut premises {
            if let Premise::Assert(Proposition::Formula(query)) = premise {
                match query.check_decimal(&types, declares, &head, &mut scales) {
                    Ok(tighter) => changed |= tighter,
                    Err(error) => failure = Some(error),
                }
            }
        }
        if !changed {
            if let Some(error) = failure {
                return Err(error);
            }
            break;
        }
    }
    for premise in &mut premises {
        if let Premise::Unless(Negation(Proposition::Formula(query))) = premise {
            query.check_decimal(&types, declares, &[], &mut scales.clone())?;
        }
    }
    let mut entries = Vec::with_capacity(reduce.len());
    for (field, spec) in reduce {
        if !conclusion.with().keys().any(|name| name == field) {
            return Err(AnalysisError::Reduce(Box::new(
                TypeError::ReducedFieldNotInHead { field },
            )));
        }
        // The body must not define the field the fold defines. The
        // TypeEnv has an entry for every variable a positive premise
        // mentions, which covers every body binding site.
        if types.get(&field).is_some() {
            return Err(AnalysisError::ReducedFieldCollision { field });
        }
        // The fold's input type: the body-inferred type of its input
        // variable. A constant input carries its own kind; an input
        // the body never binds falls back to "any present value" —
        // the grounding check after planning rejects it as unbound.
        let input_type = match spec.of.name() {
            Some(name) => types.get(name).cloned(),
            None => spec.of.kind(),
        }
        .unwrap_or_else(|| Kind::from(Primitive::ALL));
        let input_bound = spec
            .of
            .name()
            .and_then(|name| scales.get(name).copied())
            .map(Decimal::Places)
            .unwrap_or_else(|| bound(&input_type));
        let decimal_input = declaration(&input_type).is_some();
        let target = head
            .iter()
            .find(|(name, _)| name == &field)
            .map(|(_, kind)| kind);
        let destination = target.map(bound).unwrap_or(Decimal::Finite);
        let decimal_head = target.and_then(declaration).is_some();
        let fail = |reason: String| AnalysisError::Inference {
            reason: format!("decimal reduction {field}: {reason}"),
        };
        match spec.apply {
            Aggregator::Avg if decimal_input || decimal_head => {
                return Err(fail(
                    "use decimal-avg with explicit places and rounding".into(),
                ));
            }
            Aggregator::Sum if decimal_input || decimal_head => {
                Expression::Sum(input_bound)
                    .check(destination, None)
                    .map_err(|e| fail(e.to_string()))?;
            }
            Aggregator::DecimalAvg { places, .. } if matches!(destination,Decimal::Places(n) if places > n) =>
            {
                return Err(fail("rounded mean exceeds the destination scale".into()));
            }
            _ => {}
        }
        // What orders the inputs says which types the fold takes, so the
        // entry is whole before its type is asked.
        let mut entry = ReduceEntry::new(field.clone(), spec.apply, spec.of);
        entry.listed = spec.listed;
        entry.by = spec.by;
        entry.with = spec.with;
        entry.fits = spec.fits;
        let output = entry
            .output_type(&input_type)
            .map_err(|error| AnalysisError::Reduce(Box::new(error)))?;
        // The output's present shapes must inhabit the head field's
        // declared type. The raw output (optionality included) is
        // what enters the TypeEnv, so the required-head check below
        // still sees an identity-less fold's Nothing.
        if let Some((_, field_descriptor)) =
            conclusion.with().iter().find(|(name, _)| *name == field)
            && let Some(declared) = field_descriptor.content_type().map(Kind::from)
            && output.clone().required().intersect(&declared).is_none()
        {
            return Err(AnalysisError::Reduce(Box::new(TypeError::ReduceOutput {
                field,
                aggregator: entry.aggregator,
                output: Box::new(output),
                declared: Box::new(declared),
            })));
        }
        // An attribute concept's relation holds values, never
        // absences: a fold that may yield `Nothing` there derives no
        // row for that group, so the value enters as its present
        // shapes. Any other head keeps the raw output, so the
        // required-head check below still sees an identity-less
        // fold's Nothing.
        let derives_value = conclusion
            .attribute_field()
            .is_some_and(|(name, _)| name == field);
        types.insert(
            &field,
            if derives_value {
                output.required()
            } else {
                output
            },
        );
        entries.push(entry);
    }
    // Every head field reads what the body binds to its variable: a
    // number through the band (a natural is an integer and a float; an
    // integer that may be negative is not a natural, a float that may
    // have a fraction is not an integer), anything else as its own
    // type. A failing field names the premise that gave the variable
    // the shape it does not read.
    for operand in operands {
        let field = operand.variable.as_str();
        let Some(declared) = operand.declared.clone() else {
            continue;
        };
        // The body holds the number as it is stored, and the field reads it
        // through its type once the premises met in it.
        if declared.sized_view().is_none()
            && declared.number_reading().is_some()
            && types.concluded_as(field).is_some()
        {
            continue;
        }
        let Some(inferred) = types.get(field) else {
            continue;
        };
        if let Some((offending, reason)) = head_mismatch(field, &operand.the, &declared, inferred) {
            // Several premises may read the one value as several number
            // types, and it is of each of them: read as a natural and as a
            // float, it is a natural, whichever of the two the body's type
            // of it says.
            if read_as(&premises, field)
                .iter()
                .any(|read| head_mismatch(field, &operand.the, &declared, read).is_none())
            {
                continue;
            }
            let bound_by = types
                .narrowings()
                .iter()
                .find(|step| {
                    step.variable == *field
                        && step.to.primitive_part().contains(offending)
                        && !step
                            .from
                            .as_ref()
                            .is_some_and(|from| from.primitive_part().contains(offending))
                })
                .map(|step| step.premise.to_string());
            return Err(AnalysisError::HeadField {
                field: field.to_string(),
                declared: Box::new(declared),
                variable: field.to_string(),
                inferred: Box::new(inferred.clone()),
                reason,
                bound_by,
            });
        }
    }
    // An inductive head writes each field into the layer it names
    // (`in:`), which is an entity. A blank names none, and a variable
    // the body binds only to values none of which is an entity names
    // none either: refused here, rather than written into the primary
    // when the rule fires. A deductive head places nothing, so its
    // layer is not read here.
    if kind == RuleKind::Inductive {
        for (field, descriptor) in conclusion.with().iter() {
            let refused = match descriptor.descriptor().layer() {
                Some(Term::Variable { name: None, .. }) => Some((
                    "_".to_string(),
                    "is a blank, which names no layer".to_string(),
                )),
                Some(Term::Variable {
                    name: Some(name), ..
                }) => types
                    .get(name)
                    .filter(|inferred| !inferred.primitive_part().contains(ValueType::Entity))
                    .map(|inferred| {
                        (
                            format!("?{name}"),
                            format!("the body binds to {inferred}, never an entity"),
                        )
                    }),
                _ => None,
            };
            if let Some((layer, reason)) = refused {
                return Err(AnalysisError::HeadLayer {
                    field: field.to_string(),
                    layer,
                    reason,
                });
            }
        }
    }
    // A collection's key is text: the name half of the attribute each
    // entry is written under. A key the body binds to a value of no text
    // type names no entry, so the rule would conclude nothing; it is
    // refused here, where the type is known, rather than dropped at run
    // time.
    for (field, term, the) in head_keys(&conclusion, writes) {
        let Some(inferred) = (match term.name() {
            Some(name) => types.get(name).cloned(),
            None => term.kind(),
        }) else {
            continue;
        };
        let declared = Kind::from(ValueType::String);
        let present = inferred.clone().required().primitive_part();
        let Some(offending) = disjoint(present, declared.primitive_part()) else {
            continue;
        };
        let bound_by = types
            .narrowings()
            .iter()
            .find(|step| {
                Some(step.variable.as_str()) == term.name()
                    && step.to.primitive_part().contains(offending)
            })
            .map(|step| step.premise.to_string());
        return Err(AnalysisError::HeadField {
            variable: term.name().unwrap_or(&field).to_string(),
            field,
            declared: Box::new(declared),
            inferred: Box::new(inferred),
            reason: format!(
                "the key of {the} names the attribute an entry is written under, and a name is text; bind the key from text",
            ),
            bound_by,
        });
    }
    let types = Arc::new(types);

    // Required heads must not admit `Nothing`.
    let absent = |types: &TypeEnv| {
        required
            .iter()
            .find(|name| types.get(name).is_some_and(Kind::is_optional))
            .cloned()
    };
    if let Some(variable) = absent(&types) {
        return Err(AnalysisError::RequiredHeadFromOptional { variable });
    }
    // Asked again without what the head requires, where that decided
    // anything: what is then optional is what no premise holds.
    let unheld = types
        .relaxed()
        .then(|| TypeEnv::infer_for(&premises, &head).ok())
        .flatten()
        .and_then(|types| absent(&types))
        .map(String::into_boxed_str);

    // Each Coalesce constraint validates against a fresh unifier
    // context. Catches wire-format and raw-builder mismatches
    // where the typed builder isn't the construction path.
    for premise in &premises {
        let Premise::Assert(Proposition::Constraint(Constraint::Coalesce(coalesce))) = premise
        else {
            continue;
        };
        let mut ctx = Context::new();
        if let Err(err) = coalesce.validate(&mut ctx) {
            return Err(AnalysisError::CoalesceTypeMismatch {
                reason: err.to_string(),
            });
        }
    }

    // A left-join under `unless` is rejected: it always yields a row
    // for a bound entity (Present or the Absent fallback), so the
    // negation filters everything. Negate the scalar lookup ("the
    // entity has no such fact") or the concept instead.
    for premise in &premises {
        if let Premise::Unless(Negation(Proposition::OptionalAttribute(_))) = premise {
            return Err(AnalysisError::NegatedOptional);
        }
    }

    let graph = DependencyGraph::from_premises(&premises);
    Ok(AnalyzedRule {
        conclusion,
        premises,
        types,
        graph,
        reduce: entries,
        authored: None,
        canonical: None,
        writes: writes.map(|writes| Arc::new(writes.clone())),
        shaped: writes.is_none(),
        unheld,
        several: None,
    })
}

#[cfg(test)]
thread_local! {
    /// How many bodies this thread analyzed.
    static ANALYSES: Cell<usize> = const { Cell::new(0) };
}

/// How many bodies this thread analyzed.
#[cfg(test)]
pub(crate) fn analyses() -> usize {
    ANALYSES.with(Cell::get)
}

#[cfg(test)]
mod band;
#[cfg(test)]
mod entry_keys;

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::attribute::AttributeDescriptor;
    use crate::attribute::query::AttributeQuery;
    use crate::corpus::{Entity, Type as ValueType};
    use crate::formula::Formula;
    use crate::formula::string::Length;
    use crate::optional::OptionalAttributeQuery;
    use crate::premise::Negation;
    use crate::the;
    use crate::types::Any;
    use crate::{Cardinality, Parameters, Premise, Term};

    fn person_with_name() -> ConceptDescriptor {
        ConceptDescriptor::try_from(vec![(
            "name",
            AttributeDescriptor::new(
                the!("person/name"),
                "",
                Cardinality::One,
                Some(ValueType::String),
            ),
        )])
        .unwrap()
    }

    /// Analysis output carries the inferred type environment.
    #[dialog_common::test]
    fn it_analyzes_a_single_typed_premise() {
        let typed_name: Term<Any> = Term::<String>::var("name").into();
        let premises = vec![
            AttributeQuery::new(
                Term::from(the!("person/name")),
                Term::<Entity>::var("this"),
                typed_name,
                Term::var("cause"),
                Some(Cardinality::One),
            )
            .into(),
        ];
        let analyzed = analyze(person_with_name(), premises, RuleKind::Deductive).unwrap();

        assert_eq!(analyzed.premises.len(), 1);
        let name_kind = analyzed.type_of("name").expect("name has an inferred type");
        assert_eq!(name_kind.as_value_type(), Some(ValueType::String));
    }

    /// Two premises that share a variable `?entity`: one binds it
    /// (the entity slot is a free variable), and one needs it (the
    /// entity slot is the same variable, satisfied by the first
    /// premise binding it). The graph records the dependency edge.
    #[dialog_common::test]
    fn it_records_dependency_edge_between_premises() {
        let q1 = AttributeQuery::new(
            Term::from(the!("person/name")),
            Term::<Entity>::var("entity"),
            Term::<String>::var("name").into(),
            Term::var("cause"),
            Some(Cardinality::One),
        );
        let q2 = AttributeQuery::new(
            Term::from(the!("person/age")),
            Term::<Entity>::var("entity"),
            Term::<Any>::var("age"),
            Term::var("cause2"),
            Some(Cardinality::One),
        );
        let premises = vec![q1.into(), q2.into()];
        let analyzed = analyze(person_with_name(), premises, RuleKind::Deductive).unwrap();

        assert_eq!(analyzed.graph.len(), 2);

        // Each step's vars include `entity` (the schema groups
        // the/of/is/cause as one choice; with a constant `the`,
        // the group is satisfied, so all of them are binds).
        for vars in &analyzed.graph.usage {
            assert!(vars.binds.contains("entity"));
        }
    }

    /// A formula premise that needs `?text` and binds `?len`
    /// depends on an earlier attribute premise that binds `?text`.
    /// The dependency graph records an edge from the formula's
    /// `requires[]` to the attribute's index.
    #[dialog_common::test]
    fn it_records_formula_dependency_on_attribute() {
        // Premise 0: attribute query that binds ?text.
        let attr = AttributeQuery::new(
            Term::from(the!("note/body")),
            Term::<Entity>::var("this"),
            Term::<String>::var("text").into(),
            Term::var("cause"),
            Some(Cardinality::One),
        );

        // Premise 1: Length formula, needs ?text bound, binds ?len.
        let mut params = Parameters::new();
        params.insert("of".to_string(), Term::var("text"));
        params.insert("is".to_string(), Term::var("len"));
        let length = Length::apply(params).unwrap();

        let premises: Vec<Premise> = vec![attr.into(), Premise::from(length)];
        let analyzed = analyze(person_with_name(), premises, RuleKind::Deductive).unwrap();

        assert_eq!(analyzed.graph.len(), 2);

        // The formula step needs `text`; some other step binds it.
        // Concretely: the attribute step's index should appear in
        // the formula step's `requires` set.
        //
        // The planner orders attribute first (cost), so attribute
        // is step 0 and formula is step 1. The formula needs
        // ?text bound by step 0.
        let formula_idx = analyzed
            .premises
            .iter()
            .position(|p| matches!(p, Premise::Assert(Proposition::Formula(_))))
            .expect("formula step present");
        let attr_idx = analyzed
            .premises
            .iter()
            .position(|p| matches!(p, Premise::Assert(Proposition::Attribute(_))))
            .expect("attribute step present");

        assert!(
            analyzed.graph.requires[formula_idx].contains(&attr_idx),
            "formula step should depend on the attribute step that binds ?text"
        );
        assert!(
            analyzed.graph.usage[formula_idx].needs.contains("text"),
            "formula step should record ?text in its needs"
        );
        assert!(
            analyzed.graph.usage[attr_idx].binds.contains("text"),
            "attribute step should record ?text in its binds"
        );
    }

    /// Analysis rejects a conclusion variable whose inferred type
    /// admits `Nothing`: the rule could yield Absent in the head.
    #[dialog_common::test]
    fn it_rejects_required_head_bound_only_by_optional_premises() {
        let premises = vec![
            OptionalAttributeQuery::new(
                Term::from(the!("person/name")),
                Term::<Entity>::var("this"),
                Term::<String>::var("name").into(),
                Term::blank(),
                Some(Cardinality::One),
            )
            .into(),
        ];
        let err = analyze(person_with_name(), premises, RuleKind::Deductive).unwrap_err();
        match err {
            AnalysisError::RequiredHeadFromOptional { variable } => {
                assert_eq!(variable, "name");
            }
            other => panic!("expected RequiredHeadFromOptional, got {other:?}"),
        }
    }

    /// A left-join under `unless` is rejected at analysis: it always
    /// yields a row for a bound entity (Present or the Absent
    /// fallback), so negating it would filter every row.
    #[dialog_common::test]
    fn it_rejects_negated_optional() {
        let name_scan = AttributeQuery::new(
            Term::from(the!("person/name")),
            Term::<Entity>::var("this"),
            Term::<String>::var("name").into(),
            Term::var("cause"),
            Some(Cardinality::One),
        );
        let maybe = OptionalAttributeQuery::new(
            Term::from(the!("person/nickname")),
            Term::<Entity>::var("this"),
            Term::<String>::var("nickname").into(),
            Term::blank(),
            Some(Cardinality::One),
        );
        let premises = vec![
            name_scan.into(),
            Premise::Unless(Negation(Proposition::OptionalAttribute(Box::new(maybe)))),
        ];

        let err = analyze(person_with_name(), premises, RuleKind::Deductive).unwrap_err();
        assert!(
            matches!(err, AnalysisError::NegatedOptional),
            "negating a maybe premise is vacuously false, got {err:?}"
        );
    }
}
