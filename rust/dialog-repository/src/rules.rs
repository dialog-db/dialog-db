//! Layered deductive-rule resolution.
//!
//! A query reads from a stack of layers — each branch in scope, its
//! session overlay, and the per-query overlay. Just as facts are unioned across
//! layers (see [`layer`](crate::layer)), *rules* are too.
//!
//! Rules are found by attribute, not by concept. For each attribute a
//! queried concept selects, each layer reports the deductive rules it
//! holds deriving that attribute, and each such rule is re-headed onto
//! the attribute, every head of one rule sharing a single evaluation of
//! its body. A rule written against one concept is therefore seen by
//! every concept selecting any attribute it derives, a plain
//! one-attribute read included. Of those heads a read keeps the ones
//! whose type its own type reads (`DeductiveRule::concludes_for`, read
//! from each rule's own head, every number type reading every other):
//! two rules concluding one relation under two types answer two
//! attributes, and a read declaring no type sees both, as it sees
//! stored facts of every type. The `derives` index stays keyed by the
//! relation alone. The union of those heads, plus the
//! implicit read of each attribute's stored facts, is what the query
//! engine plans.
//!
//! # Storage shape (`dialog.rule/*`)
//!
//! A deductive rule is stored as facts:
//! - `dialog.rule/derives` `of` rule-entity `is` `on:<domain>/<name>`, one
//!   claim per attribute the rule's conclusion carries: the index a layer
//!   looks rules up by.
//! - `dialog.rule/conclusion` `of` rule-entity `is` the concept entity the
//!   rule was written against. It is kept for tooling; resolution does
//!   not read it, and a rule installed without the `derives` index is
//!   inert until [`Branch::migrate`](crate::Branch::migrate).
//! - `dialog.rule/reads` `of` rule-entity `is` `on:<domain>/<name>`, one
//!   claim per attribute the rule's body names: the reverse index
//!   commit-time dispatch closes its trigger footprint over.
//! - `dialog.rule/source` `of` rule-entity `is` the canonical dag-cbor
//!   `DeductiveRuleDescriptor` (a `Value::Bytes`) — the body, hydrated
//!   via `DeductiveRule::decode`. (Bytes, not Record: `Value::Record`
//!   isn't yet supported end-to-end through the index; the bytes are
//!   opaque to the query layer either way.)
//!
//! A rule about syntax is stored under the same attributes, its
//! `dialog.rule/source` a composite, the definition itself, under an entity
//! `deduce:<version>:<reference>`, with `dialog.rule/operator` `is`
//! `operator:<name>` for each operator it reads forms of
//! (`dialog_query::definition::syntax`). No query runs one: a compile reads
//! them ([`syntax`]).
//!
//! These names are a dialog-repository convention (like
//! `dialog.session/*`).
//!
//! # Two layers, two caches
//!
//! - A **durable** layer reads a branch's committed tree. Its rule
//!   discovery (the `derives` lookup) is cacheable by branch head —
//!   the committed rule set for a concept only changes when the head
//!   moves. Hydrated bodies are cached by content-addressed rule entity.
//! - A **transient** layer reads an overlay: a line's session overlay,
//!   the per-query overlay, or a transaction's staged writes. Overlay
//!   rules (`tx.assert(rule)` / `.with(rule)`, uncommitted — the head
//!   has NOT moved) are never head-cached: a rule set assembled over
//!   them is keyed by the rule facts each layer holds (see [`RuleKey`]),
//!   which is what makes the "overlay rule masked by a head-keyed cache"
//!   bug structurally impossible.

pub(crate) mod error;
pub(crate) mod graph;
pub(crate) mod layer_names;
pub(crate) mod source;
pub(crate) mod syntax;

use crate::report::Entry;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::hash::{Hash, Hasher};
#[cfg(any(test, feature = "helpers"))]
use std::mem;
use std::ops::RangeInclusive;
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use dialog_corpus::history::REVISION_ATTRIBUTE;
use dialog_corpus::selector::Constrained;
use dialog_corpus::tree::selector_range;
use dialog_corpus::{Entity, Fact, Key, Relation, Selector, Statement, Update, Value};
use dialog_query::attribute::The;
use dialog_query::concept::descriptor::ConceptDescriptor;
use dialog_query::concept::query::{ConceptRules, Exact, Installed, PlanCache};
use dialog_query::definition::syntax::SyntaxRule;
use dialog_query::formula::revision::{RevisionParentQuery, RevisionQuery, RevisionSlotQuery};
use dialog_query::rule::statement::{Reach, derives_entities};
use dialog_query::selection::Standing;
use dialog_query::session::Quarantine;
use dialog_query::type_system::Type as Kind;
use dialog_query::types::Any;
use dialog_query::{
    AttributeQuery, Cardinality, ConceptQuery, DeductiveRule, Descriptor, FormulaQuery,
    InductiveRule, Parameters, Premise, Proposition, Term, the,
};
use dialog_search_tree::{CACHE_CAPACITY, Cache, KeyRanges, Manifest};
use parking_lot::{Mutex, RwLock};

use crate::EphemeralRevision;
use crate::{Revision, schema};
use dialog_common::{Blake3Hash, ConditionalSend, ConditionalSync};
use graph::{RuleEdit, RuleGraph, RulesAt};

// The `dialog.rule/*` vocabulary and the Statement lowerings that
// install/uninstall a rule by plain assertion/retraction live with the
// rule types themselves; this module re-uses them for its selectors,
// caches, and dispatch probing.
use dialog_query::rule::source::names_attr;
pub(crate) use dialog_query::rule::statement::{
    conclusion_attr, derives_attr, dormant_attr, error_attr, head_entities, invalid_attr, on_attr,
    operator_attr, quarantined_attr, reads_attr, source_attr, warning_attr,
};

/// What every `dialog.rule/*` attribute starts with.
pub(crate) const RULE_FACTS: &str = "dialog.rule/";

/// Whether facts of `the` are rule facts: every `dialog.rule/*` attribute
/// and the `dialog.concept/transient` marker. Rule resolution reads
/// nothing else, so a layer's rule facts name every rule set assembled
/// over it (see [`RuleKey`]), and a write of no rule fact leaves them as
/// they were.
pub(crate) fn is_rule_attribute(the: &Relation) -> bool {
    let name = the.as_str();
    name.starts_with(RULE_FACTS) || name == "dialog.concept/transient"
}

/// Whether a write of `the` into a durable layer is noted beside the layer's
/// pointer (`dialog.branch/rules`): a rule fact, or the names a rule was
/// written with, which a report of the rule says. A live query learns from
/// the note whether it has to look at the layer's rules, so what decides a
/// read and is of another attribute has to say so
/// ([`Demand::record_rules`](crate::Demand::record_rules)).
pub(crate) fn is_noted_attribute(the: &Relation) -> bool {
    is_rule_attribute(the) || *the == names_attr()
}

/// The `dialog.concept/transient` marker attribute. A concept carrying it
/// is a *command*: facts of it dispatched into a transaction (and heads
/// of rules concluding it) live for one induction round and are never
/// committed.
pub(crate) fn transient_attr() -> Relation {
    the!("dialog.concept/transient").into()
}

/// [`Statement`] wrapper declaring a concept transient: facts of it are
/// commands, dispatched rather than asserted, living for one induction
/// round and never committed. The marker is a branch-level fact — it is
/// deliberately not part of the concept's content address, so the same
/// descriptor is durable on one branch and transient on another.
pub struct Transient(pub Entity);

impl Statement for Transient {
    fn assert(self, update: &mut impl Update) {
        update.record(
            transient_attr(),
            self.0,
            Value::Boolean(true),
            dialog_corpus::Cardinality::Many,
        );
    }

    fn retract(self, update: &mut impl Update) {
        update.unrecord(transient_attr(), self.0, Value::Boolean(true));
    }
}

/// Selector for `dialog.rule/derives is = <on:attribute>` — finds the rule
/// entities deriving an attribute, whatever concept they were written
/// against.
pub(crate) fn derives_selector(on: &Entity) -> Selector<Constrained> {
    Selector::new()
        .the(derives_attr())
        .is(Value::Entity(on.clone()))
}

/// The head-index entities of an attribute concept: one per relation
/// it reads, several for a ranked chain. Empty for a concept that is
/// not an attribute concept.
pub(crate) fn derives_keys(attribute: &ConceptDescriptor) -> Vec<Entity> {
    if attribute.attribute_field().is_none() {
        return Vec::new();
    }
    head_entities(attribute).into_iter().collect()
}

/// Selector for `dialog.rule/source of = <rule>` — fetches a rule's body.
pub(crate) fn source_selector(rule: &Entity) -> Selector<Constrained> {
    Selector::new().the(source_attr()).of(rule.clone())
}

/// [`source_selector`] for a read of a tree, which finds the body in the
/// index by attribute. There every body lies in one region, the one a cold
/// lookup asks for ahead (`the = dialog.rule/source`). An exact entity
/// would be read from the index by entity, a block nobody asked for, and a
/// cold read would wait for it once more.
///
/// It can give a fact of an entity whose name goes on from the rule's, which
/// a peer may have written: a reader takes those `of` the rule alone
/// ([`sources_of`]).
pub(crate) fn stored_source_selector(rule: &Entity) -> Selector<Constrained> {
    Selector::new()
        .the(source_attr())
        .of_starting_with(rule.to_string())
}

/// The facts of `rule` among those [`stored_source_selector`] read.
pub(crate) fn sources_of(rule: &Entity, mut facts: Vec<Fact>) -> Vec<Fact> {
    facts.retain(|fact| fact.of == *rule);
    facts
}

/// Extract the rule entities from a batch of `dialog.rule/conclusion`
/// facts — each fact's `of` is a rule entity.
pub(crate) fn rule_entities(conclusion_claims: Vec<Fact>) -> Vec<Entity> {
    conclusion_claims.into_iter().map(|a| a.of).collect()
}

/// Every body of a `dialog.rule/source` fact batch. An entity may hold
/// more than one: a peer writes what it likes there, and an earlier
/// release stored some rules in two formats. Which of them is the
/// entity's rule is told by [`own_body`], never by which comes first.
pub(crate) fn source_bodies(source_claims: Vec<Fact>) -> Vec<Value> {
    let bodies = source_claims.into_iter().map(|fact| fact.is);
    bodies.filter(is_body).collect()
}

/// Whether `value` can be what a rule is stored as: a definition, or the
/// bytes a release before this one stored. Any other value under
/// `dialog.rule/source` says nothing of a rule.
pub(crate) fn is_body(value: &Value) -> bool {
    matches!(value, Value::Composite(_) | Value::Bytes(_))
}

/// What the entity holding `bodies` is, each judged by `judged`: the rule
/// of the body that hashes to the entity, whatever stands beside it. Of
/// two bodies of one rule the smallest by its bytes is read, so every
/// replica reads the same. With no rule among them it is why, said of the
/// body nearest to being the entity's
/// ([`RuleError::nearness`](error::RuleError::nearness)), the smallest of
/// two as near. `None` where there is no body.
///
/// Judges each of them: a read asks [`RuleCache::own`], which remembers.
pub(crate) fn own_body(
    mut bodies: Vec<Value>,
    judged: impl FnMut(&Value) -> Judged,
) -> Option<Judged> {
    in_order(&mut bodies);
    deciding(&bodies, judged).map(|(_, judged)| judged)
}

/// Puts `bodies` in the order of their bytes, in which every replica reads them.
fn in_order(bodies: &mut [Value]) {
    if bodies.len() > 1 {
        bodies.sort_by_cached_key(Value::to_bytes);
    }
}

/// What a body is: a rule, or why it is none.
pub(crate) type Judged = Result<error::Hydrated, error::RuleError>;

/// Which of `bodies`, sorted, says what the entity holding them is, and
/// what it says ([`own_body`]).
fn deciding(bodies: &[Value], mut judged: impl FnMut(&Value) -> Judged) -> Option<(usize, Judged)> {
    let mut refused: Option<(usize, error::RuleError)> = None;
    for (at, body) in bodies.iter().enumerate() {
        match judged(body) {
            Ok(rule) => return Some((at, Ok(rule))),
            Err(error) => {
                if refused
                    .as_ref()
                    .is_none_or(|(_, held)| error.nearness() > held.nearness())
                {
                    refused = Some((at, error));
                }
            }
        }
    }
    refused.map(|(at, error)| (at, Err(error)))
}

/// The built-in rules concluding `concept`, if it is one of the
/// derived version-control concepts (empty otherwise).
///
/// [`schema::Revision`] and [`schema::RevisionParent`] have no stored
/// facts: a revision describes itself with one signed
/// `dialog.db/revision` record, and these rules project its fields at
/// query time through the `dialog/revision` formulas — which refuse
/// records that don't verify, so forged attribution never surfaces in
/// a query result.
///
/// [`schema::RevisionAncestor`] is the transitive closure of
/// [`schema::RevisionParent`] — the classic recursive pair (a parent
/// is an ancestor; a parent's ancestor is an ancestor), evaluated by
/// the engine's semi-naive fixpoint. Reaching through the parent
/// *concept* rather than re-scanning records keeps the trust boundary
/// in one place: every edge the closure walks was signature-verified
/// by the projection rule.
pub(crate) fn builtin(concept: &Entity) -> Vec<DeductiveRule> {
    static REVISION: OnceLock<DeductiveRule> = OnceLock::new();
    static PARENT: OnceLock<DeductiveRule> = OnceLock::new();
    static ANCESTOR: OnceLock<Vec<DeductiveRule>> = OnceLock::new();

    let revision = <schema::Revision as Descriptor<ConceptDescriptor>>::descriptor();
    if *concept == revision.this() {
        return vec![
            REVISION
                .get_or_init(|| {
                    projection_rule(
                        revision.clone(),
                        RevisionQuery {
                            of: Term::var("record"),
                            this: Term::var("this"),
                            branch: Term::var("branch"),
                            issuer: Term::var("issuer"),
                            authority: Term::var("authority"),
                            edition: Term::var("edition"),
                        }
                        .into(),
                    )
                })
                .clone(),
        ];
    }

    let parent = <schema::RevisionParent as Descriptor<ConceptDescriptor>>::descriptor();
    if *concept == parent.this() {
        return vec![
            PARENT
                .get_or_init(|| {
                    projection_rule(
                        parent.clone(),
                        RevisionParentQuery {
                            of: Term::var("record"),
                            this: Term::var("this"),
                            parent: Term::var("parent"),
                        }
                        .into(),
                    )
                })
                .clone(),
        ];
    }

    let ancestor = <schema::RevisionAncestor as Descriptor<ConceptDescriptor>>::descriptor();
    if *concept == ancestor.this() {
        return ANCESTOR
            .get_or_init(|| ancestor_rules(ancestor.clone(), parent.clone()))
            .clone();
    }

    let pull = <schema::PullUpstream as Descriptor<ConceptDescriptor>>::descriptor();
    if *concept == pull.this() {
        static PULL: OnceLock<DeductiveRule> = OnceLock::new();
        return vec![
            PULL.get_or_init(|| {
                upstream_rule(
                    pull.clone(),
                    <schema::BranchPull as Descriptor<ConceptDescriptor>>::descriptor().clone(),
                    "pull",
                )
            })
            .clone(),
        ];
    }

    let push = <schema::PushUpstream as Descriptor<ConceptDescriptor>>::descriptor();
    if *concept == push.this() {
        static PUSH: OnceLock<DeductiveRule> = OnceLock::new();
        return vec![
            PUSH.get_or_init(|| {
                upstream_rule(
                    push.clone(),
                    <schema::BranchPush as Descriptor<ConceptDescriptor>>::descriptor().clone(),
                    "push",
                )
            })
            .clone(),
        ];
    }

    Vec::new()
}

/// Every built-in rule, for indexing by head attribute.
pub(crate) fn builtin_rules() -> &'static [DeductiveRule] {
    static ALL: OnceLock<Vec<DeductiveRule>> = OnceLock::new();
    ALL.get_or_init(|| {
        [
            <schema::Revision as Descriptor<ConceptDescriptor>>::descriptor().this(),
            <schema::RevisionParent as Descriptor<ConceptDescriptor>>::descriptor().this(),
            <schema::RevisionAncestor as Descriptor<ConceptDescriptor>>::descriptor().this(),
            <schema::PullUpstream as Descriptor<ConceptDescriptor>>::descriptor().this(),
            <schema::PushUpstream as Descriptor<ConceptDescriptor>>::descriptor().this(),
        ]
        .iter()
        .flat_map(builtin)
        .collect()
    })
}

/// The names of the `derives` keys a built-in rule is filed under,
/// whatever the layers hold.
pub(crate) fn builtin_derived() -> &'static HashSet<String> {
    static RELATIONS: OnceLock<HashSet<String>> = OnceLock::new();
    RELATIONS.get_or_init(|| {
        builtin_rules()
            .iter()
            .flat_map(derives_entities)
            .filter_map(|on| derived_relation(&on).map(str::to_string))
            .collect()
    })
}

/// The name a `derives` key holds after its `on:`: a relation's, or a
/// keyed collection's half of its domain (`l/_symbol`).
pub(crate) fn derived_relation(on: &Entity) -> Option<&str> {
    on.as_str().strip_prefix("on:")
}

/// The heads by which the built-in rules derive the relation whose
/// trigger key is `on`: how a query over one attribute of a built-in
/// concept sees the built-in derivation. They are every one, whatever
/// type each concludes: which of them a read under a type takes is
/// [`DeductiveRule::concludes_for`]'s to say, as it is of the rules a
/// layer holds.
pub(crate) fn builtin_deriving(on: &Entity) -> &'static [DeductiveRule] {
    static HEADS: OnceLock<HashMap<Entity, Vec<DeductiveRule>>> = OnceLock::new();
    HEADS
        .get_or_init(|| {
            let mut heads: HashMap<Entity, Vec<DeductiveRule>> = HashMap::new();
            for rule in builtin_rules() {
                for head in rule.heads().expect("built-in rules split per attribute") {
                    for on in derives_keys(&ConceptDescriptor::of_attribute(&head.field)) {
                        heads.entry(on).or_default().push(head.rule.clone());
                    }
                }
            }
            heads
        })
        .get(on)
        .map(Vec::as_slice)
        .unwrap_or_default()
}

/// The rule resolving a branch's pull or push relation to where the
/// tracked branch lives:
///
/// ```text
/// upstream(this, upstream, name, subject, peer) :-
///     relation(this, upstream),
///     branch(upstream, name, replica),
///     replica(replica, subject, peer).
/// ```
///
/// `relation` is [`schema::BranchPull`] or [`schema::BranchPush`], and
/// `field` the name of its tracked-branch field.
fn upstream_rule(
    conclusion: ConceptDescriptor,
    relation: ConceptDescriptor,
    field: &str,
) -> DeductiveRule {
    fn premise(predicate: ConceptDescriptor, terms: &[(&str, &str)]) -> Premise {
        let mut parameters = Parameters::new();
        for (field, var) in terms {
            parameters.insert((*field).to_string(), Term::<Any>::var(*var));
        }
        Premise::Assert(Proposition::Concept(ConceptQuery {
            terms: parameters,
            predicate,
        }))
    }

    DeductiveRule::new(
        conclusion,
        vec![
            premise(relation, &[("this", "this"), (field, "upstream")]),
            premise(
                <schema::Branch as Descriptor<ConceptDescriptor>>::descriptor().clone(),
                &[
                    ("this", "upstream"),
                    ("name", "name"),
                    ("replica", "replica"),
                ],
            ),
            premise(
                <schema::Replica as Descriptor<ConceptDescriptor>>::descriptor().clone(),
                &[
                    ("this", "replica"),
                    ("subject", "subject"),
                    ("peer", "peer"),
                ],
            ),
        ],
    )
    .expect("the upstream rule compiles")
}

/// The recursive pair concluding [`schema::RevisionAncestor`]:
///
/// ```text
/// ancestor(this, a) :- parent(this, a).
/// ancestor(this, a) :- parent(this, p), ancestor(p, a).
/// ```
fn ancestor_rules(conclusion: ConceptDescriptor, parent: ConceptDescriptor) -> Vec<DeductiveRule> {
    fn edge(parent: &ConceptDescriptor, this: &str, parent_var: &str) -> Premise {
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::<Any>::var(this));
        terms.insert("parent".to_string(), Term::<Any>::var(parent_var));
        Premise::Assert(Proposition::Concept(ConceptQuery {
            terms,
            predicate: parent.clone(),
        }))
    }

    let base = DeductiveRule::new(conclusion.clone(), vec![edge(&parent, "this", "ancestor")])
        .expect("the ancestor base rule compiles");

    let mut step_terms = Parameters::new();
    step_terms.insert("this".to_string(), Term::<Any>::var("p"));
    step_terms.insert("ancestor".to_string(), Term::<Any>::var("ancestor"));
    let step = DeductiveRule::new(
        conclusion.clone(),
        vec![
            edge(&parent, "this", "p"),
            Premise::Assert(Proposition::Concept(ConceptQuery {
                terms: step_terms,
                predicate: conclusion,
            })),
        ],
    )
    .expect("the ancestor step rule compiles");

    vec![base, step]
}

/// Assemble a record-projection rule: scan a `dialog.db/revision` fact
/// into `?record`, then apply `formula` to project its fields.
///
/// The formula derives `?this` from the record's own contents, and
/// `dialog/revision-slot` gives the entities that revision's record may
/// be stored at (`revision:…`, and the `did:key:…` an older release
/// wrote it under). The scan reads at one of those, so a record replayed
/// at another entity joins nothing, and a record an older release wrote
/// projects under the revision's current name. Asked of one revision,
/// the rule is the two lookups; asked of none, it is one scan of the
/// attribute.
fn projection_rule(conclusion: ConceptDescriptor, formula: FormulaQuery) -> DeductiveRule {
    let slot: FormulaQuery = RevisionSlotQuery {
        of: Term::var("this"),
        is: Term::var("at"),
    }
    .into();
    let scan: Premise = AttributeQuery::new(
        Term::Constant(Value::Symbol(
            REVISION_ATTRIBUTE
                .parse()
                .expect("the revision attribute is valid"),
        )),
        Term::var("at"),
        Term::<Any>::typed_var("record", Kind::from(dialog_query::Type::Record)),
        Term::blank(),
        Some(Cardinality::One),
    )
    // The revision a layer's pointer names is written by the engine and
    // deduced by no rule: read as written, it asks for no rules.
    .with_deduced(Term::from(false))
    .into();

    DeductiveRule::unstored(conclusion, vec![slot.into(), scan, formula.into()])
        .expect("the revision projection rule compiles")
}

/// Per-branch caches for durable rule discovery + hydration.
///
/// Held on a [`Branch`](crate::Branch), shared (`Arc`) so the work one
/// query does benefits the next.
#[derive(Debug, Default)]
pub struct RuleCache {
    inner: RwLock<RuleCacheInner>,
    /// What this cache shares with every other branch's in the
    /// environment.
    content: Arc<RuleContent>,
    /// How many times the rules set aside over cycles the analysis
    /// missed (`learned`) have changed, under any key: moved only under
    /// the write lock, with the change, and read without a lock by a read
    /// about to begin (see [`learned_epoch`](Self::learned_epoch)).
    learned_epoch: AtomicU64,
    /// Whether a read here asked for every rule's body ahead, in the index
    /// by attribute (see [`bodies_of`](Self::bodies_of)).
    bodies_ahead: AtomicBool,
    /// The rules that work out what the rules read here gather, by the
    /// relation each concludes ([`DeductiveRule::steps`]). The relation is
    /// named by what the step says, so one is what every rule reading it
    /// gathers, and it is kept as long as the rule sets reading it are.
    steps: RwLock<HashMap<String, DeductiveRule>>,
    /// How many assembled rule sets were served, so a test can tell a
    /// reuse from a rebuild.
    #[cfg(test)]
    reused: AtomicUsize,
    /// How many rule sets were assembled and recorded, so a test can
    /// tell a read that asked for rules from one that asked for none.
    #[cfg(test)]
    assembled: AtomicUsize,
    /// How many `derives` keys were looked up and recorded.
    #[cfg(test)]
    looked_up: AtomicUsize,
    /// How many commits of rules the rule graph cleared, so a test can
    /// tell one from a commit whose program was looked at.
    #[cfg(test)]
    pub(crate) cleared: AtomicUsize,
    /// Whether a test turned off the comparisons with every rule held, of
    /// what a commit is judged by and of what is said of one rule, which
    /// read them all: only one counting what a commit or a read does.
    #[cfg(test)]
    pub(crate) uncompared: AtomicBool,
    /// Whether a test has a typed read of a relation evaluate every rule
    /// concluding the relation, whatever type each concludes it under.
    #[cfg(test)]
    pub(crate) untyped: AtomicBool,
    /// The rules whose heads a test has a read fail to make, as no rule that
    /// compiles is known to.
    #[cfg(test)]
    pub(crate) headless: Mutex<BTreeSet<Entity>>,
    /// The relations reads selected facts of, by name, so a test can tell
    /// which rules a read evaluated by what their bodies read.
    #[cfg(test)]
    pub(crate) selected: Mutex<HashSet<String>>,
    /// How many reads of a stored rule's bodies or maps were made to say
    /// a refusal in written names, so a test can tell what a report costs.
    #[cfg(test)]
    pub(crate) names_read: AtomicUsize,
    /// How many times a head's revocations were scanned from its tree,
    /// so a test can tell a scan from a set carried or served.
    #[cfg(test)]
    revocation_scans: AtomicUsize,
}

/// The committed trigger footprint at a branch head: every `on:`
/// entity present in `dialog.rule/on` (inductive triggers) and
/// `dialog.rule/reads` (deductive support edges). The O(1) gate commit-time
/// dispatch intersects touched attributes against before any probe.
#[derive(Debug, Default, Clone)]
pub(crate) struct TriggerFootprint {
    /// `on:` entities some inductive rule watches.
    pub(crate) on: BTreeSet<Entity>,
    /// `on:` entities some deductive rule's body reads.
    pub(crate) reads: BTreeSet<Entity>,
}

/// A tree root, or `None` for a line with no tree yet.
type Root = Option<[u8; 32]>;

/// The rules as they stood before what arrived, in a read of the state
/// before it: the ones that arrived, and when the others were installed.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Earlier {
    /// The rules read as if they were not stored, each with the layer it
    /// is stored in.
    pub(crate) without: Vec<(Entity, Entity)>,
    /// The install of each rule whose index row left or was dated anew:
    /// the layer, the rule, the `on:` entity it was indexed at, and the
    /// standing it had there. Rules are set aside by their installs, so a
    /// rule put back with none would be the newest, and another set aside
    /// than was.
    pub(crate) dated: Vec<(Entity, Entity, Entity, Standing)>,
}

impl Earlier {
    /// Whether `rule`, stored in `layer`, had not arrived.
    pub(crate) fn lacks(&self, layer: &Entity, rule: &Entity) -> bool {
        self.without
            .iter()
            .any(|(holds, out)| holds == layer && out == rule)
    }

    /// When `rule`, indexed at `key` of `layer`, was installed, where that
    /// is not what the layer says now.
    pub(crate) fn installed(
        &self,
        layer: &Entity,
        rule: &Entity,
        key: &Entity,
    ) -> Option<Installed> {
        self.dated
            .iter()
            .find(|(holds, of, at, _)| holds == layer && of == rule && at == key)
            .map(|(.., standing)| Installed::Committed(standing.clone()))
    }
}

/// What a read of the state before a pull reads otherwise; `None` in every
/// other read.
pub(crate) type Before = Option<Arc<Earlier>>;

/// The rule facts of the layers a rule set was assembled over: what the
/// set is a function of, so a later read whose layers hold the same rule
/// facts is served it.
///
/// A line is named by its rules root: the root of the newest tree whose
/// commit changed a rule fact, carried across the commits since (see
/// [`RuleCache::rules_root`]). An overlay or staged layer is named by
/// the hash of the rule facts it holds and hides, and is left out when
/// it holds none, so a query with a session overlay of plain facts, or a
/// transaction that staged none, shares the branch query's entries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RuleKey {
    /// Each line's rules root.
    pub(crate) lines: Vec<Root>,
    /// Each overlay (the lines' session overlays, then the query's own)
    /// that holds rule facts, by its position and their hash.
    pub(crate) overlays: Vec<(usize, Blake3Hash)>,
    /// Each staged layer that holds rule facts, likewise.
    pub(crate) staged: Vec<(usize, Blake3Hash)>,
    /// The `derives` key read as if these of its rules were its only ones,
    /// for a read that asks which of them raises. Shared, as a key is made,
    /// compared and dropped for every read and nearly none holds one.
    pub(crate) only: Option<Arc<(Entity, Vec<Entity>)>>,
    /// The rules of the lines read as they stood before what arrived.
    pub(crate) earlier: Before,
}

impl RuleKey {
    /// Whether the overlays and staged writes hold the rule facts those of
    /// `other` do. The lines may hold others.
    fn lays_what(&self, other: &Self) -> bool {
        self.overlays == other.overlays
            && self.staged == other.staged
            && self.earlier == other.earlier
    }
}

/// All that a query of lines alone reads: their rules, the root of each
/// line's tree, and what each overlay holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct FactsKey {
    pub(crate) rules: RuleKey,
    pub(crate) lines: Vec<Root>,
    pub(crate) overlays: Vec<EphemeralRevision>,
}

/// The rules a recursion is evaluated without, kept.
#[derive(Debug)]
pub(crate) struct Kept {
    pub(crate) rules: Vec<Quarantine>,
    /// The relations whose facts alone decide it, where some rule is left
    /// out and they can be named.
    pub(crate) reads: Option<BTreeSet<Relation>>,
    /// Whether the query it was found by laid nothing over the branch that
    /// `reads` names: then it is the branch's, for any such query.
    pub(crate) plain: bool,
}

/// What was found of each recursion over one set of facts.
#[derive(Debug)]
struct Settled {
    facts: FactsKey,
    /// The number that names `facts` while this is held.
    over: u64,
    /// By the concepts of each recursion.
    verdicts: BTreeMap<Vec<Entity>, Arc<Kept>>,
}

/// What a cache holds of one recursion ([`RuleCache::settled`]).
pub(crate) struct SettledHere {
    /// The number that names the facts asked about.
    pub(crate) over: u64,
    /// What was found over them.
    pub(crate) kept: Option<Arc<Kept>>,
    /// Where nothing was, what was last found over others, with those.
    pub(crate) before: Option<(FactsKey, Arc<Kept>)>,
}

/// The rules each recursion is evaluated without, by its concepts.
type Verdicts = BTreeMap<Vec<Entity>, Vec<Quarantine>>;

/// How many heads a rule cache holds the trigger footprint of
/// ([`RuleCacheInner::footprints`]): a primary and the durable layers of
/// a stack, each at the head a commit builds on and the one it mints.
const FOOTPRINTS: usize = 8;

/// How many rule graphs a cache holds of its line, and how many of the
/// layers in memory over it ([`RuleCacheInner::graphs`]): the one a commit
/// builds on and the one it mints. A line's holds the rules commits through
/// this handle reached and the names they asked about, about 1 KB a rule,
/// so what a cache keeps is bounded by twice those, whatever the line
/// holds; the two share all but the latest edits, unless a commit wrote
/// more than a graph carries beside its base.
const GRAPHS: usize = 2;

#[derive(Debug, Default)]
struct RuleCacheInner {
    /// Which rule entities derive an attribute, each with the standing
    /// of the commit it is installed since. Keyed by the attribute's `on:`
    /// entity and tagged with the rules root it was scanned at (see
    /// [`RuleCache::rules_root`]), so a commit that changes no rule fact
    /// re-scans nothing, and a pull or a merge does.
    derived: HashMap<Entity, (Root, Vec<(Entity, Installed)>)>,
    /// The committed trigger footprints, each as of the head it was
    /// scanned at, the latest last: at most [`FOOTPRINTS`]. A stack's
    /// primary and its durable layers share this cache and each line has
    /// a head of its own, so one slot would be taken by each line in
    /// turn and every dispatch would scan them all again.
    footprints: VecDeque<(Revision, Arc<TriggerFootprint>)>,
    /// A superset of the identifiers the committed
    /// `dialog.attribute/revoked` facts name, each set as of a head, the
    /// latest last: at most [`FOOTPRINTS`]. Scanned from a head's tree
    /// only where no commit reached the head (a pull, a merge, an open),
    /// and otherwise carried from the head a commit built on, with the
    /// identifiers the commit revokes added and none removed. What
    /// commit-time dispatch asks before it probes whether an effect's
    /// trigger is revoked: an identifier missing here is not revoked, and
    /// one held here is confirmed by an exact probe (see
    /// `transaction/induce/dormancy.rs`).
    revocations: VecDeque<(Revision, Arc<BTreeSet<String>>)>,
    /// Committed inductive-rule entities watching an `on:` entity, as
    /// of a branch head.
    triggers: HashMap<Entity, (Revision, Vec<Entity>)>,
    /// Committed deductive-rule entities whose bodies read an `on:`
    /// entity, as of a branch head.
    reads: HashMap<Entity, (Revision, Vec<Entity>)>,
    /// Whether a concept carries the committed `dialog.concept/transient`
    /// marker, as of a branch head.
    transient: HashMap<Entity, (Revision, bool)>,
    /// A concept's assembled rule set -- built-in, committed, overlay,
    /// and its program analysis attached -- as of the [`RuleKey`] it
    /// was resolved from. Assembling it is most of what planning a warm
    /// query costs, and it changes only when a layer does.
    ///
    /// Kept with the descriptor it was assembled for: the set carries
    /// that descriptor's implicit rule, which binds its field names, and
    /// descriptors differing only in field names share an identity. At
    /// most [`SPELLINGS`] spellings per concept, so queries spelling one
    /// concept differently (a view's fields and a rule premise's) do not
    /// evict each other's. The spelling a set was recorded for last is
    /// last.
    bundles: HashMap<Entity, Vec<Spelling>>,
    /// Every rule the program analysis sets aside over layers holding
    /// these rule facts, with the rule-discovery reads finding them.
    quarantined: Option<(RuleKey, Vec<Quarantine>, RuleDemand)>,
    /// Every rule set aside because a read went round a cycle through it
    /// that the program analysis did not see, over layers holding these
    /// rule facts: learned as reads meet such cycles, kept for the newest
    /// few keys, and gone with them, so a cycle a rule's retraction
    /// opens is not held against the rules that remain.
    ///
    /// Kept in memory only: nothing about it is written, so each process
    /// holding the branch, and each replica, learns it again on its first
    /// read that meets the cycle, and reports it from then on.
    ///
    /// Every rule set in `bundles` under a key was assembled without
    /// exactly the rules listed here under that key: a set is recorded
    /// only where this did not change while it was assembled
    /// ([`RuleCache::record_bundle`]), and a key's sets are dropped
    /// whenever its list changes ([`RuleCache::learn`]).
    ///
    /// Each rule is kept with the epoch it was set aside at, so a run
    /// that began before it assembles its rule sets with the rule still
    /// in them ([`RuleCache::learned_at`]).
    learned: Vec<(RuleKey, Vec<(u64, Quarantine)>)>,
    /// The rules each recursion was last evaluated without, over layers
    /// holding these rule facts, as it does not end with them: by the
    /// concepts of the recursion. Told by each evaluation of one that may
    /// not end, and only reported: the next evaluation judges anew, over
    /// the facts it reads. In memory only, as `learned` is, and kept for the
    /// newest few keys.
    unsettled: Vec<(RuleKey, Verdicts)>,
    /// The same, by all the rules and facts read, so a query over them again
    /// need not judge again. Any commit, pull or write to an overlay gives
    /// another key, under which a verdict is kept on while no fact its
    /// recursion reads changed. The newest few keys are kept, each under a
    /// number that names it.
    settled: VecDeque<Settled>,
    /// The number of the next key of `settled`.
    settled_next: u64,
    /// How many times a recursion was judged, for a test to tell a verdict
    /// kept from one found again.
    #[cfg(test)]
    times_judged: usize,
    /// The relations, by their `on:` entities, whose rules this branch's
    /// program analysis is not shown: a test's stand-in for a cycle the
    /// analysis does not see (see [`hide_from_analysis`]).
    ///
    /// [`hide_from_analysis`]: crate::helpers::hide_from_analysis
    #[cfg(any(test, feature = "helpers"))]
    hidden: Vec<Entity>,
    /// The relations, by their `on:` entities, a recursion through which
    /// fails here, for a test (see
    /// [`fail_recursion`](crate::helpers::fail_recursion)).
    #[cfg(any(test, feature = "helpers"))]
    failing: Vec<Entity>,
    /// Whether some rule derives into the relation or the keyed
    /// collection a `derives` key names, by the key's name, for the keys
    /// asked about over layers holding these rule facts: a no is kept as
    /// a yes is. Kept beside the rule sets assembled over them and keyed
    /// alike, so it stands exactly as long as they do: a write of a rule
    /// fact on any layer, a pull or a merge gives a new key, under which
    /// each is looked up afresh. The newest few keys are kept, so a
    /// branch's reads and a transaction's, whose staged rules key answers
    /// of their own, do not evict each other's.
    derives: Vec<(RuleKey, HashMap<String, bool>)>,
    /// The rules of a line or a layer by the names they lead from and to,
    /// each graph under the rule facts it is a function of, the latest
    /// last: at most [`GRAPHS`] of the line and as many of layers.
    graphs: VecDeque<(RulesAt, Arc<RuleGraph>)>,
    /// A tree root and the rules root it carries: the root of the newest
    /// tree before it whose commit changed a rule fact. Recorded by a
    /// commit that changes none, as the head it minted; any other head
    /// is its own rules root.
    rules_root: Option<(Root, Root)>,
}

/// What rule resolution decodes and builds that is a pure function of
/// content: shared by every branch's [`RuleCache`] in an environment
/// (see [`HeldCaches`](crate::HeldCaches)), since no entry answers which
/// rules a line holds. Each map is bounded.
#[derive(Debug, Default)]
pub(crate) struct RuleContent {
    /// A rule's head re-spelled onto an attribute concept, keyed by
    /// (rule entity, attribute concept entity). Both halves are
    /// content-addressed, so an entry is never stale.
    heads: Cache<(Entity, Entity), Arc<[DeductiveRule]>>,
    /// Hydrated rule bodies, keyed by the rule entity and the hash of the
    /// bytes they were decoded from. A body is looked up only with bytes
    /// the reader read itself, so the cache decodes and never answers
    /// whether a rule exists, and forged bytes under a known entity miss
    /// it and fail their content-address check as they would cold.
    bodies: Cache<BodyKey, DeductiveRule>,
    /// Hydrated inductive bodies, keyed like `bodies`.
    inductive: Cache<BodyKey, InductiveRule>,
    /// The rules about syntax met where rules over facts are looked for.
    syntax: Rare<Box<SyntaxRule>>,
    /// Why a stored body is no rule on this release, keyed like
    /// `bodies`: what [`judge`](error::judge) found, so a body that did
    /// not compile is judged once, as one that did. As many as rules: a
    /// branch an earlier release wrote is read before it is upgraded, with
    /// every rule in an earlier format.
    failures: Rare<error::RuleError>,
    /// Why the upgrade leaves a body of an earlier format as it is, or
    /// `None` where it rewrites it, keyed like `bodies`: what
    /// `dialog.rule/error` and `dialog.rule/invalid` say of the body.
    left: Rare<Option<Arc<str>>>,
    /// Which of the bodies under one entity says what the entity is
    /// ([`own_body`]), keyed by the entity and all of those bodies. A pure
    /// function of its key, so never stale, and what a peer stores beside
    /// a rule is judged once for as long as the bodies there are the
    /// same, however many they are.
    deciding: Rare<usize>,
    /// A selecting concept's rule and covering rule, keyed by the
    /// concept, the attributes it reads as derived and the one source
    /// rule deriving them (if one). Pure functions of their key, so
    /// never stale; kept with the descriptor, whose field names the
    /// rule binds.
    selecting: Cache<SelectingKey, Selecting>,
}

/// How many entries [`Rare`] holds before it takes room for all it may.
const FEW: usize = 64;

/// What is remembered of bodies most branches hold few of, or none, and a
/// branch an earlier release wrote holds as many of as it has rules. A cache
/// reserves its whole capacity at its first entry, so the first [`FEW`] go to
/// one of that size, and only those past them to one of `capacity`.
#[derive(Debug)]
struct Rare<V: Clone + ConditionalSend + ConditionalSync> {
    few: Cache<BodyKey, V>,
    rest: Cache<BodyKey, V>,
    held_by_few: usize,
}

impl<V: Clone + ConditionalSend + ConditionalSync> Default for Rare<V> {
    fn default() -> Self {
        Self::with_capacity(CACHE_CAPACITY)
    }
}

impl<V: Clone + ConditionalSend + ConditionalSync> Rare<V> {
    fn with_capacity(capacity: usize) -> Self {
        let held_by_few = capacity.clamp(1, FEW);
        Self {
            few: Cache::deferred(held_by_few),
            rest: Cache::deferred(capacity.saturating_sub(held_by_few)),
            held_by_few,
        }
    }

    fn get_cached(&self, key: &BodyKey) -> Option<V> {
        self.few
            .get_cached(key)
            .or_else(|| self.rest.get_cached(key))
    }

    fn insert(&self, key: BodyKey, value: V) {
        let into = match self.few.len() < self.held_by_few {
            true => &self.few,
            false => &self.rest,
        };
        into.insert(key, value);
    }

    fn len(&self) -> usize {
        self.few.len() + self.rest.len()
    }
}

impl RuleContent {
    /// Rule content remembering up to `capacity` entries of each kind:
    /// heads, deductive bodies, inductive bodies, selecting rules, bodies
    /// that are no rule, what the upgrade does with those of an earlier
    /// format, entities of several bodies, and rules about syntax. The last
    /// four are [`Rare`].
    pub(crate) fn with_capacity(capacity: usize) -> Self {
        Self {
            heads: Cache::with_capacity(capacity),
            bodies: Cache::with_capacity(capacity),
            inductive: Cache::with_capacity(capacity),
            syntax: Rare::with_capacity(capacity),
            failures: Rare::with_capacity(capacity),
            left: Rare::with_capacity(capacity),
            deciding: Rare::with_capacity(capacity),
            selecting: Cache::with_capacity(capacity),
        }
    }

    /// How many entries it remembers now, of every kind.
    pub(crate) fn len(&self) -> usize {
        self.heads.len()
            + self.bodies.len()
            + self.inductive.len()
            + self.syntax.len()
            + self.failures.len()
            + self.left.len()
            + self.deciding.len()
            + self.selecting.len()
    }

    /// How many entries of each kind this content may remember.
    #[cfg(test)]
    pub(crate) fn capacity(&self) -> usize {
        self.heads.capacity()
    }
}

/// How many spellings of one concept keep an assembled rule set each.
const SPELLINGS: usize = 4;

/// How many sets of one spelling are kept, each over other rule facts: a
/// head's and an older snapshot's, once both are read in turn.
const STATES: usize = 2;

/// What became of a rule a read chose to set aside
/// ([`RuleCache::learn`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Learned {
    /// It is set aside now, and was not before.
    Aside,
    /// Nothing is: the rules set aside changed since the read began.
    Moved,
    /// Nothing is: it was set aside already, and nothing changed since
    /// the read began.
    Known,
}

/// How many answers a [`RuleKey`] keeps of which keys rules derive. Past
/// it they are dropped and looked up again: the names asked about come
/// from queries and rule bodies, which nothing bounds.
const ANSWERS: usize = 4096;

/// A rule set assembled for one descriptor, as of the rule facts of the
/// layers it was resolved from.
#[derive(Debug)]
struct Bundle {
    key: RuleKey,
    rules: ConceptRules,
    /// What the rule-discovery reads assembling it demanded, recorded
    /// as rule demand for a subscription that reuses it.
    demand: RuleDemand,
    /// The rules assembling it left out, reported again by every query
    /// that reuses it: `None` when it left out none, so reusing a set
    /// that left out nothing copies nothing.
    skipped: Skipped,
    /// What tells this set from the others of its spelling.
    id: u64,
    /// Whether it was read after another set of its spelling, once
    /// recorded, or is of a state whose set gave way before: a head whose
    /// rules change, read alone, has no such set.
    again: AtomicBool,
}

/// The rule sets kept for one spelling of a concept.
#[derive(Debug)]
struct Spelling {
    descriptor: ConceptDescriptor,
    /// At most [`STATES`], each over other rule facts.
    sets: Vec<Bundle>,
    /// The rule facts of the sets that last gave way, at most [`STATES`]:
    /// a set recorded over one of them is of a state read again.
    past: Vec<RuleKey>,
    /// How many sets were recorded: the [`id`](Bundle::id) of the last.
    recorded: u64,
    /// The [`id`](Bundle::id) of the set read last.
    last: AtomicU64,
}

impl Spelling {
    fn new(descriptor: ConceptDescriptor) -> Self {
        Self {
            descriptor,
            sets: Vec::new(),
            past: Vec::new(),
            recorded: 0,
            last: AtomicU64::new(0),
        }
    }

    /// The set over the rule facts `key` names, read now.
    fn read(&self, key: &RuleKey) -> Option<&Bundle> {
        let set = self.sets.iter().find(|set| set.key == *key)?;
        if self.last.swap(set.id, Ordering::Relaxed) != set.id {
            set.again.store(true, Ordering::Relaxed);
        }
        Some(set)
    }

    /// Drop the sets `gone` says, noting their rule facts.
    fn drop_sets(&mut self, gone: impl Fn(&Bundle) -> bool) {
        for set in self.sets.extract_if(.., |set| gone(set)) {
            self.past.push(set.key);
        }
        let over = self.past.len().saturating_sub(STATES);
        self.past.drain(..over);
    }

    /// Keep `set`, which a read just assembled.
    ///
    /// Over the rule facts of a set still held it replaces that one alone.
    /// Over those of a set that gave way it is of a state read again, and
    /// is kept beside the set read last. Over any other, most often a
    /// head's rules changed: it takes the place of every set but the one
    /// read last, and of that too unless it was read in turn with another,
    /// so a head read alone keeps one set and a snapshot read in turn with
    /// it keeps its own.
    fn keep(&mut self, mut set: Bundle) {
        let last = *self.last.get_mut();
        if let Some(at) = self.sets.iter().position(|held| held.key == set.key) {
            set.again = self.sets.remove(at).again;
        } else if let Some(at) = self.past.iter().position(|key| *key == set.key) {
            self.past.remove(at);
            set.again = AtomicBool::new(true);
            if self.sets.len() == STATES {
                self.drop_sets(|held| held.id != last);
            }
        } else {
            self.drop_sets(|held| held.id != last || !held.again.load(Ordering::Relaxed));
        }
        self.recorded += 1;
        set.id = self.recorded;
        *self.last.get_mut() = set.id;
        self.sets.push(set);
    }
}

/// The rules an assembled rule set left out: `None` when it left out
/// none.
pub(crate) type Skipped = Option<Arc<LeftOut>>;

/// The rules a rule set left out, each reason in stored names, and what
/// was said of them in the names their authors wrote.
///
/// The rule set stands while the rule facts of its layers do, and the
/// names are read from more than those (the source maps, which a commit
/// may change alone), so what was said is kept with what it was read
/// over: a query over anything else reads the maps again, and one over
/// the same, a poll's evaluation of each entity it touches among them,
/// reads none however many rules a peer wrote.
/// Evaluations that run at once and find nothing kept each read the maps:
/// at most a poll's window of them. What was said goes with the rule set
/// it is kept beside: a head and an older snapshot, read in turn, keep one
/// each from the second read of the first on, whether they hold the same
/// rule facts or not, and then read no name again. More than [`STATES`]
/// states read in turn assemble the rule set and read the names again each
/// time.
#[derive(Debug, Default)]
pub(crate) struct LeftOut {
    entries: Vec<Entry>,
    /// What was said, the newest last, at most [`SPELLINGS`]: a branch's
    /// reads and those of a query laying a map do not evict each other's.
    said: Mutex<Vec<(SaidOver, Said)>>,
}

/// What [`LeftOut`]'s entries were said over: all a name is read from.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct SaidOver {
    /// Each line's tree, with the name of the durable layer it is.
    pub(crate) lines: Vec<(Option<Entity>, Root)>,
    /// The bodies and maps of the rules left out held in no tree, each
    /// with whether the query's own overlay holds it, whose maps are read
    /// before any other's.
    pub(crate) held: Vec<(bool, Fact)>,
}

/// The entries a [`LeftOut`] is reported as.
#[derive(Clone, Debug)]
pub(crate) struct Said {
    pub(crate) entries: Arc<[Entry]>,
    /// What the reads of the names demanded, recorded by a subscription
    /// that is told them again.
    pub(crate) demand: RuleDemand,
}

impl LeftOut {
    /// The rules `entries` says were left out, `None` where there are
    /// none.
    pub(crate) fn of(entries: Vec<Entry>) -> Skipped {
        (!entries.is_empty()).then(|| {
            Arc::new(Self {
                entries,
                said: Mutex::default(),
            })
        })
    }

    /// The rules left out, in stored names.
    pub(crate) fn entries(&self) -> &[Entry] {
        &self.entries
    }

    /// What was said over `over`, if anything was.
    pub(crate) fn said(&self, over: &SaidOver) -> Option<Said> {
        let said = self.said.lock();
        let (_, said) = said.iter().find(|(at, _)| at == over)?;
        Some(said.clone())
    }

    /// Keep what was `said` over `over`.
    pub(crate) fn keep(&self, over: SaidOver, said: Said) {
        let mut kept = self.said.lock();
        kept.retain(|(at, _)| *at != over);
        if kept.len() == SPELLINGS {
            kept.remove(0);
        }
        kept.push((over, said));
    }
}

/// Where a rule body sits in a rule cache: the entity it is stored under
/// and the hash of its bytes, with what they are said by. A cache probes once
/// per read of a body, and
/// a commit once per body it writes, so the key hashes as little as keeps
/// it apart: the entity's name once (its derived hash also covers the
/// key bytes the name determines) and a prefix of the body's hash, which
/// is uniform already. The entity is hashed in full, by the cache's keyed
/// hasher: a refused body is remembered under every entity a writer
/// stores it under, and those entries must not share a bucket. Two keys
/// are equal only when every part is: the bytes of a definition stored as
/// bytes are none, and are not remembered as one.
#[derive(Clone, Debug, PartialEq, Eq)]
struct BodyKey(Entity, BodyKind, Blake3Hash);

/// What a [`BodyKey`]'s body is said by.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BodyKind {
    /// A definition.
    Defined,
    /// Bytes, or what is no body, that a branch holds.
    Bytes,
    /// Bytes laid over a read, which may be a rule there and are none on a
    /// branch ([`error::judge_laid`]).
    Laid,
}

impl BodyKey {
    fn of(rule: &Entity, body: &Value) -> Self {
        let (said, hash) = match body {
            Value::Composite(definition) => {
                (BodyKind::Defined, Blake3Hash::hash(&definition.to_bytes()))
            }
            Value::Bytes(bytes) => (BodyKind::Bytes, Blake3Hash::hash(bytes)),
            other => (BodyKind::Bytes, Blake3Hash::hash(&other.to_bytes())),
        };
        Self(rule.clone(), said, hash)
    }

    /// The key of `body` laid over a read.
    fn laid(rule: &Entity, body: &Value) -> Self {
        let mut key = Self::of(rule, body);
        if key.1 == BodyKind::Bytes {
            key.1 = BodyKind::Laid;
        }
        key
    }

    /// The key of all of `bodies` under `rule`, judged as `held` says.
    fn of_all(rule: &Entity, bodies: &[Value], held: bool) -> Self {
        let mut hashes = vec![u8::from(held)];
        for body in bodies {
            let Self(_, said, hash) = Self::of(rule, body);
            hashes.push(said as u8);
            hashes.extend_from_slice(hash.as_bytes());
        }
        Self(rule.clone(), BodyKind::Bytes, Blake3Hash::hash(&hashes))
    }
}

impl Hash for BodyKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write(self.0.as_str().as_bytes());
        let digest = self.2.as_bytes();
        let mut prefix = [0u8; 8];
        prefix.copy_from_slice(&digest[..8]);
        state.write_u64(u64::from_le_bytes(prefix));
    }
}

/// One rule-discovery read: the selector and the manifest it was keyed
/// under.
pub(crate) type RuleRead = (Selector<Constrained>, Manifest);

/// The key ranges an entry's rule-discovery reads demanded, by the format
/// they were keyed under, each read's range built once when the entry is
/// recorded and merged with the ranges it overlaps. A subscription served
/// the entry records these as they are: an entry serves many queries, and
/// building a range per read for each was most of what serving it cost.
#[derive(Clone, Debug, Default)]
pub(crate) struct RuleDemand {
    ranges: Arc<[(Manifest, Vec<RangeInclusive<Key>>)]>,
    /// Whether a read among them is of an attribute no note speaks of
    /// ([`is_noted_attribute`]).
    unnoted: bool,
}

impl RuleDemand {
    /// The ranges `reads` demand.
    pub(crate) fn new(reads: Vec<RuleRead>) -> Self {
        let mut keyed: Vec<(Manifest, Vec<RangeInclusive<Key>>)> = Vec::new();
        let noted = |(selector, _): &RuleRead| selector.attribute().is_some_and(is_noted_attribute);
        let unnoted = !reads.iter().all(noted);
        for (selector, manifest) in reads {
            let range = selector_range(&selector, &manifest);
            match keyed.iter_mut().find(|(keyed, _)| *keyed == manifest) {
                Some((_, ranges)) => ranges.push(range),
                None => keyed.push((manifest, vec![range])),
            }
        }
        for (_, ranges) in &mut keyed {
            ranges.sort_by(|a, b| a.start().cmp(b.start()));
            let mut merged: Vec<RangeInclusive<Key>> = Vec::with_capacity(ranges.len());
            for range in ranges.drain(..) {
                match merged.last_mut() {
                    Some(last) if range.start() <= last.end() => {
                        if range.end() > last.end() {
                            *last = last.start().clone()..=range.end().clone();
                        }
                    }
                    _ => merged.push(range),
                }
            }
            *ranges = merged;
        }
        Self {
            ranges: keyed.into(),
            unnoted,
        }
    }

    /// What `demand` records as deciding its reads.
    pub(crate) fn decided(demand: &crate::Demand) -> Self {
        let ranges = |ranges: &KeyRanges<Key>| {
            let ranges = ranges.iter();
            ranges
                .map(|(start, end)| start.clone()..=end.clone())
                .collect()
        };
        let (_, decided) = demand.snapshot();
        let ranges = demand
            .manifest()
            .map(|manifest| (manifest, ranges(&decided)))
            .into_iter()
            .collect();
        Self {
            ranges,
            unnoted: demand.unnoted(),
        }
    }

    /// Record these ranges as `demand`'s rule demand.
    pub(crate) fn record(&self, demand: &crate::Demand) {
        for (manifest, ranges) in self.ranges.iter() {
            demand.record_rule_ranges(manifest, ranges);
        }
        if self.unnoted {
            demand.record_unnoted();
        }
    }
}

/// What a selecting rule is a function of: the concept, the attribute
/// concepts it reads as derived (sorted) and the sole source rule
/// deriving them, when there is one.
type SelectingKey = (Entity, Vec<Entity>, Option<Entity>);

/// A selecting concept's rules, with the descriptor they were built
/// for.
#[derive(Clone, Debug)]
pub(crate) struct Selecting {
    pub(crate) descriptor: ConceptDescriptor,
    pub(crate) rule: DeductiveRule,
    pub(crate) exact: Option<Exact>,
}

impl RuleCache {
    /// Keep `steps`, those of a rule about to read what they conclude.
    pub(crate) fn keep_steps(&self, steps: &[DeductiveRule]) {
        let concluded = |step: &DeductiveRule| {
            let conclusion = step.conclusion();
            let mut fields = conclusion.with().iter();
            fields.find_map(|(_, field)| match field.the() {
                The::Relation(relation) => Some(relation.to_string()),
                The::Collection { .. } => None,
            })
        };
        for step in steps {
            if let Some(relation) = concluded(step)
                && !self.steps.read().contains_key(&relation)
            {
                self.steps.write().insert(relation, step.clone());
            }
        }
    }

    /// The step concluding `relation`.
    pub(crate) fn step(&self, relation: &str) -> Option<DeductiveRule> {
        self.steps.read().get(relation).cloned()
    }

    /// Note that a read asked for every rule's body ahead, and that
    /// something listened.
    pub(crate) fn asked_for_bodies(&self) {
        self.bodies_ahead.store(true, Ordering::Relaxed);
    }

    /// What finds the bodies of `rule` in a line's tree: in the index by
    /// attribute once a read asked for that region ahead, where they are
    /// then held, and by entity otherwise. A commit asks for nothing ahead,
    /// and looks its own rules up by entity: it fetches blocks that hold
    /// bodies too, and reading those bodies by attribute would fetch others.
    /// So on a branch no read has asked on, a commit reads bodies by entity.
    /// After such a read it reads them by attribute as well.
    ///
    /// A reader takes the facts [`sources_of`] the rule alone.
    pub(crate) fn bodies_of(&self, rule: &Entity) -> Selector<Constrained> {
        if self.bodies_ahead.load(Ordering::Relaxed) {
            stored_source_selector(rule)
        } else {
            source_selector(rule)
        }
    }

    /// A fresh, empty cache.
    pub fn new() -> Self {
        Self::default()
    }

    /// A fresh cache for one branch, sharing `content` with the other
    /// branches of its environment.
    pub(crate) fn sharing(content: Arc<RuleContent>) -> Self {
        Self {
            content,
            ..Self::default()
        }
    }

    /// Forget what was found over the facts of any head: a value that was
    /// held nowhere is here since, and a rule or a declaration it is part of
    /// reads now, with no head having moved.
    pub(crate) fn forget(&self) {
        let mut inner = self.inner.write();
        let mut fresh = RuleCacheInner {
            rules_root: inner.rules_root,
            ..RuleCacheInner::default()
        };
        #[cfg(any(test, feature = "helpers"))]
        {
            fresh.hidden = mem::take(&mut inner.hidden);
            fresh.failing = mem::take(&mut inner.failing);
        }
        // A key is not named twice, whatever was kept under it.
        fresh.settled_next = inner.settled_next;
        *inner = fresh;
        self.learned_epoch.fetch_add(1, Ordering::Release);
    }

    /// A fresh cache that shares with this one what it remembers of rules
    /// by their content alone.
    pub(crate) fn beside(&self) -> Self {
        Self::sharing(Arc::clone(&self.content))
    }

    /// Cached committed rule entities deriving the attribute `on`, each
    /// with when it was installed, if scanned at the rules root `rules`;
    /// `None` if absent or stale.
    pub(crate) fn derived(&self, on: &Entity, rules: Root) -> Option<Vec<(Entity, Installed)>> {
        let inner = self.inner.read();
        match inner.derived.get(on) {
            Some((scanned_at, entities)) if *scanned_at == rules => Some(entities.clone()),
            _ => None,
        }
    }

    /// Record the committed rule entities deriving `on` at the rules root
    /// `rules`.
    pub(crate) fn record_derived(
        &self,
        on: Entity,
        rules: Root,
        entities: Vec<(Entity, Installed)>,
    ) {
        self.inner.write().derived.insert(on, (rules, entities));
    }

    /// The heads of `rule` deriving the relation indexed by `attribute`, if recorded.
    pub(crate) fn head(&self, rule: &Entity, attribute: &Entity) -> Option<Arc<[DeductiveRule]>> {
        self.content
            .heads
            .get_cached(&(rule.clone(), attribute.clone()))
    }

    /// Record the heads of `rule` re-spelled onto `attribute`.
    pub(crate) fn record_head(&self, rule: Entity, attribute: Entity, head: Arc<[DeductiveRule]>) {
        self.content.heads.insert((rule, attribute), head);
    }

    /// The rules root of the tree at `root`: the root a commit that
    /// changed no rule fact carried to it, or `root` itself. A head moved
    /// any other way (a pull, a merge, a commit before this cache) is
    /// its own rules root, so its rule sets are assembled once again,
    /// never served stale.
    pub(crate) fn rules_root(&self, root: Root) -> Root {
        match &self.inner.read().rules_root {
            Some((head, rules)) if *head == root => *rules,
            _ => root,
        }
    }

    /// Note that the commit from the tree at `previous` to the tree at
    /// `root` changed no rule fact, so `root` carries the rules root of
    /// `previous`.
    pub(crate) fn carry_rules_root(&self, previous: Root, root: Root) {
        let rules = self.rules_root(previous);
        self.inner.write().rules_root = Some((root, rules));
    }

    /// Has every recursion through `node` fail here, for a test.
    #[cfg(any(test, feature = "helpers"))]
    pub(crate) fn fail(&self, node: Entity) {
        self.inner.write().failing.push(node);
    }

    /// Whether a recursion through `component` fails here, for a test.
    #[cfg(any(test, feature = "helpers"))]
    pub(crate) fn fails(&self, component: &[Entity]) -> bool {
        let inner = self.inner.read();
        inner.failing.iter().any(|node| component.contains(node))
    }

    /// What was found of the recursion through `component` over `facts`, with
    /// the number that names them. Where nothing was, what was last found over
    /// other lines under the same rules laid over them, with what those were:
    /// it holds here too if no rule and none of its [`Kept::reads`] changed
    /// since.
    pub(crate) fn settled(&self, facts: &FactsKey, component: &[Entity]) -> SettledHere {
        let mut inner = self.inner.write();
        let held = inner.settled.iter().find(|held| held.facts == *facts);
        let kept = held.and_then(|held| held.verdicts.get(component).cloned());
        let over = held.map(|held| held.over);
        let before = kept.is_none().then(|| {
            let mut newest = inner.settled.iter().rev();
            newest.find_map(|held| {
                let kept = held.verdicts.get(component)?;
                (held.facts.rules.lays_what(&facts.rules) && kept.reads.is_some())
                    .then(|| (held.facts.clone(), kept.clone()))
            })
        });
        let over = over.unwrap_or_else(|| {
            let over = inner.settled_next;
            inner.settled_next += 1;
            if inner.settled.len() == SPELLINGS {
                inner.settled.pop_front();
            }
            inner.settled.push_back(Settled {
                facts: facts.clone(),
                over,
                verdicts: BTreeMap::new(),
            });
            over
        });
        SettledHere {
            over,
            kept,
            before: before.flatten(),
        }
    }

    /// Keeps what was found of the recursion through `component` over `facts`,
    /// if those are still the ones `over` named when the evaluation began.
    /// `true` where nothing was kept of it there yet.
    pub(crate) fn settle(
        &self,
        facts: &FactsKey,
        over: u64,
        component: Vec<Entity>,
        kept: Arc<Kept>,
    ) -> bool {
        let mut inner = self.inner.write();
        let mut all = inner.settled.iter_mut();
        match all.find(|held| held.over == over && held.facts == *facts) {
            Some(held) if !held.verdicts.contains_key(&component) => {
                held.verdicts.insert(component, kept);
                true
            }
            _ => false,
        }
    }

    /// Counts that a recursion was judged.
    #[cfg(test)]
    pub(crate) fn note_judged(&self) {
        self.inner.write().times_judged += 1;
    }

    /// How many times a recursion was judged.
    #[cfg(test)]
    pub(crate) fn times_judged(&self) -> usize {
        self.inner.read().times_judged
    }

    /// Every rule a recursion over layers holding the rule facts `key` names
    /// was last evaluated without, as it does not end with it.
    pub(crate) fn unsettled(&self, key: &RuleKey) -> Vec<Quarantine> {
        self.inner
            .read()
            .unsettled
            .iter()
            .find(|(at, _)| at == key)
            .map(|(_, recursions)| recursions.values().flatten().cloned().collect())
            .unwrap_or_default()
    }

    /// Whether any rule was left out so, over any layers.
    pub(crate) fn unsettled_any(&self) -> bool {
        !self.inner.read().unsettled.is_empty()
    }

    /// Note that the recursion through `component` was evaluated without
    /// `rules`, over layers holding the rule facts `key` names.
    pub(crate) fn unsettle(&self, key: RuleKey, component: Vec<Entity>, rules: Vec<Quarantine>) {
        let mut inner = self.inner.write();
        let at = inner.unsettled.iter().position(|(at, _)| *at == key);
        if rules.is_empty() {
            if let Some(at) = at {
                inner.unsettled[at].1.remove(&component);
                if inner.unsettled[at].1.is_empty() {
                    inner.unsettled.remove(at);
                }
            }
            return;
        }
        let at = at.unwrap_or_else(|| {
            if inner.unsettled.len() == SPELLINGS {
                inner.unsettled.remove(0);
            }
            inner.unsettled.push((key, BTreeMap::new()));
            inner.unsettled.len() - 1
        });
        inner.unsettled[at].1.insert(component, rules);
    }

    /// Every rule set aside over layers holding the rule facts `key`
    /// names because a read went round a cycle through it that the
    /// program analysis did not see, in the order they were.
    pub(crate) fn learned(&self, key: &RuleKey) -> Vec<Quarantine> {
        self.inner
            .read()
            .learned
            .iter()
            .find(|(at, _)| at == key)
            .map(|(_, learned)| learned.iter().map(|(_, rule)| rule.clone()).collect())
            .unwrap_or_default()
    }

    /// [`learned`](Self::learned), as it stood at `epoch`: the rules set
    /// aside by then. What a run that began at `epoch` assembles its
    /// rule sets without, so that every rule set of one run is without
    /// the same rules, whatever another reader sets aside while it runs.
    pub(crate) fn learned_at(&self, key: &RuleKey, epoch: u64) -> Vec<Quarantine> {
        self.inner
            .read()
            .learned
            .iter()
            .find(|(at, _)| at == key)
            .map(|(_, learned)| {
                learned
                    .iter()
                    .filter(|(since, _)| *since <= epoch)
                    .map(|(_, rule)| rule.clone())
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Hide the rules deriving the relation `node` names from this
    /// branch's program analysis (see [`hidden`](Self::hidden)).
    #[cfg(any(test, feature = "helpers"))]
    pub(crate) fn hide(&self, node: Entity) {
        let mut inner = self.inner.write();
        inner.hidden.push(node);
        inner.bundles.clear();
        inner.quarantined = None;
    }

    /// The relations whose rules are hidden from this branch's program
    /// analysis, by their `on:` entities: empty, and no allocation, where
    /// none is.
    #[cfg(any(test, feature = "helpers"))]
    pub(crate) fn hidden(&self) -> Vec<Entity> {
        self.inner.read().hidden.clone()
    }

    /// Whether any rule was set aside so, over any layers.
    pub(crate) fn learned_any(&self) -> bool {
        !self.inner.read().learned.is_empty()
    }

    /// The epoch of the rules set aside so: a count that moves whenever
    /// they change, under any key. A read notes it before it begins, and
    /// a rule set its assembly before it reads them. While the epoch
    /// stands at what was noted, every rule set this cache served or
    /// recorded since was assembled without the same rules, the ones set
    /// aside now.
    pub(crate) fn learned_epoch(&self) -> u64 {
        self.learned_epoch.load(Ordering::Acquire)
    }

    /// Set `quarantine`'s rule aside over layers holding the rule facts
    /// `key` names, as a read that began at the epoch `under` went round
    /// a cycle through it that the program analysis did not see. The rule
    /// sets assembled under `key` are dropped, to be assembled again
    /// without the rule, and the epoch moves.
    ///
    /// Nothing is set aside where the epoch has moved since `under`: the
    /// rule was chosen among rule sets that may hold a rule set aside
    /// since, so the cycle may be broken already, and the read is to run
    /// again and see.
    pub(crate) fn learn(&self, key: RuleKey, quarantine: Quarantine, under: u64) -> Learned {
        let mut inner = self.inner.write();
        if self.learned_epoch.load(Ordering::Acquire) != under {
            return Learned::Moved;
        }
        let at = inner.learned.iter().position(|(at, _)| *at == key);
        if let Some(at) = at
            && inner.learned[at]
                .1
                .iter()
                .any(|(_, known)| known.rule == quarantine.rule)
        {
            return Learned::Known;
        }
        let mut dropped = vec![key.clone()];
        let at = match at {
            Some(at) => at,
            None => {
                // The oldest key makes room, and its rule sets go with
                // what was set aside under it: they were assembled
                // without those rules, which a read under that key is no
                // longer told of.
                if inner.learned.len() == SPELLINGS {
                    dropped.push(inner.learned.remove(0).0);
                }
                inner.learned.push((key, Vec::new()));
                inner.learned.len() - 1
            }
        };
        inner.learned[at].1.push((under + 1, quarantine));
        for spellings in inner.bundles.values_mut() {
            for spelling in spellings {
                spelling.drop_sets(|set| dropped.contains(&set.key));
            }
        }
        self.learned_epoch.store(under + 1, Ordering::Release);
        Learned::Aside
    }

    /// The rule sets of `concept` assembled under `key`, one per
    /// spelling, and where there is none, a descriptor `concept` was
    /// assembled for under another key, if one is kept: a read or a
    /// commit over other rule facts took its place in the cache, and its
    /// rule set under `key` is assembled again for that descriptor.
    pub(crate) fn bundles_of(
        &self,
        concept: &Entity,
        key: &RuleKey,
    ) -> (Vec<ConceptRules>, Option<ConceptDescriptor>) {
        let inner = self.inner.read();
        let Some(spellings) = inner.bundles.get(concept) else {
            return (Vec::new(), None);
        };
        let held: Vec<ConceptRules> = spellings
            .iter()
            .flat_map(|spelling| &spelling.sets)
            .filter(|bundle| bundle.key == *key)
            .map(|bundle| bundle.rules.clone())
            .collect();
        let other = match held.is_empty() {
            true => spellings
                .iter()
                .find(|spelling| !spelling.sets.is_empty())
                .map(|spelling| spelling.descriptor.clone()),
            false => None,
        };
        (held, other)
    }

    /// Every rule set aside over layers holding the rule facts `key`
    /// names, if recorded for exactly those, with what the reads that
    /// found them demanded.
    pub(crate) fn quarantined(&self, key: &RuleKey) -> Option<(Vec<Quarantine>, RuleDemand)> {
        match &self.inner.read().quarantined {
            Some((at, quarantined, demand)) if at == key => {
                Some((quarantined.clone(), demand.clone()))
            }
            _ => None,
        }
    }

    /// Record every rule set aside over layers holding the rule facts
    /// `key` names.
    pub(crate) fn record_quarantined(
        &self,
        key: RuleKey,
        quarantined: Vec<Quarantine>,
        reads: Vec<RuleRead>,
    ) {
        self.inner.write().quarantined = Some((key, quarantined, RuleDemand::new(reads)));
    }

    /// Whether some rule is filed under the `derives` key `name` over
    /// layers holding the rule facts `key` names, if that was looked up
    /// over exactly those.
    pub(crate) fn derives(&self, key: &RuleKey, name: &str) -> Option<bool> {
        self.inner
            .read()
            .derives
            .iter()
            .find(|(at, _)| at == key)
            .and_then(|(_, answers)| answers.get(name).copied())
    }

    /// Record whether some rule is filed under the `derives` key `name`
    /// over layers holding the rule facts `key` names, dropping the
    /// oldest key's answers past [`SPELLINGS`].
    pub(crate) fn record_derives(&self, key: RuleKey, name: &str, derived: bool) {
        #[cfg(test)]
        self.looked_up.fetch_add(1, Ordering::Relaxed);
        let mut inner = self.inner.write();
        let at = match inner.derives.iter().position(|(at, _)| *at == key) {
            Some(at) => at,
            None => {
                if inner.derives.len() == SPELLINGS {
                    inner.derives.remove(0);
                }
                inner.derives.push((key, HashMap::new()));
                inner.derives.len() - 1
            }
        };
        let answers = &mut inner.derives[at].1;
        if answers.len() == ANSWERS {
            answers.clear();
        }
        answers.insert(name.to_string(), derived);
    }

    /// The graph of the rules `at` names, where it is kept.
    pub(crate) fn graph(&self, at: &RulesAt) -> Option<Arc<RuleGraph>> {
        let inner = self.inner.read();
        let kept = inner.graphs.iter().find(|(known, _)| known == at);
        kept.map(|(_, graph)| graph.clone())
    }

    /// How many rules the graph kept for the tree of `head` holds, where
    /// one is kept.
    #[cfg(test)]
    pub(crate) fn kept_graph(&self, head: Option<&Revision>) -> Option<usize> {
        let root = self.rules_root(head.map(|head| *head.tree.hash()));
        let graph = self.graph(&RulesAt::Line(root))?;
        Some(graph.held().0.len())
    }

    /// Keep `graph` as the one of the rules `at` names.
    pub(crate) fn record_graph(&self, at: RulesAt, graph: Arc<RuleGraph>) {
        let mut inner = self.inner.write();
        inner.graphs.retain(|(known, _)| *known != at);
        let of_line = |at: &RulesAt| matches!(at, RulesAt::Line(_));
        let alike = |(known, _): &(RulesAt, _)| of_line(known) == of_line(&at);
        if inner.graphs.iter().filter(|kept| alike(kept)).count() == GRAPHS
            && let Some(oldest) = inner.graphs.iter().position(alike)
        {
            inner.graphs.remove(oldest);
        }
        inner.graphs.push_back((at, graph));
    }

    /// Leave the graph of the rules `at` names to the reader that found it
    /// here, which records it again once it holds more: until then another
    /// reader makes one of its own.
    pub(crate) fn hand_graph(&self, at: &RulesAt) {
        let mut inner = self.inner.write();
        inner.graphs.retain(|(known, _)| known != at);
    }

    /// Note that the commit from the tree at `previous` to the tree at
    /// `root` did `edits` to the rules it holds, asked to write those of
    /// `own`: the graph kept
    /// for `previous`, if any, is carried to `root` with them done. A
    /// tree is named by what it holds, so a commit that is not published
    /// in the end leaves nothing a read of another tree finds.
    pub(crate) fn carry_graph(
        &self,
        previous: Root,
        root: Root,
        edits: Vec<(Entity, RuleEdit)>,
        own: &RuleGraph,
    ) {
        if let Some(graph) = self.graph(&RulesAt::Line(self.rules_root(previous)))
            && let Some(next) = graph.after(edits, own)
        {
            self.record_graph(RulesAt::Line(root), Arc::new(next));
        }
    }

    /// The rule set assembled for `descriptor` over layers holding the
    /// rule facts `key` names, if one was recorded for exactly that
    /// descriptor and those rule facts, where the epoch of the rules set
    /// aside over missed cycles stands at `at`: the set is without
    /// exactly the rules set aside now, which a run that began at
    /// another epoch is not to be served.
    pub(crate) fn bundle(
        &self,
        descriptor: &ConceptDescriptor,
        key: &RuleKey,
        at: u64,
    ) -> Option<(ConceptRules, RuleDemand, Skipped)> {
        let inner = self.inner.read();
        // The epoch moves only under the write lock, so it stands while
        // this is held.
        if self.learned_epoch.load(Ordering::Acquire) != at {
            return None;
        }
        let bundle = inner
            .bundles
            .get(&descriptor.this())?
            .iter()
            .find(|spelling| spelling.descriptor == *descriptor)?
            .read(key)?;
        #[cfg(test)]
        self.reused.fetch_add(1, Ordering::Relaxed);
        Some((
            bundle.rules.clone(),
            bundle.demand.clone(),
            bundle.skipped.clone(),
        ))
    }

    /// How many spellings of `concept` hold an assembled rule set.
    #[cfg(test)]
    pub(crate) fn spellings(&self, concept: &Entity) -> usize {
        let inner = self.inner.read();
        let spellings = inner.bundles.get(concept).into_iter().flatten();
        spellings
            .filter(|spelling| !spelling.sets.is_empty())
            .count()
    }

    /// How many assembled rule sets [`bundle`](Self::bundle) served.
    #[cfg(test)]
    pub(crate) fn reused(&self) -> usize {
        self.reused.load(Ordering::Relaxed)
    }

    /// How many rule sets [`record_bundle`](Self::record_bundle)
    /// recorded.
    #[cfg(test)]
    pub(crate) fn assembled(&self) -> usize {
        self.assembled.load(Ordering::Relaxed)
    }

    /// How many keys [`record_derives`](Self::record_derives) recorded an
    /// answer for.
    #[cfg(test)]
    pub(crate) fn looked_up(&self) -> usize {
        self.looked_up.load(Ordering::Relaxed)
    }

    /// Record the rule set assembled for `descriptor` over layers holding
    /// the rule facts `key` names, with the rule-discovery reads
    /// assembling it made and the rules it left out, replacing those of
    /// that spelling it is not to be kept beside ([`Spelling::keep`]), and
    /// the spelling of its concept longest without a new one past
    /// [`SPELLINGS`].
    ///
    /// `under` is the epoch noted before it was assembled
    /// ([`learned_epoch`](Self::learned_epoch)). A set assembled while
    /// the rules set aside changed is not recorded: it may hold a rule
    /// set aside since, and the next read would be served it.
    pub(crate) fn record_bundle(
        &self,
        descriptor: ConceptDescriptor,
        key: RuleKey,
        rules: ConceptRules,
        reads: Vec<RuleRead>,
        skipped: Skipped,
        under: u64,
    ) {
        let mut inner = self.inner.write();
        if self.learned_epoch.load(Ordering::Acquire) != under {
            return;
        }
        #[cfg(test)]
        self.assembled.fetch_add(1, Ordering::Relaxed);
        let spellings = inner.bundles.entry(descriptor.this()).or_default();
        let known = spellings
            .iter()
            .position(|spelling| spelling.descriptor == descriptor);
        let mut spelling = match known {
            Some(at) => spellings.remove(at),
            None => {
                if spellings.len() == SPELLINGS {
                    spellings.remove(0);
                }
                Spelling::new(descriptor)
            }
        };
        spelling.keep(Bundle {
            key,
            rules,
            demand: RuleDemand::new(reads),
            skipped,
            id: 0,
            again: AtomicBool::new(false),
        });
        spellings.push(spelling);
    }

    /// The selecting rules built for `descriptor` reading `derived`
    /// through attribute concepts with `sole` as their one source, if
    /// built before for a descriptor spelled the same.
    pub(crate) fn selecting(
        &self,
        descriptor: &ConceptDescriptor,
        derived: &[Entity],
        sole: &Option<Entity>,
    ) -> Option<Selecting> {
        let key = (descriptor.this(), derived.to_vec(), sole.clone());
        self.content
            .selecting
            .get_cached(&key)
            .filter(|found| found.descriptor == *descriptor)
    }

    /// Record the selecting rules built for `descriptor`.
    pub(crate) fn record_selecting(
        &self,
        derived: Vec<Entity>,
        sole: Option<Entity>,
        selecting: Selecting,
    ) {
        let key = (selecting.descriptor.this(), derived, sole);
        self.content.selecting.insert(key, selecting);
    }

    /// What `body`, stored under `rule`, is on this release, the
    /// rule or why it is none, from what an earlier read found when one
    /// found it, and otherwise judged and remembered.
    pub(crate) fn judged(
        &self,
        rule: &Entity,
        body: &Value,
    ) -> Result<error::Hydrated, error::RuleError> {
        self.remembered(BodyKey::of(rule, body), || error::judge(rule, body))
    }

    /// [`judged`](Self::judged) of a body laid over a read
    /// ([`error::judge_laid`]).
    pub(crate) fn judged_laid(
        &self,
        rule: &Entity,
        body: &Value,
    ) -> Result<error::Hydrated, error::RuleError> {
        self.remembered(BodyKey::laid(rule, body), || error::judge_laid(rule, body))
    }

    fn remembered(
        &self,
        key: BodyKey,
        judge: impl FnOnce() -> Result<error::Hydrated, error::RuleError>,
    ) -> Result<error::Hydrated, error::RuleError> {
        if let Some(body) = self.content.bodies.get_cached(&key) {
            return Ok(error::Hydrated::Deductive(body));
        }
        if let Some(body) = self.content.inductive.get_cached(&key) {
            self.keep_steps(body.steps());
            return Ok(error::Hydrated::Inductive(body));
        }
        if let Some(body) = self.content.syntax.get_cached(&key) {
            return Ok(error::Hydrated::Syntax(body));
        }
        if let Some(failure) = self.content.failures.get_cached(&key) {
            return Err(failure);
        }
        let judged = judge();
        match &judged {
            Ok(error::Hydrated::Deductive(body)) => {
                self.content.bodies.insert(key, body.clone());
            }
            Ok(error::Hydrated::Inductive(body)) => {
                self.keep_steps(body.steps());
                self.content.inductive.insert(key, body.clone());
            }
            Ok(error::Hydrated::Syntax(body)) => {
                self.content.syntax.insert(key, body.clone());
            }
            Err(failure) => {
                self.content.failures.insert(key, failure.clone());
            }
        }
        judged
    }

    /// What `body`, stored on a branch under `rule`, is
    /// ([`error::stored_as`]): [`judged`](Self::judged), and no rule where
    /// it concludes a relation only the notation lays.
    pub(crate) fn stored(
        &self,
        rule: &Entity,
        body: &Value,
    ) -> Result<error::Hydrated, error::RuleError> {
        // What a body concludes of the laid relations is not remembered:
        // telling it compares each concluded relation's domain with the
        // namespace and allocates nothing unless one is laid
        // ([`error::laid`]), which costs less than a cache reserves.
        error::stored(self.judged(rule, body))
    }

    /// Why the upgrade leaves `body`, stored under `rule`, as it
    /// is, or `None` where it rewrites it: what `left` tells, remembered.
    pub(crate) fn left(
        &self,
        rule: &Entity,
        body: &Value,
        left: impl FnOnce() -> Option<Arc<str>>,
    ) -> Option<Arc<str>> {
        let key = BodyKey::of(rule, body);
        if let Some(known) = self.content.left.get_cached(&key) {
            return known;
        }
        let told = left();
        self.content.left.insert(key, told.clone());
        told
    }

    /// What `rule`, holding `bodies`, is ([`own_body`]). Each is judged by
    /// [`stored`](Self::stored) where `held` says that they are stored on a
    /// branch, and by [`judged_laid`](Self::judged_laid) otherwise. Of several, which
    /// one says it is remembered, so that the others are judged once.
    pub(crate) fn own(&self, rule: &Entity, mut bodies: Vec<Value>, held: bool) -> Option<Judged> {
        let judge = |body: &Value| match held {
            true => self.stored(rule, body),
            false => self.judged_laid(rule, body),
        };
        if let [body] = bodies.as_slice() {
            return Some(judge(body));
        }
        in_order(&mut bodies);
        bodies.dedup();
        let key = BodyKey::of_all(rule, &bodies, held);
        let known = self.content.deciding.get_cached(&key);
        if let Some(body) = known.and_then(|at| bodies.get(at)) {
            return Some(judge(body));
        }
        let (at, judged) = deciding(&bodies, judge)?;
        self.content.deciding.insert(key, at);
        Some(judged)
    }

    /// Whether `rule` stored as `body` was judged no rule before, and
    /// remembered.
    #[cfg(test)]
    pub(crate) fn failure(&self, rule: &Entity, body: &Value) -> Option<error::RuleError> {
        self.content.failures.get_cached(&BodyKey::of(rule, body))
    }

    /// The rule `rule` was read as from `body`, if decoded before.
    #[cfg(test)]
    pub(crate) fn body(&self, rule: &Entity, body: &Value) -> Option<DeductiveRule> {
        self.content.bodies.get_cached(&BodyKey::of(rule, body))
    }

    /// The committed trigger footprint if scanned at `head`; `None` if
    /// absent or stale.
    pub(crate) fn footprint(&self, head: &Revision) -> Option<Arc<TriggerFootprint>> {
        // The latest first, and by tree before the whole revision: a miss
        // (every commit's new head) is then a hash compare per slot.
        self.inner
            .read()
            .footprints
            .iter()
            .rev()
            .find(|(scanned_at, _)| scanned_at.tree == head.tree && scanned_at == head)
            .map(|(_, footprint)| footprint.clone())
    }

    /// Record the committed trigger footprint at `head`.
    pub(crate) fn record_footprint(&self, head: Revision, footprint: Arc<TriggerFootprint>) {
        let mut inner = self.inner.write();
        inner
            .footprints
            .retain(|(scanned_at, _)| scanned_at.tree != head.tree || *scanned_at != head);
        if inner.footprints.len() >= FOOTPRINTS {
            inner.footprints.pop_front();
        }
        inner.footprints.push_back((head, footprint));
    }

    /// A superset of the identifiers the committed revocations name at
    /// `head`, if scanned or carried there; `None` if not.
    pub(crate) fn revocations(&self, head: &Revision) -> Option<Arc<BTreeSet<String>>> {
        self.inner
            .read()
            .revocations
            .iter()
            .rev()
            .find(|(scanned_at, _)| scanned_at.tree == head.tree && scanned_at == head)
            .map(|(_, revoked)| revoked.clone())
    }

    /// Record `revoked`, a superset of the identifiers the committed
    /// revocations name, at `head`. A head recorded twice is found at its
    /// latest record, and the older falls out of the window in turn.
    pub(crate) fn record_revocations(&self, head: Revision, revoked: Arc<BTreeSet<String>>) {
        let mut inner = self.inner.write();
        if inner.revocations.len() >= FOOTPRINTS {
            inner.revocations.pop_front();
        }
        inner.revocations.push_back((head, revoked));
    }

    /// Note a scan of a head's revocations from its tree.
    #[cfg(test)]
    pub(crate) fn scanned_revocations(&self) {
        self.revocation_scans.fetch_add(1, Ordering::Relaxed);
    }

    /// How many times a head's revocations were scanned from its tree.
    #[cfg(test)]
    pub(crate) fn revocation_scans(&self) -> usize {
        self.revocation_scans.load(Ordering::Relaxed)
    }

    /// Cached committed inductive-rule entities watching `on` if
    /// scanned at `head`.
    pub(crate) fn triggers(&self, on: &Entity, head: &Revision) -> Option<Vec<Entity>> {
        match self.inner.read().triggers.get(on) {
            Some((scanned_at, entities)) if scanned_at == head => Some(entities.clone()),
            _ => None,
        }
    }

    /// Record the committed inductive-rule entities watching `on` at
    /// `head`.
    pub(crate) fn record_triggers(&self, on: Entity, head: Revision, entities: Vec<Entity>) {
        self.inner.write().triggers.insert(on, (head, entities));
    }

    /// Cached committed deductive-rule entities reading `on` if
    /// scanned at `head`.
    pub(crate) fn reads(&self, on: &Entity, head: &Revision) -> Option<Vec<Entity>> {
        match self.inner.read().reads.get(on) {
            Some((scanned_at, entities)) if scanned_at == head => Some(entities.clone()),
            _ => None,
        }
    }

    /// Record the committed deductive-rule entities reading `on` at
    /// `head`.
    pub(crate) fn record_reads(&self, on: Entity, head: Revision, entities: Vec<Entity>) {
        self.inner.write().reads.insert(on, (head, entities));
    }

    /// The cached committed transience verdict for `concept` if
    /// scanned at `head`.
    pub(crate) fn transient(&self, concept: &Entity, head: &Revision) -> Option<bool> {
        match self.inner.read().transient.get(concept) {
            Some((scanned_at, verdict)) if scanned_at == head => Some(*verdict),
            _ => None,
        }
    }

    /// Record the committed transience verdict for `concept` at `head`.
    pub(crate) fn record_transient(&self, concept: Entity, head: Revision, verdict: bool) {
        self.inner
            .write()
            .transient
            .insert(concept, (head, verdict));
    }
}

/// Assemble a [`ConceptRules`] for `concept` from the implicit rule plus
/// the installed rules found across the layers' rule sets.
///
/// `durable` are the rules read (and cached) from each branch's
/// committed tree; `transient` are read fresh from the overlay. Both are
/// already hydrated; this just installs them onto the implicit rule.
///
/// `plan_cache` is the owning branch's shared plan cache, so the
/// per-query re-assembly reuses plans earlier queries computed.
pub(crate) fn assemble(
    concept: &ConceptDescriptor,
    rules: impl IntoIterator<Item = DeductiveRule>,
    plan_cache: PlanCache,
) -> ConceptRules {
    let mut concept_rules = ConceptRules::with_plan_cache(concept, plan_cache);
    for rule in rules {
        concept_rules.install(rule);
    }
    concept_rules
}

/// The heads of `rule` deriving the relation indexed by `on`: each head
/// concluding that relation's attribute concept, whatever type or
/// cardinality the reader declares over it. A rule writing one relation
/// about two entities has two. A rule whose heads cannot be made is refused
/// as it compiles, so none is expected here; the reader of one leaves the rule
/// out, with why.
pub(crate) fn head_onto(
    rule: &DeductiveRule,
    on: &Entity,
) -> Result<Vec<DeductiveRule>, error::RuleError> {
    let heads = rule.heads().map_err(|error| error::RuleError::IllTyped {
        reason: format!("rule head: {error}"),
    })?;
    Ok(heads
        .into_iter()
        .filter(|head| Reach::of(head.field.the()).on_entity() == Some(on.clone()))
        .map(|head| head.rule)
        .collect())
}

// Re-export a shared cache handle type alias for the branch to hold.
pub(crate) type SharedRuleCache = Arc<RuleCache>;

#[cfg(test)]
mod tests {

    use super::*;
    use dialog_query::session::{ProgramAnalysis, QuarantineReason};

    /// The ancestor closure only works if the engine notices the
    /// rule's self-reference and routes evaluation through the
    /// fixpoint — a rules-shape regression here would surface as
    /// unbounded top-down recursion at query time.
    #[test]
    fn it_builds_recursive_ancestor_rules() {
        let ancestor = <schema::RevisionAncestor as Descriptor<ConceptDescriptor>>::descriptor();
        let entity = ancestor.this();
        let rules = builtin(&entity);
        assert_eq!(rules.len(), 2, "the base rule and the inductive step");
        // The analysis keys an attribute concept by its relation, where
        // every read of it meets.
        let node = ProgramAnalysis::node(ancestor);
        let bundle = assemble(ancestor, rules, PlanCache::default());
        let analysis = ProgramAnalysis::analyze([(&node, &bundle)]);
        assert!(
            analysis.is_recursive(&node),
            "the step rule's self-reference makes the concept recursive"
        );
    }

    /// A body a writer stores under many entities is refused under each,
    /// and each refusal is remembered under its own key. Those keys hash
    /// apart, so the entries do not share a bucket, however many there
    /// are: the hash covers the entity, not the body alone.
    #[test]
    fn it_keeps_one_body_under_many_entities_in_buckets_of_their_own() {
        use std::hash::{BuildHasher, BuildHasherDefault, DefaultHasher};

        let cache = RuleCache::default();
        let bytes = Value::Bytes(vec![0xff, 0x00]);
        let hasher = BuildHasherDefault::<DefaultHasher>::default();
        let mut hashes = BTreeSet::new();
        for index in 0..256 {
            let entity: Entity = format!("rule:forged-{index}").parse().expect("an entity");
            assert!(cache.judged(&entity, &bytes).is_err());
            assert!(
                cache.failure(&entity, &bytes).is_some(),
                "a refused verdict is remembered under its entity"
            );
            hashes.insert(hasher.hash_one(BodyKey::of(&entity, &bytes)));
        }
        assert_eq!(hashes.len(), 256, "every entity's key hashes apart");
    }

    /// The rule facts of a line whose rules root is `seed` throughout.
    fn key(seed: u8) -> RuleKey {
        RuleKey {
            lines: vec![Some([seed; 32])],
            overlays: Vec::new(),
            staged: Vec::new(),
            only: None,
            earlier: None,
        }
    }

    /// `rule:{name}` set aside for going round a cycle.
    fn aside(name: &str) -> Quarantine {
        let rule: Entity = format!("rule:{name}").parse().expect("an entity");
        Quarantine {
            held: vec![rule.clone()],
            rule,
            concept: "concept:cycle".parse().expect("an entity"),
            reason: QuarantineReason::Cycle {
                cycle: Vec::new(),
                tested: None,
            },
        }
    }

    /// A concept and a rule set of it.
    fn rule_set() -> (ConceptDescriptor, ConceptRules) {
        let concept = <schema::RevisionAncestor as Descriptor<ConceptDescriptor>>::descriptor();
        let rules = assemble(concept, Vec::new(), PlanCache::default());
        (concept.clone(), rules)
    }

    /// Two readers met a cycle having both begun at one epoch. The first
    /// to tell sets its rule aside and moves the epoch. The second chose
    /// among rule sets that still held that rule: nothing of its choice
    /// is set aside, and it is told the rules moved rather than that it
    /// has no rule to set aside. A rule already aside under an epoch
    /// that stands is not set aside twice.
    #[test]
    fn it_sets_aside_only_the_choice_of_a_reader_that_began_at_this_epoch() {
        let cache = RuleCache::default();
        let began = cache.learned_epoch();
        assert_eq!(cache.learn(key(1), aside("newest"), began), Learned::Aside);
        assert_ne!(cache.learned_epoch(), began, "the epoch moved");
        assert_eq!(
            cache.learn(key(1), aside("next-newest"), began),
            Learned::Moved,
            "a reader that began before chooses nothing"
        );
        assert_eq!(cache.learned(&key(1)), vec![aside("newest")]);
        let stands = cache.learned_epoch();
        assert_eq!(cache.learn(key(1), aside("newest"), stands), Learned::Known);
        assert_eq!(cache.learned_epoch(), stands, "nothing changed");
        assert_eq!(cache.learned(&key(1)), vec![aside("newest")]);
    }

    /// A run that began before a rule was set aside reads every rule set
    /// with the rule still in it: it is told the rules set aside by the
    /// epoch it began at, and is served no rule set recorded since, which
    /// is without the rule. A run that reads one concept's rules with the
    /// rule and another's without sees no cycle and answers as if the
    /// rule derived nothing.
    #[test]
    fn it_tells_a_run_the_rules_set_aside_by_the_epoch_it_began_at() {
        let cache = RuleCache::default();
        let (concept, rules) = rule_set();
        let began = cache.learned_epoch();
        cache.record_bundle(
            concept.clone(),
            key(1),
            rules.clone(),
            Vec::new(),
            None,
            began,
        );
        assert!(cache.bundle(&concept, &key(1), began).is_some());
        assert_eq!(cache.learn(key(1), aside("newest"), began), Learned::Aside);
        let moved = cache.learned_epoch();
        cache.record_bundle(concept.clone(), key(1), rules, Vec::new(), None, moved);

        assert_eq!(cache.learned_at(&key(1), began), Vec::new());
        assert!(
            cache.bundle(&concept, &key(1), began).is_none(),
            "a run that began before is not served the set without the rule"
        );
        assert_eq!(cache.learned_at(&key(1), moved), vec![aside("newest")]);
        assert!(cache.bundle(&concept, &key(1), moved).is_some());

        assert_eq!(
            cache.learn(key(1), aside("next-newest"), moved),
            Learned::Aside
        );
        assert_eq!(
            cache.learned_at(&key(1), moved),
            vec![aside("newest")],
            "nor told a rule set aside since"
        );
        assert_eq!(
            cache.learned_at(&key(1), cache.learned_epoch()),
            vec![aside("newest"), aside("next-newest")]
        );
    }

    /// A rule set assembled while a reader set a rule aside may hold that
    /// rule: it is not recorded, so no later read is served it. One
    /// assembled since is.
    #[test]
    fn it_records_no_rule_set_assembled_while_a_rule_was_set_aside() {
        let cache = RuleCache::default();
        let (concept, rules) = rule_set();
        let began = cache.learned_epoch();
        assert_eq!(cache.learn(key(1), aside("newest"), began), Learned::Aside);
        cache.record_bundle(
            concept.clone(),
            key(1),
            rules.clone(),
            Vec::new(),
            None,
            began,
        );
        assert!(
            cache
                .bundle(&concept, &key(1), cache.learned_epoch())
                .is_none(),
            "a set assembled across the change is not kept"
        );
        cache.record_bundle(
            concept.clone(),
            key(1),
            rules,
            Vec::new(),
            None,
            cache.learned_epoch(),
        );
        assert!(
            cache
                .bundle(&concept, &key(1), cache.learned_epoch())
                .is_some()
        );
    }

    /// Read the states of one line in turn, each by the seed of its rule
    /// facts: which reads assembled a rule set, and the states whose set is
    /// kept after.
    fn read_states(states: &[u8]) -> (Vec<bool>, Vec<u8>) {
        let cache = RuleCache::default();
        let (concept, rules) = rule_set();
        let assembled = states.iter().map(|state| {
            let missed = cache.bundle(&concept, &key(*state), 0).is_none();
            if missed {
                let (concept, rules) = (concept.clone(), rules.clone());
                cache.record_bundle(concept, key(*state), rules, Vec::new(), None, 0);
            }
            missed
        });
        let assembled = assembled.collect();
        assert_eq!(cache.spellings(&concept.this()), 1);
        let kept = (0..8).filter(|state| cache.bundle(&concept, &key(*state), 0).is_some());
        (assembled, kept.collect())
    }

    /// A line whose rules change and that is read at its head alone keeps
    /// one rule set, its newest. Where it held two, for a snapshot nothing
    /// reads any more, it is back to one after two changes.
    #[test]
    fn it_keeps_one_rule_set_for_a_head_whose_rules_change() {
        assert_eq!(read_states(&[0, 0, 1]).1, [1]);
        assert_eq!(read_states(&[0, 1, 1, 2, 2, 3]).1, [3]);
        assert_eq!(read_states(&[0, 1, 0, 1, 0, 2]).1, [0, 2]);
        assert_eq!(read_states(&[0, 1, 0, 1, 0, 2, 2, 3]).1, [3]);
        assert_eq!(read_states(&[0, 1, 0, 1, 2, 2, 3]).1, [3]);
    }

    /// A state read again after a newer one took its place keeps its rule
    /// set beside it, and never more than two are kept.
    #[test]
    fn it_keeps_the_rule_set_of_a_state_read_again() {
        let (assembled, kept) = read_states(&[0, 1, 0, 1, 0, 1]);
        assert_eq!(assembled, [true, true, true, false, false, false]);
        assert_eq!(kept, [0, 1]);
        assert_eq!(read_states(&[0, 1, 2, 0, 1, 2]).1.len(), 2);
    }

    /// A snapshot, here state 0, read after each change of the head's rules
    /// assembles its set twice at most: at its first read, and at its first
    /// after a newer state took its place.
    #[test]
    fn it_keeps_the_rule_set_of_a_snapshot_while_the_head_changes() {
        let (assembled, kept) = read_states(&[1, 0, 2, 0, 3, 0, 4, 0, 5, 0]);
        let of_snapshot: Vec<bool> = assembled.into_iter().skip(1).step_by(2).collect();
        assert_eq!(of_snapshot, [true, true, false, false, false]);
        assert_eq!(kept, [0, 5]);
    }

    /// A rule set recorded for a state that already has one, as two reads
    /// assembling it at once do, takes the place of that one alone.
    #[test]
    fn it_replaces_only_the_rule_set_of_the_same_state() {
        let cache = RuleCache::default();
        let (concept, rules) = rule_set();
        for state in [0, 1, 0, 0, 1] {
            let (concept, rules) = (concept.clone(), rules.clone());
            cache.record_bundle(concept, key(state), rules, Vec::new(), None, 0);
        }
        for state in [0, 1] {
            assert!(cache.bundle(&concept, &key(state), 0).is_some());
        }
    }

    /// A spelling past [`SPELLINGS`] takes the place of the one longest
    /// without a new set, every set of it with it, and no other's.
    #[test]
    fn it_drops_the_spelling_longest_without_a_new_rule_set() {
        let cache = RuleCache::default();
        let (_, rules) = rule_set();
        let spelling = |at: usize| -> ConceptDescriptor {
            let field = serde_json::json!({ "the": "doc/title", "as": "text:" });
            let with = serde_json::json!({ (format!("name-{at}")): field });
            serde_json::from_value(serde_json::json!({ "with": with })).expect("a concept")
        };
        assert_eq!(spelling(0).this(), spelling(1).this());
        let record = |at, seed| {
            let rules = rules.clone();
            cache.record_bundle(spelling(at), key(seed), rules, Vec::new(), None, 0);
        };
        for seed in [0, 1, 0] {
            for at in 0..SPELLINGS {
                record(at, seed);
            }
        }
        record(0, 1);
        record(SPELLINGS, 0);
        let kept = |at| [0, 1].map(|seed| cache.bundle(&spelling(at), &key(seed), 0).is_some());
        assert_eq!(kept(0), [true, true]);
        assert_eq!(kept(1), [false, false]);
        for at in 2..SPELLINGS {
            assert_eq!(kept(at), [true, true]);
        }
        assert_eq!(kept(SPELLINGS), [true, false]);
        assert_eq!(cache.spellings(&spelling(0).this()), SPELLINGS);
    }

    /// What is set aside is kept for a few sets of rule facts. When the
    /// oldest is forgotten, the rule sets assembled under it go too: they
    /// are without a rule no read under those rule facts is told of any
    /// more, and the next read assembles them again, meets the cycle and
    /// sets the rule aside again.
    #[test]
    fn it_drops_the_rule_sets_of_the_rule_facts_it_forgets() {
        let cache = RuleCache::default();
        let (concept, rules) = rule_set();
        for seed in 0..SPELLINGS as u8 {
            let epoch = cache.learned_epoch();
            assert_eq!(
                cache.learn(key(seed), aside("newest"), epoch),
                Learned::Aside
            );
        }
        cache.record_bundle(
            concept.clone(),
            key(0),
            rules,
            Vec::new(),
            None,
            cache.learned_epoch(),
        );
        assert!(
            cache
                .bundle(&concept, &key(0), cache.learned_epoch())
                .is_some()
        );
        assert_eq!(cache.learned(&key(0)), vec![aside("newest")]);

        let epoch = cache.learned_epoch();
        assert_eq!(
            cache.learn(key(SPELLINGS as u8), aside("newest"), epoch),
            Learned::Aside
        );
        assert_eq!(
            cache.learned(&key(0)),
            Vec::new(),
            "the oldest is forgotten"
        );
        assert!(
            cache
                .bundle(&concept, &key(0), cache.learned_epoch())
                .is_none(),
            "and its rule sets with it"
        );
        assert_eq!(cache.learned(&key(1)), vec![aside("newest")]);
    }
}
