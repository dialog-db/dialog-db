//! Why a rule a branch holds is not evaluated: a rule that did not
//! compile here.
//!
//! A rule installed through the API compiles before it is written, so a
//! rule that does not compile reaches a branch only from elsewhere: a
//! replica on another release, another implementation, or a writer of
//! raw `dialog.rule/*` facts. Such a rule works as if it were not there,
//! and is answered under `dialog.rule/error` with its [`RuleError`].
//!
//! Most kinds are the rule's own, fixed for its bytes under this
//! release; a cycle depends on which other rules the branch holds, and
//! lifts once a rule of the cycle is retracted
//! ([`RuleError::depends_on_other_rules`]).

use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fmt::{Display, Formatter, Result as FmtResult};
use std::sync::LazyLock;

use dialog_corpus::MAX_DEPTH;
use dialog_corpus::tree::{is_reserved, is_withheld_from_rules};
use dialog_corpus::{
    Cardinality, Change, Changes, DialogCorpusError, Entity, Fact, Relation, Selector,
    Statement as _, Update as _, Value,
};
use dialog_query::attribute::The;
use dialog_query::concept::query::growth::{MAX_JOINED, MAX_MADE, MAX_MADE_OF_ONE, MAX_WEIGHT};
use dialog_query::definition::syntax::{SyntaxRule, SyntaxRuleError};
use dialog_query::definition::{LowerError, Lowered, NamedDefinition, NamedError, Place, VERSION};
use dialog_query::notation::{fold, is_laid_only};
use dialog_query::rule::Write;
use dialog_query::rule::body::{BodyError, FORMAT, Stamp};
use dialog_query::session::{
    Absence, Deepening, FactDetail, ProgramAnalysis, Quarantine, QuarantineReason, SelfTest, Tested,
};
use dialog_query::types::Type;
use dialog_query::{ConceptDescriptor, DeductiveRule, InductiveRule, Term};

use crate::placement::{declaration, is_discovery, refuse_layered_declarations};
use crate::placement::{is_channel, is_layer, is_session};
use crate::repository::branch::transaction::Withdrawn;
use crate::rules::layer_names::{Head, Naming, each_layer_named};
use crate::rules::{derives_attr, is_body, operator_attr, reads_attr, source, source_attr};
use crate::{CommitError, Ephemeral, RuleCache, Staged};
use dialog_query::rule::source::{SourceMap, body_variables, mapped, maps_at, names_attr};
use dialog_query::rule::statement::{index_attrs, on_entity, reads_entities};

/// Why a rule a branch holds is not evaluated there.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RuleError {
    /// The body is in a format older than this release writes, and is
    /// no rule here as it stands: it does not decode, or it decodes to a
    /// rule whose identity is not the entity it is stored under (a rule
    /// of format 4 or 5, whose identity moved when this release began
    /// hashing a rule's writes). `Branch::migrate` rewrites it,
    /// but one it leaves as it is, which its author has to write again:
    /// `dialog.rule/error` says which, and why.
    Older {
        /// The format the body names.
        format: u64,
    },
    /// The body is in a format newer than this release reads: a newer
    /// release reads it.
    Newer {
        /// The format the body names.
        format: u64,
    },
    /// The body is a rule, stored under an entity it does not hash to.
    Forged,
    /// Another body stands under the entity of a rule this release reads:
    /// it is set aside, and the rule answers by its own body as if the
    /// other were not there.
    Beside {
        /// Why the other body is no rule there.
        reason: Box<RuleError>,
    },
    /// The bytes decode to no rule body.
    Undecodable {
        /// Why they do not.
        reason: String,
    },
    /// The body decodes and does not compile: the analysis refuses it.
    IllTyped {
        /// What the analysis refused.
        reason: String,
    },
    /// The rule is deductive and concludes an attribute of the reserved
    /// `dialog.` namespace an application may not write
    /// ([`dialog_corpus::tree::is_reserved`]): what it concludes every
    /// reader of the relation would see, a branch's reports of its rules
    /// (`dialog.rule/invalid`) among them, so it answers nothing. So is
    /// a rule concluding the relation of a fold it is not
    /// ([`dialog_query::notation::fold`]).
    Reserved {
        /// The attribute it concludes.
        attribute: String,
    },
    /// A deduction names a channel as the destination of a conclusion.
    ChannelConclusion {
        /// The channel named by the head.
        layer: Entity,
    },
    /// A deduction names as the destination of a conclusion what is no layer:
    /// a blank, an entity under no layer's scheme, or a variable its body
    /// binds to no entity, so the rule would conclude nothing
    /// ([`DeductiveRule::misplaced`](dialog_query::DeductiveRule::misplaced)).
    Placed {
        /// What the head names: a blank, an entity, or, for a variable,
        /// the variable as its author wrote it, `?layer`. A stored body
        /// is a rule's canonical spelling, which keeps no name its author
        /// wrote (`?~1`), so the written name is read from the source map
        /// kept beside the rule, on every way a rule reaches this check (a
        /// commit, a query it is laid over, a peer). A rule with no map
        /// (one decoded from its body, or stored by an earlier release)
        /// is said in its stored names.
        layer: String,
    },
    /// The rule needs a relation derived (see
    /// [`DeductiveRule::needing`](dialog_query::DeductiveRule::needing)),
    /// and no rule the branch holds derives it: a rule the notation stores
    /// beside it, say, that a peer removed. It is set aside rather than
    /// read as if the relation held nothing, and lifts once a rule
    /// deriving the relation is installed again.
    Needs {
        /// The relation needed.
        relation: String,
    },
    /// The rule needs a relation derived that its body does not read by
    /// name: a commit writing one is refused, and so is a read it is laid
    /// over. What a rule derives is what brings such a rule into force, and
    /// it is found by what it reads. One a peer wrote is set aside.
    NeedsUnread {
        /// The relation needed.
        relation: String,
    },
    /// The rule needs a relation derived and reads it, and no
    /// `dialog.rule/reads` fact of it says so: a peer wrote the rule and
    /// not the fact, or it has not arrived. What derives the relation does
    /// not find the rule, so it is set aside until the fact is there.
    NeedsUnlisted {
        /// The relation needed.
        relation: String,
    },
    /// The rule compiles, and closes a cycle through an absence test with
    /// the other rules the branch holds, which has no stratified meaning:
    /// the program analysis sets it aside.
    Cycle {
        /// The concept the rule concludes.
        concept: Entity,
        /// The concepts of the cycle it closed, sorted.
        cycle: Vec<Entity>,
    },
    /// The rule closes a cycle through an absence test, with the other
    /// rules the branch holds or by itself, that puts the value it reads in
    /// a map or a list and reads what it put there, a level deeper each
    /// time round. A commit writing it is refused, for the first of its
    /// rules, by identity, over which reads would set a rule of such a cycle
    /// aside that they do not already. Whether the keys it is put under are
    /// those it is read from is not looked at. One a peer wrote is set aside
    /// as any rule of a cycle is ([`RuleError::Cycle`]).
    ///
    /// A cycle that makes no value deeper, or does through a formula, is
    /// refused as any other is ([`RuleError::Closes`]).
    Deepens {
        /// The concept the rule concludes.
        concept: Entity,
        /// The relation the value goes round through, the least where there
        /// are several.
        relation: Entity,
        /// The relations of the cycle, sorted.
        cycle: Vec<Entity>,
        /// The rules held that move the value round with it, sorted: the
        /// cycle may go through one the author no longer has the text of,
        /// such as an earlier version of a view. None where the rules
        /// written close it among themselves.
        by: Vec<Entity>,
    },
    /// The rule closes a cycle through an absence test, with the other rules
    /// the branch holds or by itself: a rule of the cycle reads what the
    /// cycle concludes under an `unless`, if it is there, in a fold, or for
    /// the one value it decides on. A commit writing it is refused, for the
    /// first of its rules, by identity, over which reads would set a rule
    /// aside that they do not already. One a peer wrote is set aside
    /// ([`RuleError::Cycle`]).
    Closes {
        /// The concept the rule concludes.
        concept: Entity,
        /// The concepts of the cycle, sorted.
        cycle: Vec<Entity>,
        /// The plainest absence test of the cycle.
        tested: Option<Tested>,
    },
    /// The rule tests, under `unless`, for what it concludes itself, so what
    /// it concludes of `relation` would take away what it just gave: every
    /// program sets its head of it aside, whatever other rules it holds
    /// ([`ProgramAnalysis::tests_itself`](dialog_query::session::ProgramAnalysis::tests_itself)).
    /// A commit writing one is refused. One a peer wrote is set aside as any
    /// rule of a cycle is ([`RuleError::Cycle`]), and writing it again
    /// refuses nothing.
    TestsItself {
        /// The relation it concludes and tests for.
        relation: String,
        /// The relations its `unless` reads.
        unless: Vec<String>,
    },
    /// The rule compiles, and a read went round a cycle through it and
    /// the other rules the branch holds that the program analysis did
    /// not see: the read would have descended without end, so the rule
    /// is set aside from then on, as the analysis sets a rule of a cycle
    /// it sees aside.
    ReadsItself {
        /// The concept the rule concludes.
        concept: Entity,
        /// The concepts the read went round, sorted.
        cycle: Vec<Entity>,
    },
    /// The rule compiles, and the last read of the recursion it is part of
    /// left it out, and answered what the other rules derive: with it the
    /// recursion made or joined more rows than a read may (`MAX_MADE` in all,
    /// `MAX_MADE_OF_ONE` about one thing, `MAX_JOINED`), as one without end
    /// does. It lifts once a read finds that the recursion ends with it.
    Unsettled {
        /// The concept the rule concludes.
        concept: Entity,
        /// The concepts of the recursion, sorted.
        cycle: Vec<Entity>,
    },
    /// The rule compiles, and with the other rules the branch holds it
    /// puts a relation on a cycle of rules that the cycle concludes or
    /// reads under two types (integer and float are two here). A cycle's
    /// rules are evaluated together, one table a relation, so a relation
    /// on a cycle takes one type. A commit causing it is refused: one
    /// after which the cycle has two types, one of them new to it
    /// ([`TypedCycle::caused`](dialog_query::session::TypedCycle::caused)).
    /// The rule refused is the first of the commit's, by identity, that
    /// causes it beside those before it. A rule held that reads leave out
    /// of a cycle typed twice counts for nothing there. A commit bringing a
    /// rule that reads would leave out of such a cycle, for any relation it
    /// concludes, is refused as well, for that rule. Otherwise one there already, from a peer
    /// or an older release, refuses no commit: each rule of it whose install gave the
    /// cycle a second type is set aside
    /// ([`QuarantineReason::TypedRecursion`]). The relation named is the
    /// least such relation by name; none of what is named depends on the
    /// order the rules arrived in or on how their premises and variables
    /// are spelled.
    ///
    /// The limit counts every rule concluding into the cycle's relation,
    /// one reading nothing on the cycle included: the fixpoint's join
    /// binds a member table's rows without checking their type. Issue
    /// #1200 (type-check the recursive fixpoint's join) lifts it.
    TypedRecursion {
        /// The concept the rule concludes.
        concept: Entity,
        /// The relation the cycle types twice.
        relation: Entity,
        /// The concepts of the cycle, sorted.
        cycle: Vec<Entity>,
        /// The lesser, by the fixed order of types, of the two types
        /// named: of a rule set aside, the two least the cycle gives the
        /// relation; of a commit refused, the least it adds and the least
        /// other.
        expected: Type,
        /// The greater of the two.
        found: Type,
        /// Of a rule refused, the rules held that it is refused for though
        /// they answer nothing here, by the entity each is stored under:
        /// one waiting for a relation that the refused rules derive, or
        /// one set aside for a cycle through an absence test. With these
        /// uninstalled the refused rules are accepted. Empty where rules
        /// that answer are enough to refuse it, and of a rule set aside.
        beside: Vec<Entity>,
    },
    /// The rule compiles, and it or another the branch holds is on a cycle of
    /// the rules held and asks of a relation of that cycle what the rows of a
    /// cycle do not keep: a fact's cause, one of them picked, or whether they
    /// were deduced. No read of what that rule concludes could answer. The last
    /// installed of the cycle is set aside, and the others answer without it.
    Unkept {
        /// The concept the rule concludes.
        concept: Entity,
        /// The relation read.
        relation: Entity,
        /// What is asked of it.
        asked: FactDetail,
        /// The concepts of the relation's cycle, sorted.
        cycle: Vec<Entity>,
        /// The identities the rule that asks is held under, sorted: one, unless
        /// rules held apart have one head. None where the rule refused or set
        /// aside is the one that asks.
        by: Vec<Entity>,
    },
    /// The rule is about syntax and of a version newer than this release
    /// reads: a newer release reads it.
    NewerDefinition {
        /// The version.
        version: u64,
    },
    /// The definition is not in its canonical form, so another entity names
    /// the rule it says.
    Uncanonical,
    /// What is stored as a definition says nothing of syntax. Every other
    /// rule is stored as a rule body.
    NotAboutSyntax,
    /// A rule about syntax reads a form by a pattern that names no operator.
    NoOperator,
    /// A rule about syntax is for an operator that is Dialog-DB's own: one
    /// with no namespace, or of a namespace the notation keeps, `view/html`.
    DialogOperator {
        /// The operator.
        operator: String,
    },
    /// A rule about syntax reads no form and nothing an author's rule
    /// concludes, and concludes nothing one reads, so nothing leads to it.
    Unfound,
    /// A rule about syntax is written into a layer, where no compile looks.
    SyntaxInLayer {
        /// The layer.
        layer: Entity,
    },
    /// The index facts beside a rule about syntax are not what the rule says.
    /// The rule stands by its value: one `missing` is a way to the rule that
    /// does not lead there, and one `beyond` leads to a rule it does not
    /// concern. A commit writes neither.
    Misindexed {
        /// The facts the rule is found by and that are not there.
        missing: Vec<String>,
        /// The facts there that the rule does not say.
        beyond: Vec<String>,
    },
    /// The rule about syntax is on a cycle of rules through an `unless` or a
    /// fold: what it concludes rests on it not being concluded. The newest rule
    /// of the cycle is set aside while the others are held.
    SyntaxCycle {
        /// The relations of the cycle.
        cycle: Vec<String>,
    },
    /// Two rules about syntax cannot be used together: one concludes a fold as
    /// the relation, and the other reads it under an `unless`, by a pattern of
    /// its value or into a fold of its own, which the notation's driver does
    /// not evaluate yet. The newer of them is set aside.
    ReadsGathered {
        /// The relation.
        relation: String,
    },
    /// An index names the entity as a rule about syntax, and it holds none.
    Absent,
}

impl From<SyntaxRuleError> for RuleError {
    fn from(error: SyntaxRuleError) -> Self {
        match error {
            SyntaxRuleError::Named(NamedError::Newer { version }) => {
                RuleError::NewerDefinition { version }
            }
            SyntaxRuleError::Named(NamedError::Forged { .. }) => RuleError::Forged,
            SyntaxRuleError::Named(NamedError::Uncanonical) => RuleError::Uncanonical,
            SyntaxRuleError::NotAboutSyntax => RuleError::NotAboutSyntax,
            SyntaxRuleError::Reserved { relation } => RuleError::Reserved {
                attribute: relation,
            },
            SyntaxRuleError::NoOperator => RuleError::NoOperator,
            SyntaxRuleError::DialogOperator { operator } => RuleError::DialogOperator { operator },
            SyntaxRuleError::Unfound => RuleError::Unfound,
            unread @ (SyntaxRuleError::Unknown { .. }
            | SyntaxRuleError::Named(_)
            | SyntaxRuleError::Canonical(_)) => RuleError::Undecodable {
                reason: unread.to_string(),
            },
        }
    }
}

/// The rule about syntax stored as `value` under `entity`, or why there is
/// none: [`RuleError::NotAboutSyntax`] where it is a rule over facts, which
/// takes no part in a compile.
pub(crate) fn judge_syntax(entity: &Entity, value: &Value) -> Result<SyntaxRule, RuleError> {
    let named = NamedDefinition::read(entity, value).map_err(SyntaxRuleError::Named)?;
    if !named.definition().is_about_syntax() {
        return Err(RuleError::NotAboutSyntax);
    }
    Ok(SyntaxRule::read(entity, value)?)
}

/// How the index facts among `facts`, all of the entity of `rule`, differ from
/// what `rule` is found by. `None` where they do not.
pub(crate) fn misindexed<'f>(
    rule: &SyntaxRule,
    facts: impl IntoIterator<Item = (&'f Relation, &'f Value)>,
) -> Option<RuleError> {
    let indexes = [operator_attr(), derives_attr(), reads_attr()];
    let said = |the: &Relation, is: &Value| match is {
        Value::Entity(key) => format!("{the} {key}"),
        other => format!("{the} {other:?}"),
    };
    let says: BTreeSet<String> = (rule.facts().iter())
        .filter(|(the, _)| indexes.contains(the))
        .map(|(the, is)| said(the, is))
        .collect();
    let held: BTreeSet<String> = (facts.into_iter())
        .filter(|(the, _)| indexes.contains(the))
        .map(|(the, is)| said(the, is))
        .collect();
    (says != held).then(|| RuleError::Misindexed {
        missing: says.difference(&held).cloned().collect(),
        beyond: held.difference(&says).cloned().collect(),
    })
}

impl RuleError {
    /// Whether this refuses the body that is the entity's own, for what
    /// it concludes, and not a body that is none of the entity's.
    pub(crate) fn of_own_body(&self) -> bool {
        matches!(
            self,
            RuleError::Reserved { .. }
                | RuleError::ChannelConclusion { .. }
                | RuleError::Placed { .. }
                | RuleError::NotAboutSyntax
                | RuleError::NoOperator
                | RuleError::DialogOperator { .. }
                | RuleError::Unfound
                | RuleError::Misindexed { .. }
        )
    }

    /// How near the body this refuses is to being the entity's rule: the
    /// entity's own, refused for what it concludes, before one in another
    /// format, which an upgrade or a newer release may read as the rule,
    /// before one that is none of the entity's.
    pub(crate) fn nearness(&self) -> u8 {
        match self {
            own if own.of_own_body() => 2,
            RuleError::Older { .. }
            | RuleError::Newer { .. }
            | RuleError::NewerDefinition { .. } => 1,
            _ => 0,
        }
    }

    /// The kind, as the diagnostic under `dialog.rule/error` begins.
    pub fn code(&self) -> &'static str {
        match self {
            RuleError::Older { .. } => "older",
            RuleError::Deepens { .. } => "deepens",
            RuleError::Closes { .. } => "closes-cycle",
            RuleError::Newer { .. } => "newer",
            RuleError::Forged => "forged",
            RuleError::Beside { .. } => "beside",
            RuleError::Undecodable { .. } => "undecodable",
            RuleError::IllTyped { .. } => "ill-typed",
            RuleError::Reserved { .. } => "reserved",
            RuleError::ChannelConclusion { .. } => "channel-conclusion",
            RuleError::Placed { .. } => "placed",
            RuleError::Needs { .. } => "needs",
            RuleError::NeedsUnread { .. } => "needs-unread",
            RuleError::NeedsUnlisted { .. } => "needs-unlisted",
            RuleError::Cycle { .. } => "cycle",
            RuleError::TestsItself { .. } => "tests-itself",
            RuleError::ReadsItself { .. } => "reads-itself",
            RuleError::Unsettled { .. } => "unsettled",
            RuleError::TypedRecursion { .. } => "typed-recursion",
            RuleError::Unkept { .. } => "unkept",
            RuleError::NewerDefinition { .. } => "newer",
            RuleError::Uncanonical => "uncanonical",
            RuleError::NotAboutSyntax => "not-about-syntax",
            RuleError::NoOperator => "no-operator",
            RuleError::DialogOperator { .. } => "dialog-operator",
            RuleError::Unfound => "unfound",
            RuleError::SyntaxInLayer { .. } => "syntax-in-layer",
            RuleError::Misindexed { .. } => "misindexed",
            RuleError::SyntaxCycle { .. } => "cycle",
            RuleError::ReadsGathered { .. } => "reads-gathered",
            RuleError::Absent => "absent",
        }
    }

    /// Whether the error depends on what else the branch holds of rules:
    /// a cycle does, and lifts once a rule of it is retracted; so does a
    /// relation needed, once a rule derives it, or once the rule is listed
    /// as reading it; so does a relation a
    /// cycle types twice, once a rule of the cycle or of the other type
    /// is. Every other kind is the rule's own, fixed for its bytes under
    /// this release.
    pub fn depends_on_other_rules(&self) -> bool {
        matches!(
            self,
            RuleError::Cycle { .. }
                | RuleError::Deepens { .. }
                | RuleError::Closes { .. }
                | RuleError::ReadsItself { .. }
                | RuleError::Unsettled { .. }
                | RuleError::TypedRecursion { .. }
                | RuleError::Unkept { .. }
                | RuleError::Needs { .. }
                | RuleError::NeedsUnlisted { .. }
                | RuleError::SyntaxCycle { .. }
                | RuleError::ReadsGathered { .. }
        )
    }

    /// Why `rule`, written, is refused: `reason` is the typed recursion it
    /// causes.
    pub(crate) fn typed_recursion(rule: &DeductiveRule, reason: QuarantineReason) -> Self {
        let (QuarantineReason::Cycle { cycle, .. }
        | QuarantineReason::TypedRecursion { cycle, .. }
        | QuarantineReason::Unkept { cycle, .. }
        | QuarantineReason::Unsettled { cycle }) = &reason;
        RuleError::from(&Quarantine {
            rule: rule.this(),
            held: vec![rule.this()],
            concept: Self::concluded_on(rule, cycle),
            reason,
        })
    }

    /// Why `rule`, written, is refused: it closes `deepening`, with `by`,
    /// the rules held that are part of it.
    pub(crate) fn deepens(rule: &DeductiveRule, deepening: Deepening, by: Vec<Entity>) -> Self {
        let cycle: Vec<Entity> = deepening.cycle.into_iter().collect();
        let concept = Self::concluded_on(rule, &cycle);
        RuleError::Deepens {
            relation: cycle.first().unwrap_or(&concept).clone(),
            concept,
            cycle,
            by,
        }
    }

    /// Why `rule`, written, is refused: it closes `cycle`, which `tested`
    /// reads for absence.
    pub(crate) fn closes(rule: &DeductiveRule, cycle: Vec<Entity>, tested: Option<Tested>) -> Self {
        RuleError::Closes {
            concept: Self::concluded_on(rule, &cycle),
            cycle,
            tested,
        }
    }

    /// Why `rule`, written, is refused where it tests for what it concludes
    /// itself, if it does.
    pub(crate) fn tests_itself(rule: &DeductiveRule) -> Option<Self> {
        let SelfTest { relation, unless } = ProgramAnalysis::tests_itself(rule)?;
        Some(RuleError::TestsItself { relation, unless })
    }

    /// Why `rule`, written, is refused: over it `aside` is set aside, for
    /// asking of a relation on a cycle what no row of it keeps.
    pub(crate) fn unkept(rule: &DeductiveRule, aside: &Quarantine) -> Self {
        let mut refused = RuleError::from(aside);
        if let RuleError::Unkept {
            concept, cycle, by, ..
        } = &mut refused
            && !aside.held.contains(&rule.this())
        {
            if by.is_empty() {
                *by = aside.held.clone();
            }
            *concept = Self::concluded_on(rule, cycle);
        }
        refused
    }

    /// The relation `rule` concludes that is on `cycle`, or the least it
    /// concludes where none is.
    fn concluded_on(rule: &DeductiveRule, cycle: &[Entity]) -> Entity {
        let concluded: BTreeSet<Entity> = rule
            .conclusion()
            .with()
            .iter()
            .map(|(_, field)| ProgramAnalysis::node(&ConceptDescriptor::of_attribute(field)))
            .collect();
        concluded
            .iter()
            .find(|concept| cycle.contains(concept))
            .or(concluded.first())
            .cloned()
            .unwrap_or_else(|| rule.conclusion().this())
    }

    /// This error, naming the rules held that it is refused for though
    /// they answer nothing (`beside` of [`RuleError::TypedRecursion`]).
    pub(crate) fn refused_beside(mut self, held: Vec<Entity>) -> Self {
        if let RuleError::TypedRecursion { beside, .. } = &mut self {
            *beside = held;
        }
        self
    }

    /// Why a rule a read went round a cycle through, which the program
    /// analysis did not see, is set aside.
    pub(crate) fn reads_itself(quarantine: &Quarantine) -> Self {
        // What a read sets aside is a cycle's
        // (`ProgramAnalysis::set_aside_over`).
        let cycle = match &quarantine.reason {
            QuarantineReason::Cycle { cycle, .. }
            | QuarantineReason::TypedRecursion { cycle, .. }
            | QuarantineReason::Unkept { cycle, .. } => cycle.clone(),
            QuarantineReason::Unsettled { .. } => Vec::new(),
        };
        RuleError::ReadsItself {
            concept: quarantine.concept.clone(),
            cycle,
        }
    }

    /// The variable of the stored body this error names, as the body
    /// names it (`~1`): a placed head's variable layer. `None` for every
    /// error naming no variable.
    pub(crate) fn stored_variable(&self) -> Option<&str> {
        match self {
            RuleError::Placed { layer } => layer.strip_prefix('?'),
            _ => None,
        }
    }

    /// This error, the variable it names said as `map` says its author
    /// wrote it ([`dialog_query::rule::source`]): `?~1` becomes `?layer`.
    /// A variable the map does not hold is said as the body names it.
    pub(crate) fn written(self, map: &SourceMap) -> Self {
        match self {
            RuleError::Placed { layer } => {
                let written = layer
                    .strip_prefix('?')
                    .and_then(|stored| map.written(stored))
                    .map(|written| format!("?{written}"));
                RuleError::Placed {
                    layer: written.unwrap_or(layer),
                }
            }
            other => other,
        }
    }

    /// The reason `dialog.rule/invalid` answers for a rule's own error,
    /// spelled as that relation always spelled it: a body that does not
    /// compile reads as undecodable there. `None` for a cycle, a
    /// relation a cycle types twice and a relation needed, which depend
    /// on the other rules and which that relation does not list.
    pub(crate) fn invalid_reason(&self) -> Option<String> {
        match self {
            RuleError::IllTyped { reason } => Some(format!("undecodable: {reason}")),
            RuleError::Cycle { .. }
            | RuleError::Deepens { .. }
            | RuleError::Closes { .. }
            | RuleError::ReadsItself { .. }
            | RuleError::Unsettled { .. }
            | RuleError::TypedRecursion { .. }
            | RuleError::Unkept { .. }
            | RuleError::Needs { .. }
            | RuleError::NeedsUnlisted { .. } => None,
            own => Some(own.to_string()),
        }
    }
}

impl From<&Quarantine> for RuleError {
    fn from(quarantine: &Quarantine) -> Self {
        match &quarantine.reason {
            QuarantineReason::Unkept {
                relation,
                asked,
                cycle,
                by,
            } => RuleError::Unkept {
                concept: quarantine.concept.clone(),
                relation: relation.clone(),
                asked: *asked,
                cycle: cycle.clone(),
                by: by.clone(),
            },
            QuarantineReason::Cycle { cycle, .. } => RuleError::Cycle {
                concept: quarantine.concept.clone(),
                cycle: cycle.clone(),
            },
            QuarantineReason::Unsettled { cycle } => RuleError::Unsettled {
                concept: quarantine.concept.clone(),
                cycle: cycle.clone(),
            },
            QuarantineReason::TypedRecursion {
                relation,
                cycle,
                expected,
                found,
            } => RuleError::TypedRecursion {
                concept: quarantine.concept.clone(),
                relation: relation.clone(),
                cycle: cycle.clone(),
                expected: *expected,
                found: *found,
                beside: Vec::new(),
            },
        }
    }
}

/// What is said of a body beside the rule of its entity, no rule for `reason`.
fn beside(reason: impl Display) -> String {
    format!(
        "another body stored under the rule's entity is set aside, and the rule answers by its \
         own ({reason})"
    )
}

impl RuleError {
    /// The format of the body this is of, where it is one of an earlier
    /// release.
    pub(crate) fn older(&self) -> Option<u64> {
        match self {
            RuleError::Older { format } => Some(*format),
            RuleError::Beside { reason } => reason.older(),
            _ => None,
        }
    }

    /// This, of a body of an earlier release, as `dialog.rule/error` says it:
    /// with what `Branch::migrate` does with the body, which it leaves
    /// for the reason `left`. Any other reads as it is displayed.
    pub(crate) fn advised(&self, left: Option<&str>) -> String {
        match (self, left) {
            (RuleError::Older { format }, None) => format!(
                "{}: the body is in format {format}, which `migrate` stores again as its \
                 definition",
                self.code()
            ),
            (RuleError::Older { format }, Some(why)) => format!(
                "{}: the body is in format {format}, and `migrate` leaves it as it is \
                 ({why}): uninstall the rule and write it again",
                self.code()
            ),
            (RuleError::Beside { reason }, _) => {
                format!("{}: {}", self.code(), beside(reason.advised(left)))
            }
            _ => self.to_string(),
        }
    }
}

/// `concept` as a message names it: a relation by its own name, and a keyed
/// collection, `on:<domain>/_symbol`, as every relation of its domain.
fn named(concept: &Entity) -> String {
    let name = concept.to_string();
    let Some(relation) = name.strip_prefix("on:") else {
        return name;
    };
    let mut halves = ["/_symbol", "/_position"].into_iter();
    match halves.find_map(|half| relation.strip_suffix(half)) {
        Some(domain) => format!("{domain}/*"),
        None => relation.to_string(),
    }
}

impl Display for RuleError {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        write!(f, "{}: ", self.code())?;
        match self {
            RuleError::Older { format } => write!(
                f,
                "the body is in format {format}, of an earlier release, and `dialog.rule/error` \
                 says what `migrate` does with it"
            ),
            RuleError::Newer { format } => write!(
                f,
                "the body is in format {format}, and this release reads up to {FORMAT}"
            ),
            RuleError::Forged => {
                f.write_str("the body does not hash to the identity it is stored under")
            }
            RuleError::Beside { reason } => write!(f, "{}", beside(reason)),
            RuleError::Undecodable { reason } | RuleError::IllTyped { reason } => {
                f.write_str(reason)
            }
            RuleError::NewerDefinition { version } => write!(
                f,
                "the rule is of version {version}, and this release reads up to {VERSION}"
            ),
            RuleError::Uncanonical => f.write_str(
                "the definition is not in its canonical form, so its entity names no rule",
            ),
            RuleError::NotAboutSyntax => write!(f, "{}", SyntaxRuleError::NotAboutSyntax),
            RuleError::NoOperator => write!(f, "{}", SyntaxRuleError::NoOperator),
            RuleError::DialogOperator { operator } => {
                let operator = operator.clone();
                write!(f, "{}", SyntaxRuleError::DialogOperator { operator })
            }
            RuleError::Unfound => write!(f, "{}", SyntaxRuleError::Unfound),
            RuleError::SyntaxInLayer { layer } => write!(
                f,
                "a rule about syntax is written into {layer}, and a compile reads such rules \
                 from the branch alone"
            ),
            RuleError::Misindexed { missing, beyond } => {
                f.write_str("the facts the rule is found by are not what it says")?;
                if !missing.is_empty() {
                    write!(f, "; not there: {}", missing.join(", "))?;
                }
                if !beyond.is_empty() {
                    write!(f, "; not of this rule: {}", beyond.join(", "))?;
                }
                Ok(())
            }
            RuleError::SyntaxCycle { cycle } => write!(
                f,
                "the rule closes a cycle through {} with an absence test or a fold, so each rule \
                 of the cycle is set aside",
                cycle.join(" ")
            ),
            RuleError::ReadsGathered { relation } => write!(
                f,
                "a rule with a fold concludes :{relation}, and another reads it under an \
                 `unless`, by a pattern or into a fold, which is not supported yet: the newer \
                 of the two is set aside"
            ),
            RuleError::Absent => {
                f.write_str("an index names it as a rule about syntax, and it holds none")
            }
            RuleError::Reserved { attribute } => write!(
                f,
                "the rule concludes {attribute}, which Dialog-DB keeps for itself, so it answers \
                 nothing"
            ),
            RuleError::ChannelConclusion { layer } => {
                write!(f, "the rule concludes a fact in {layer}, a channel")
            }
            RuleError::Placed { layer } => {
                write!(f, "the rule concludes a fact in {layer}, which is no layer")
            }
            RuleError::NeedsUnread { relation } => write!(
                f,
                "the rule needs {relation} derived and does not read it by name: read it in \
                 the rule's body, or leave it out of what the rule needs"
            ),
            RuleError::NeedsUnlisted { relation } => write!(
                f,
                "the rule needs {relation} derived, and no dialog.rule/reads fact lists it as \
                 reading it, so the rule is set aside"
            ),
            RuleError::Needs { relation } => write!(
                f,
                "the rule reads {relation}, which only a rule derives, and no rule here \
                 derives it, so the rule is set aside"
            ),
            RuleError::Cycle { concept, cycle } => {
                write!(f, "concluding {concept} closes a cycle through")?;
                for concept in cycle {
                    write!(f, " {concept}")?;
                }
                f.write_str(" with an absence test, so the rule is set aside")
            }
            RuleError::Unkept {
                relation,
                asked,
                cycle,
                by,
                ..
            } => {
                let who = match by.is_empty() {
                    true => "the rule",
                    false => "a rule stored here",
                };
                write!(
                    f,
                    "{who} asks of {relation} {asked}, and {relation} is derived on a cycle of \
                     rules, whose rows do not keep it, so nothing that rule concludes could \
                     answer: read {relation} without asking, or "
                )?;
                if !by.is_empty() {
                    f.write_str("uninstall the rule that asks,")?;
                    for held in by {
                        write!(f, " (uninstall {held})")?;
                    }
                    f.write_str(", or ")?;
                }
                f.write_str("break the cycle, which goes through")?;
                for concept in cycle {
                    write!(f, " {concept}")?;
                }
                Ok(())
            }
            RuleError::Deepens {
                concept,
                relation,
                cycle,
                by,
            } => {
                let (concept, relation) = (named(concept), named(relation));
                write!(
                    f,
                    "concluding {concept} puts what is read of {relation} in a value of \
                     {relation} again, round a cycle through"
                )?;
                for concept in cycle {
                    write!(f, " {}", named(concept))?;
                }
                f.write_str(", and no read answers such a cycle in full: ")?;
                if !by.is_empty() {
                    f.write_str(
                        "it goes through a rule stored here, which may be an earlier version of \
                         one you have changed. Uninstall it if it is no longer wanted,",
                    )?;
                    for held in by {
                        write!(f, " (uninstall {held})")?;
                    }
                    f.write_str(", or ")?;
                }
                f.write_str(
                    "conclude it under another name, or read it from a relation of another name",
                )
            }
            RuleError::Closes {
                concept,
                cycle,
                tested,
            } => {
                write!(f, "concluding {} closes a cycle through", named(concept))?;
                for concept in cycle {
                    write!(f, " {}", named(concept))?;
                }
                match tested {
                    Some(tested) => {
                        let target = named(&tested.target);
                        match tested.absence {
                            Absence::Negated => {
                                write!(f, ", a rule of which reads {target} under `unless`")
                            }
                            Absence::Optional => {
                                write!(f, ", a rule of which reads {target} if it is there")
                            }
                            Absence::Decided => {
                                write!(f, ", a rule of which decides on the one value of {target}")
                            }
                            Absence::Folded => {
                                write!(f, ", a rule of which gathers all of {target}")
                            }
                            Absence::Opaque => write!(
                                f,
                                ", a rule of which reads {target} by the name of an entry"
                            ),
                            Absence::Unkept => write!(
                                f,
                                ", a rule of which asks of {target} what the cycle does not keep"
                            ),
                        }?;
                    }
                    None => f.write_str(" with an absence test")?,
                }
                f.write_str(
                    ": what the cycle concludes would depend on what it does not, so no read \
                     answers it in full. ",
                )?;
                match tested {
                    Some(Tested {
                        absence: Absence::Decided,
                        target,
                        ..
                    }) => write!(
                        f,
                        "Write `*` after the name of {} wherever it is read or concluded, so it \
                         holds several values. Or, where the cycle only hands the value on and each \
                         step goes over relations of one value, read it into a variable and \
                         conclude that variable",
                        named(target)
                    ),
                    Some(_) | None => {
                        f.write_str("Test there for a relation that no rule of the cycle concludes")
                    }
                }
            }
            RuleError::TestsItself { relation, unless } => {
                write!(
                    f,
                    "it concludes {relation} unless what it reads of {} holds, and so tests for \
                     what it concludes itself: what it says of {relation} never answers. \
                     Conclude that under another name, or test for a relation the rule does not \
                     conclude; what else it concludes goes in a rule of its own",
                    unless.join(" and ")
                )
            }
            RuleError::ReadsItself { concept, cycle } => {
                write!(f, "a read went round a cycle through")?;
                for concept in cycle {
                    write!(f, " {concept}")?;
                }
                write!(
                    f,
                    " that the analysis did not see, so the rule concluding {concept} is set aside"
                )
            }
            RuleError::Unsettled { concept, cycle } => {
                write!(f, "a recursion through")?;
                for concept in cycle {
                    write!(f, " {concept}")?;
                }
                write!(
                    f,
                    " goes over what a read may do with the rule concluding {concept}: \
                     {MAX_MADE} values made in all, {MAX_MADE_OF_ONE} about one thing, \
                     {MAX_JOINED} pairs of rows joined, {MAX_WEIGHT} bytes of text and \
                     composites made in all, or \
                     composites nested {MAX_DEPTH} deep. So the rule is left out; give it a \
                     condition that ends it sooner"
                )
            }
            RuleError::TypedRecursion {
                concept,
                relation,
                cycle,
                expected,
                found,
                beside,
            } => {
                write!(f, "concluding {concept} puts {relation} on a cycle through")?;
                for concept in cycle {
                    write!(f, " {concept}")?;
                }
                write!(
                    f,
                    " that types it as {expected:?} and as {found:?}, and a relation on a cycle \
                     of rules takes one type"
                )?;
                if !beside.is_empty() {
                    f.write_str(". It does so beside")?;
                    for rule in beside {
                        write!(f, " {rule}")?;
                    }
                    f.write_str(", which answers nothing here: uninstall it to write this rule")?;
                }
                Ok(())
            }
        }
    }
}

impl Error for RuleError {}

/// A stored body read as the rule it is: deductive or inductive.
#[derive(Clone, Debug)]
#[allow(clippy::large_enum_variant)]
pub(crate) enum Hydrated {
    /// A deductive rule.
    Deductive(DeductiveRule),
    /// An inductive rule.
    Inductive(InductiveRule),
    /// A rule about syntax, which a compile runs and no query does.
    Syntax(Box<SyntaxRule>),
}

/// What `body`, stored under `entity`, is on this release: the rule, or why
/// it is none, judged once whichever way it falls.
///
/// A rule is stored as its definition. Bytes are what a release before this
/// one stored, which `Branch::migrate` stores again as the definition:
/// they are no rule here until it has.
pub(crate) fn judge(entity: &Entity, body: &Value) -> Result<Hydrated, RuleError> {
    #[cfg(test)]
    judged::note();
    match body {
        Value::Bytes(bytes) => Err(judge_earlier(entity, bytes)),
        Value::Composite(_) => {
            let named = NamedDefinition::read(entity, body).map_err(SyntaxRuleError::Named)?;
            if named.definition().is_about_syntax() {
                return Ok(Hydrated::Syntax(Box::new(SyntaxRule::read(entity, body)?)));
            }
            hydrate(&named)
        }
        _ => Err(RuleError::Undecodable {
            reason: "it is no definition".into(),
        }),
    }
}

/// [`judge`] of a rule laid over a read by its caller, which no branch holds.
/// It may be one that an engine evaluates and no definition says, as the
/// notation lowers its rules about syntax to.
pub(crate) fn judge_laid(entity: &Entity, body: &Value) -> Result<Hydrated, RuleError> {
    if let Value::Bytes(bytes) = body
        && let Some(rule) = DeductiveRule::read_unstored(bytes)
        && rule.stored_as(entity)
    {
        #[cfg(test)]
        judged::note();
        return concluding(rule);
    }
    judge(entity, body)
}

/// The rule over facts that `named` is, compiled, in the `hydrate_rule` span:
/// one per definition compiled, which the cost matrix counts.
#[tracing::instrument(skip_all, name = "hydrate_rule")]
fn hydrate(named: &NamedDefinition) -> Result<Hydrated, RuleError> {
    let rule = match named.lower() {
        Ok(Lowered::Deduce(rule)) => *rule,
        Ok(Lowered::Induce(rule)) => return Ok(Hydrated::Inductive(*rule)),
        Err(LowerError::Misplaced {
            place: Place::Layer,
            found,
        }) => return Err(RuleError::Placed { layer: found }),
        Err(error) => {
            return Err(RuleError::IllTyped {
                reason: error.to_string(),
            });
        }
    };
    concluding(rule)
}

/// `rule`, or why it is none for what it concludes.
fn concluding(rule: DeductiveRule) -> Result<Hydrated, RuleError> {
    // A deduction into the reserved namespace would forge what every reader
    // of it sees: it is no rule here, whoever wrote it, and a peer's is set
    // aside and reported as any invalid rule is.
    if let Some(attribute) = reserved_conclusion(&rule) {
        return Err(RuleError::Reserved { attribute });
    }
    // A deduction concludes in a layer that holds facts: not in a channel,
    // which its handlers read, and not in what is no layer.
    if let Some(layer) = rule
        .concluded()
        .into_iter()
        .filter_map(|field| field.descriptor().constant_layer())
        .find(is_channel)
    {
        return Err(RuleError::ChannelConclusion { layer });
    }
    let no_layer = |layer: &&Term<Entity>| matches!(layer, Term::Constant(Value::Entity(layer)) if !is_layer(layer));
    let named = rule.concluded().into_iter();
    let mut named = named.filter_map(|field| field.descriptor().layer());
    if let Some(layer) = rule.misplaced().or_else(|| named.find(no_layer)) {
        let layer = said_layer(layer);
        return Err(RuleError::Placed { layer });
    }
    Ok(Hydrated::Deductive(rule))
}

/// Why `bytes`, the body of a rule in a format of a release before this one,
/// are no rule here: one the upgrade stores again, or none of its entity's.
fn judge_earlier(entity: &Entity, bytes: &[u8]) -> RuleError {
    // The stamp is read once and handed to both readers: reading it
    // skips the whole rule.
    let stamp = Stamp::of(bytes);
    let format = stamp.format();
    if let Some(format) = format.filter(|format| *format > FORMAT) {
        return RuleError::Newer { format };
    }
    let deductive = DeductiveRule::read_stamped(stamp).map(|rule| rule.earlier_identity());
    let read = match deductive {
        Ok(identity) => Ok(identity),
        Err(ill @ BodyError::IllTyped(_)) => Err(ill),
        Err(deductive) => match InductiveRule::read_stamped(stamp) {
            Ok(rule) => Ok(rule.earlier_identity()),
            Err(ill @ BodyError::IllTyped(_)) => Err(ill),
            Err(_) => Err(deductive),
        },
    };
    let ours = matches!(&read, Ok(identity) if identity == entity);
    let older = format.unwrap_or(FORMAT);
    // A body in an earlier format that is not stored under its identity is a
    // rule whose identity moved since. One in the last such format is forged.
    if ours || older < FORMAT {
        return RuleError::Older { format: older };
    }
    match read {
        Ok(_) => RuleError::Forged,
        Err(BodyError::IllTyped(reason)) => RuleError::IllTyped { reason },
        Err(BodyError::Undecodable(reason)) => RuleError::Undecodable { reason },
    }
}

/// How many bodies this thread judged, so a test can tell what a read
/// decoded and compiled from what it was served.
#[cfg(test)]
pub(crate) mod judged {
    use std::cell::Cell;

    thread_local! {
        static COUNT: Cell<usize> = const { Cell::new(0) };
    }

    /// Note one body judged.
    pub(super) fn note() {
        COUNT.with(|count| count.set(count.get() + 1));
    }

    /// The bodies judged since the last take.
    pub(crate) fn take() -> usize {
        COUNT.with(|count| count.replace(0))
    }

    /// Count from `bodies` on: what a test judges to compare with an answer
    /// is none of what the answer judged.
    pub(crate) fn set(bodies: usize) {
        COUNT.with(|count| count.set(bodies));
    }
}

/// A layer a head names, as the diagnostic says it: the entity, or the
/// variable as the stored body names it, which a refusal on its way to a
/// person says as written ([`RuleError::written`]).
fn said_layer(layer: &Term<Entity>) -> String {
    match layer {
        Term::Constant(value) => match Entity::try_from(value.clone()) {
            Ok(entity) => entity.to_string(),
            Err(_) => format!("{value:?}"),
        },
        other => match other.name() {
            Some(name) => format!("?{name}"),
            None => "_".to_string(),
        },
    }
}

/// The namespace the notation derives its own relations under.
const NOTATION: &str = "dialog.n.";

/// The first attribute `rule` concludes that no rule may
/// ([`is_withheld_from_rules`]); a keyed collection's entries are judged by their
/// domain, under a name no carve-out holds. The notation's own
/// relations, under `dialog.n.`, are concluded by the rules it builds,
/// laid or stored, and are not asked here: one only a laid rule may
/// conclude is refused where a rule is stored ([`stored`]). But the
/// relation a stored fold derives, `dialog.n.f.<hash>/count`, is the one
/// fold's its name is made from ([`fold::names`]): any other rule
/// concluding it would change what every reader of that fold answers.
fn reserved_conclusion(rule: &DeductiveRule) -> Option<String> {
    rule.concluded().into_iter().find_map(|field| {
        let attribute = match field.the() {
            The::Relation(relation) => relation.to_string(),
            The::Collection { domain, .. } => format!("{domain}/_"),
        };
        let refused = match attribute.starts_with(NOTATION) {
            true => fold::is_fold(&attribute) && !fold::names(rule),
            false => is_withheld_from_rules(&attribute),
        };
        refused.then_some(attribute)
    })
}

/// Whether a rule concludes relations only the notation's laid rules
/// may conclude ([`dialog_query::notation::is_laid_only`]: a select's
/// report, a view layer's rows, any relation under `dialog.n` but a
/// concept's derived fields and a fold's count). A rule laid over a query
/// or on a session overlay may conclude one; one stored on a branch may
/// not, since it would change what the notation's own answers say
/// ([`RuleError::Reserved`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Laid {
    /// It concludes none.
    Not,
    /// It concludes this one, and a relation that is no notation's laid
    /// one beside it: a read of that relation reaches it, and says it
    /// left it out.
    Beside(String),
    /// It concludes this one and nothing but such relations: no read but
    /// the notation's own reaches it.
    Only(String),
}

/// What `rule` concludes of the notation's laid relations ([`Laid`]).
pub(crate) fn laid(rule: &DeductiveRule) -> Laid {
    let mut first = None;
    let mut only = true;
    for field in rule.concluded() {
        // Whether a relation is laid is told by its domain alone, so no
        // name is built but the rare laid one's.
        let the = field.the();
        let domain = match the {
            The::Relation(relation) => relation.domain(),
            The::Collection { domain, .. } => domain.as_str(),
        };
        match is_laid_only(domain) {
            true => {
                first.get_or_insert_with(|| attribute_of(the));
            }
            false => only = false,
        }
    }
    match (first, only) {
        (None, _) => Laid::Not,
        (Some(attribute), true) => Laid::Only(attribute),
        (Some(attribute), false) => Laid::Beside(attribute),
    }
}

/// The attribute `the` names, as [`RuleError::Reserved`] says it: a
/// collection's entries as `domain/_`.
fn attribute_of(the: &The) -> String {
    match the {
        The::Relation(relation) => relation.to_string(),
        The::Collection { domain, .. } => format!("{domain}/_"),
    }
}

/// What a body stored on a branch is, given what [`judge`] found and, for
/// a deductive rule, what it concludes of the notation's laid relations:
/// no rule where it concludes one ([`RuleError::Reserved`]).
pub(crate) fn stored_as(
    judged: Result<Hydrated, RuleError>,
    laid: impl FnOnce(&DeductiveRule) -> Laid,
) -> Result<Hydrated, RuleError> {
    match judged {
        Ok(Hydrated::Deductive(rule)) => match laid(&rule) {
            Laid::Not => Ok(Hydrated::Deductive(rule)),
            Laid::Beside(attribute) | Laid::Only(attribute) => {
                Err(RuleError::Reserved { attribute })
            }
        },
        other => other,
    }
}

/// [`stored_as`], classifying the rule as it goes ([`laid`], which
/// allocates nothing for a rule concluding no laid relation, so no cache
/// remembers it).
pub(crate) fn stored(judged: Result<Hydrated, RuleError>) -> Result<Hydrated, RuleError> {
    stored_as(judged, laid)
}

/// Refuse a commit writing a fact under a relation only the notation's
/// laid rules conclude ([`is_laid_only`]: a select's report, a view
/// layer's rows, any relation under `dialog.n` but a concept's derived
/// fields and a fold's count), into any layer: the primary, a durable
/// layer, a session layer or a channel. What a read of one answers comes
/// from the rules laid over it alone, and a stored fact there would say
/// something no rule derived. The primary's tree refuses it as any
/// `dialog.` write; a layer's writes are looked at here. The notation's
/// own facts of one (what `Live` writes on the session overlay) are not
/// written by a commit.
pub(crate) fn refuse_laid_facts(written: &Staged) -> Result<(), CommitError> {
    for (_, share) in written.shares() {
        for (_, the, _) in share.iter() {
            if is_laid_only(the.as_str()) {
                return Err(CommitError::Fact(DialogCorpusError::ReservedRelation(
                    the.to_string(),
                )));
            }
        }
    }
    Ok(())
}

/// Refuse a commit writing, into a session layer or a durable layer, a
/// fact under an attribute an application may not write
/// ([`is_reserved`]), unless the engine alone wrote its cell
/// ([`Update::record`](dialog_corpus::Update::record)): a provider's
/// rows, a rule installed into a layer. A durable layer's tree refuses it
/// as it mints; a session layer mints nothing, so it is refused here,
/// before anything of the commit is written (R39). A channel stores
/// nothing: what is written into one is a dispatch, data for one tick,
/// and an engine's command an application invokes may be named under
/// `dialog.` (`dialog.node.probe`), so it is not refused.
pub(crate) fn refuse_reserved_shares(written: &Staged) -> Result<(), CommitError> {
    for (layer, share) in written.shares() {
        if is_channel(layer) {
            continue;
        }
        for (of, the, _) in share.iter() {
            if is_reserved(the.as_str()) && !share.records(None, the, of) {
                return Err(CommitError::Fact(DialogCorpusError::ReservedRelation(
                    the.to_string(),
                )));
            }
        }
    }
    Ok(())
}

/// Refuse a commit writing a rule body that is no rule here: every
/// `dialog.rule/source` the commit's writes `written` assert, bound for
/// the primary or into a session or durable layer (never a channel, which
/// runs no rule), is judged under the entity it is written
/// under, and the first that is no rule is refused with its error. A
/// rule installed through the API compiles before it is written, so this
/// refuses only what is written as a plain fact. A body that arrives from
/// elsewhere is not written through a commit, and is not refused: it is
/// inert where it is read. Judged through the line's rule `cache`, so the
/// body a commit judged is the one its first read finds.
///
/// Returns the deductive rules it judged and the rules about syntax, for the
/// checks that read them beside the other rules the branch holds.
pub(crate) fn refuse_invalid_rules(
    written: &Staged,
    cache: &RuleCache,
) -> Result<(Vec<DeductiveRule>, Vec<SyntaxRule>), CommitError> {
    // A commit that writes no rule body pays for a look and nothing
    // more: no selector, no scan, no list.
    let source = source();
    let primary = if written.holds_attribute(source) {
        written.scan(&Selector::new().the(source.clone()))
    } else {
        Vec::new()
    };
    let mut deductive = Vec::with_capacity(primary.len());
    let mut syntax = Vec::new();
    let primary = primary.into_iter().map(|fact| (None, fact.of, fact.is));
    // A channel runs no rule: a body written into one is the channel's
    // data for its tick, and is neither checked nor run.
    let shares = written
        .shares()
        .iter()
        .filter(|(layer, _)| !is_channel(layer))
        .flat_map(|(layer, share)| {
            share.iter().filter_map(|(of, the, change)| match change {
                Change::Assert(is, _) if the == source => {
                    Some((Some(layer.clone()), of.clone(), is.clone()))
                }
                _ => None,
            })
        });
    for (layer, rule, body) in primary.chain(shares.collect::<Vec<_>>()) {
        match refuse_body(rule.clone(), &body, cache, written)? {
            Hydrated::Deductive(judged) => deductive.push(judged),
            // Only an inductive rule's head writes.
            Hydrated::Inductive(judged) => refuse_heads(&rule, &judged)?,
            Hydrated::Syntax(judged) => {
                syntax.extend(refuse_definition(rule, *judged, layer, written)?);
            }
        }
    }
    refuse_maps(written)?;
    Ok((deductive, syntax))
}

/// Refuse the rule about syntax `read` written under `rule` unless it is
/// written to the branch and not into a layer, with the index
/// facts it says and no others: what a commit takes, every compile finds. One
/// with none of them is written and uninstalled at once: it is stored, and is no
/// rule, `None`.
fn refuse_definition(
    rule: Entity,
    read: SyntaxRule,
    layer: Option<Entity>,
    written: &Staged,
) -> Result<Option<SyntaxRule>, CommitError> {
    if let Some(layer) = layer {
        let reason = RuleError::SyntaxInLayer { layer };
        return Err(CommitError::InvalidRule { rule, reason });
    }
    let facts = written.scan(&Selector::new().of(rule.clone()));
    let indexes = index_attrs();
    if !facts.iter().any(|fact| indexes.contains(&fact.the)) {
        return Ok(None);
    }
    match misindexed(&read, facts.iter().map(|fact| (&fact.the, &fact.is))) {
        Some(reason) => Err(CommitError::InvalidRule { rule, reason }),
        None => Ok(Some(read)),
    }
}

/// Refuse every source map a commit's writes `written` assert that describes no
/// rule written beside it, bound for the primary or into a session or durable
/// layer: one that does not decode, one of a rule whose body the commit does
/// not write, and one naming a variable that body does not hold. A map is what
/// Dialog-DB keeps of a rule ([`SourceMap`]), so any other is a hand-made
/// [`RuleFact`](dialog_query::rule::statement::RuleFact) or a batch recording
/// one ([`DialogCorpusError::ReservedRelation`]). A retraction of a map
/// passes: a rule's retraction withdraws its own. A channel is passed over, as
/// [`refuse_invalid_rules`] and [`refuse_reserved_shares`] pass it over: what is
/// written into one is a dispatch, data for one tick that runs no rule, and a
/// rule written into one carries the map its statement writes beside its body. A
/// map a peer writes arrives past this check and is read as data
/// (`dialog.source/invalid`).
fn refuse_maps(written: &Staged) -> Result<(), CommitError> {
    let names = names_attr();
    let judge = |of: &Entity, map: &Value, bodies: Vec<Value>| {
        let mut bodies = bodies.iter().filter_map(body_variables);
        let reads = SourceMap::decode(map)
            .is_ok_and(|map| bodies.any(|variables| map.check(&variables).is_ok()));
        match reads {
            true => Ok(()),
            false => Err(CommitError::Fact(DialogCorpusError::ReservedRelation(
                format!("{names} of {of}, which describes no rule written beside it"),
            ))),
        }
    };
    if written.holds_attribute(&names) {
        for map in written.scan(&Selector::new().the(names.clone())) {
            let bodies = mapped(&map.of).map(|rule| {
                let bodies = Selector::new().the(source_attr()).of(rule);
                written.scan(&bodies).into_iter().map(|fact| fact.is)
            });
            let bodies = bodies.into_iter().flatten().collect();
            judge(&map.of, &map.is, bodies)?;
        }
    }
    for (layer, share) in written.shares() {
        if is_channel(layer) {
            continue;
        }
        for (of, the, change) in share.iter() {
            if *the == names
                && let Change::Assert(map, _) = change
            {
                let rule = mapped(of);
                let bodies = share.iter().filter_map(|(at, the, change)| match change {
                    Change::Assert(body, _)
                        if rule.as_ref() == Some(at) && *the == source_attr() =>
                    {
                        Some(body.clone())
                    }
                    _ => None,
                });
                judge(of, map, bodies.collect())?;
            }
        }
    }
    Ok(())
}

/// Refuse a rule written by this commit whose head a commit would refuse
/// whatever it binds: one declaring a layer into a constant layer
/// ([`refuse_layered_declaring`]), or one writing a reserved attribute
/// where every firing would be refused ([`refuse_reserved_heads`]).
///
/// The upgrade asks the same of a rule before it writes it, so that one a
/// commit refuses does not fail the upgrade of every other.
pub(crate) fn refuse_heads(rule: &Entity, inductive: &InductiveRule) -> Result<(), CommitError> {
    refuse_layered_declaring(rule, inductive)?;
    refuse_reserved_heads(rule, inductive)
}

/// The attribute `write` is of. An entry of a keyed collection is named by its
/// key where the rule holds it, and one whose key the body binds as
/// `domain/_`, a name no carve-out holds, as [`reserved_conclusion`] judges
/// one a rule concludes.
fn written(write: &Write) -> String {
    let the = write.the();
    match (the, &write.key) {
        (The::Collection { .. }, Some(Term::Constant(Value::String(key)))) => the
            .entry(key)
            .map_or_else(|_| attribute_of(the), |entry| entry.to_string()),
        _ => attribute_of(the),
    }
}

/// Refuse a rule written by this commit whose head writes, asserting or
/// retracting, an attribute of the reserved `dialog.` namespace
/// ([`dialog_corpus::tree::is_reserved`], the very test a commit refuses a
/// write of one by, [`DialogCorpusError::ReservedRelation`]) or the one a
/// member alone writes ([`is_withheld_from_rules`]) into a
/// store: the primary, a durable layer and a session layer each refuses
/// it (R39), so every firing would be refused, and the rule is, where its
/// author can act. Only what the rule alone shows is refused: an
/// attribute it names, or an entry of a collection ([`written`]), into a
/// head naming no layer or a
/// constant layer that is no channel, which takes it as a dispatch. One
/// into a layer the body binds is judged when it fires, the firing set
/// aside ([`set_aside_cell`]). Only a rule this replica writes is refused
/// here.
///
/// [`DialogCorpusError::ReservedRelation`]: dialog_corpus::DialogCorpusError::ReservedRelation
fn refuse_reserved_heads(rule: &Entity, inductive: &InductiveRule) -> Result<(), CommitError> {
    for (_, write) in inductive.writes().iter() {
        let attribute = written(write);
        // A relation only the notation's laid rules conclude takes no
        // write in any layer, a session layer's included.
        if is_laid_only(&attribute) {
            return Err(CommitError::Fact(DialogCorpusError::ReservedRelation(
                format!("{attribute}, written by the head of rule {rule}"),
            )));
        }
        if !is_withheld_from_rules(&attribute) {
            continue;
        }
        // Every store refuses it, a session layer as the primary and a
        // durable layer do (R39); a channel takes it as a dispatch.
        let minted = match write.layer() {
            None => true,
            // A constant that names no layer takes no write.
            Some(Term::Constant(Value::Entity(layer))) => is_layer(layer) && !is_channel(layer),
            Some(_) => false,
        };
        if minted {
            return Err(CommitError::Fact(DialogCorpusError::ReservedRelation(
                format!("{attribute}, written by the head of rule {rule}"),
            )));
        }
    }
    Ok(())
}

/// Refuse a rule written by this commit whose head asserts
/// `dialog.layer/type` into a layer other than the primary: a stack reads
/// declarations from the primary and its session store alone, so what
/// the rule would write there takes no effect, as a commit that writes
/// the declaration into a layer itself is refused for
/// ([`CommitError::InvalidPlacement`]). Only a constant layer is refused,
/// what is knowable from the rule alone: a head that names its layer by a
/// variable the body binds is accepted, and a firing
/// that lands the declaration outside the primary is set aside and
/// reported ([`set_aside_cell`]); a head naming no layer, or the
/// primary, lands in the primary. Only a rule this replica writes is
/// refused here: one that arrives already written is not refused.
fn refuse_layered_declaring(rule: &Entity, inductive: &InductiveRule) -> Result<(), CommitError> {
    let declares = crate::layer_type_attr();
    let primary = crate::memory_layer();
    for write in &inductive.writes().assert {
        let the = write.attribute.the();
        let declaring = the.domain() == declares.domain()
            && the.name().is_none_or(|name| name == declares.name());
        if !declaring {
            continue;
        }
        // Only a constant layer is known from the rule alone: a layer the
        // body binds is known when the rule fires, and a
        // firing that lands outside the primary is set aside then
        // ([`set_aside_cell`]).
        let into = match write.attribute.constant_layer() {
            Some(layer) if layer == primary => continue,
            // A stack's own layer takes a discovery record, which opens
            // the session layer or channel it names: refused here only
            // where the rule alone says it is none, a constant entity
            // with a constant type that is no discovery record. A firing
            // writing anything else there is set aside.
            Some(layer) if layer == crate::session_layer() => {
                let recorded = match (&write.of, write.is.as_term()) {
                    (Term::Constant(Value::Entity(of)), Some(Term::Constant(value))) => {
                        Some(is_discovery(of, value))
                    }
                    (Term::Constant(Value::Entity(of)), _) => {
                        Some(is_session(of) || is_channel(of))
                    }
                    (Term::Constant(_), _) => Some(false),
                    _ => None,
                };
                if recorded != Some(false) {
                    continue;
                }
                layer.to_string()
            }
            Some(layer) => layer.to_string(),
            None => continue,
        };
        return Err(CommitError::InvalidPlacement {
            attribute: format!("dialog.layer/type written by rule {rule}"),
            value: format!(
                "into {into}: a stack reads declarations from the primary alone, so a declaration written into a layer would take no effect"
            ),
        });
    }
    Ok(())
}

/// The attribute a stack's `session:` answers, of a rule, why what its
/// firing derived was set aside rather than written
/// ([`set_aside_cell`]).
pub fn set_aside_attr() -> Relation {
    "dialog.rule/set-aside"
        .parse()
        .expect("dialog.rule/set-aside is a relation")
}

/// The report of `aside`, what a commit's rules derived that was set
/// aside, each the rule and why, to land in `session`, the session store
/// the commit reports into (a stack's own layer, a branch's or a
/// snapshot's overlay, each read as `session:`): `dialog.rule/set-aside`
/// of each rule, one row per reason. A rule the commit set aside has its
/// earlier reports replaced by this commit's, so the same bad rule firing
/// over many commits leaves one row per reason, not one a commit, and the
/// store holds no more of a rule's reports than one commit gave. A rule
/// the commit did not set aside keeps what it had, but for a report that it
/// did not settle beside a rule that is `withdrawn`. Built only when
/// something was set aside or a rule was withdrawn: any other commit reads no
/// report.
pub(crate) fn set_aside_report(
    aside: Vec<(Entity, String)>,
    withdrawn: &Withdrawn,
    session: &Ephemeral,
) -> Changes {
    let attribute = set_aside_attr();
    let mut said: BTreeMap<Entity, BTreeSet<String>> = BTreeMap::new();
    for (rule, reason) in aside {
        said.entry(rule).or_default().insert(reason);
    }
    let mut report = Changes::new();
    if !withdrawn.is_empty() {
        for fact in session.scan(&Selector::new().the(attribute.clone())) {
            let over = match &fact.is {
                Value::String(reason) => withdrawn.ends(&fact.of, reason),
                _ => false,
            };
            if over && !said.contains_key(&fact.of) {
                report.unrecord(attribute.clone(), fact.of, fact.is);
            }
        }
    }
    for (rule, reasons) in said {
        let selector = Selector::new().the(attribute.clone()).of(rule.clone());
        let mut kept = BTreeSet::new();
        for fact in session.scan(&selector) {
            match fact.is {
                Value::String(reason) if reasons.contains(&reason) => {
                    kept.insert(reason);
                }
                is => report.unrecord(attribute.clone(), rule.clone(), is),
            }
        }
        for reason in reasons {
            if !kept.contains(&reason) {
                report.record(
                    attribute.clone(),
                    rule.clone(),
                    Value::String(reason),
                    Cardinality::Many,
                );
            }
        }
    }
    report
}

/// Why a commit would refuse one cell a match of `rule` derived, were it
/// staged: `None` when it would not. What a rule derives never fails the
/// commit that fires it: the rule may be one a peer wrote, and data this
/// replica did not write never makes its commits fail
/// (`.claude/rules/design-principles.md`). So a match deriving a cell a
/// commit would refuse is set aside whole, none of its cells landing
/// without the rest, and the rule's other matches land
/// ([`emit_matches`](crate::repository::branch::transaction::induce)).
///
/// The cell writes, asserting or (`retract`) retracting, `the` of `of`,
/// `is`, into `layer` (`None` for the primary). A cell landing in a
/// channel is that channel's data for its tick and is not judged here. A
/// commit would refuse:
///
/// - a `dialog.layer/type` in the primary of a layer no stack can build
///   ([`crate::placement::declaration`]), or one in any other layer,
///   which no stack reads, but a session layer's or channel's discovery
///   record written through a stack into its own layer
///   ([`crate::placement::refuse_layered_declarations`]); a branch alone
///   or a snapshot opens no layer, and its session store refuses the
///   record;
/// - an attribute of the reserved `dialog.` namespace written into the
///   primary, a durable layer or a session layer, a rule's storage among
///   them, which no store takes from a rule (R39,
///   [`dialog_corpus::tree::is_reserved`]);
/// - a write into a layer `held` does not hold (the primary always
///   held). Through a stack a session layer or a channel is created by
///   the write, so only a durable layer it does not name is set aside; a
///   branch alone creates none, and holds only the primary, its overlay
///   as `session:` and the loopback `channel:`, so a write into any other
///   layer is set aside. `None` holds every layer.
///
/// Every test is a comparison of the cell's attribute or layer, so a
/// match deriving nothing a commit refuses pays for no more.
#[allow(clippy::too_many_arguments)]
pub(crate) fn set_aside_cell(
    rule: &Entity,
    retract: bool,
    of: &Entity,
    the: &Relation,
    is: &Value,
    layer: Option<&Entity>,
    held: Option<Held<'_>>,
) -> Option<String> {
    let into = || match layer {
        Some(layer) => layer.to_string(),
        None => crate::MEMORY.to_string(),
    };
    if let (Some(layer), Some(held)) = (layer, held)
        && !held.lands(layer)
    {
        let holder = if held.creates {
            "this stack"
        } else {
            "a branch with no stack"
        };
        return Some(format!(
            "rule {rule} derived {the} of {of} into {layer}, which {holder} does not hold, and \
             that match was set aside"
        ));
    }
    let refused = if *the == crate::layer_type_attr() {
        match layer {
            None if !retract => declaration(of, is).err(),
            None => None,
            Some(layer) => {
                let mut share = Changes::new();
                match retract {
                    true => share.dissociate(the.clone(), of.clone(), is.clone()),
                    false => {
                        share.associate(the.clone(), of.clone(), is.clone(), Cardinality::Many)
                    }
                }
                refuse_layered_declarations(
                    &[(layer.clone(), share)],
                    held.is_none_or(|held| held.creates),
                )
                .err()
            }
        }
    } else if is_laid_only(the.as_str()) || is_withheld_from_rules(the.as_str()) {
        Some(CommitError::Fact(DialogCorpusError::ReservedRelation(
            the.to_string(),
        )))
    } else {
        None
    };
    refused.map(|error| {
        let what = match *the == crate::layer_type_attr() {
            true => format!("a declaration of {of}"),
            false => format!("{the} of {of}"),
        };
        format!(
            "rule {rule} derived {what} into {}, and that match was set aside: {error}",
            into()
        )
    })
}

/// The layers a commit's own writes land in, which what its rules derive
/// is held to ([`set_aside_cell`]).
#[derive(Debug, Clone, Copy)]
pub(crate) struct Held<'a> {
    /// The layers a write named for them lands in: through a stack, its
    /// memory layers, durable layers and its own `session:`; on a branch
    /// alone, `session:`, its overlay. The primary and the loopback are
    /// held always and need not be named.
    pub(crate) layers: &'a [Entity],
    /// Whether a write into a session layer or a channel the commit does
    /// not hold yet creates it: through a stack it does, and on a branch
    /// alone nothing does.
    pub(crate) creates: bool,
    /// The durable layers of `layers`. What a rule asserts into one is
    /// noted ([`Derived`]), since the commit may turn out to withdraw it.
    pub(crate) durable: &'a [Entity],
}

impl Held<'_> {
    /// Whether a write named for `layer` lands in one, or creates it.
    pub(crate) fn lands(&self, layer: &Entity) -> bool {
        self.layers.contains(layer) || self.creates && (is_session(layer) || is_channel(layer))
    }
}

/// An assertion a rule derived into a durable layer.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Derived {
    pub(crate) rule: Entity,
    pub(crate) the: Relation,
    pub(crate) of: Entity,
    pub(crate) layer: Entity,
}

impl Derived {
    /// Why no read answers what the rule derived, where the commit leaves
    /// the layer withdrawn. The assertion is in the layer, and is read once
    /// the layer is declared again.
    pub(crate) fn hidden(&self) -> String {
        let Derived {
            rule,
            the,
            of,
            layer,
        } = self;
        format!(
            "rule {rule} derived {the} of {of} into {layer}, whose declaration the commit \
             withdraws: no read answers it until the layer is declared again"
        )
    }
}

/// The relation a rule body is stored under, built once.
pub(crate) fn source() -> &'static Relation {
    static SOURCE: LazyLock<Relation> = LazyLock::new(source_attr);
    &SOURCE
}

/// Refuse `body` written under `rule` unless it is a rule there, and one
/// naming no layer whose name is no layer (see [`unknown_layer`]). A
/// value that is no [body](is_body) is refused so: `dialog.rule/source` takes
/// a rule's body alone, and any other value there is a write into what
/// Dialog-DB keeps, refused as one
/// ([`DialogCorpusError::ReservedRelation`]), as the notation's check
/// refuses every document's write of it.
fn refuse_body(
    rule: Entity,
    body: &Value,
    cache: &RuleCache,
    written: &Staged,
) -> Result<Hydrated, CommitError> {
    let hydrated = read_body(&rule, body, cache).map_err(|refused| match refused {
        // A refusal naming a variable says it as the rule's author wrote it,
        // read from the source map the commit writes beside the rule, where it
        // writes one.
        CommitError::InvalidRule { rule, reason } => {
            let reason = match reason {
                RuleError::Older { .. } => unstorable(body).unwrap_or(reason),
                reason => reason,
            };
            let map =
                (reason.stored_variable()).and_then(|name| written_in(written, &rule, body, name));
            let reason = match map {
                Some(map) => reason.written(&map),
                None => reason,
            };
            CommitError::InvalidRule { rule, reason }
        }
        other => other,
    })?;
    // One an upgrade writes again was there before it.
    if !written.restates() {
        refuse_need_unread(&rule, &hydrated)?;
    }
    Ok(hydrated)
}

/// Why the rule `body` spells in bytes is not one a branch stores, if it is
/// not. One just written is stored so where no definition says it, and that is
/// what its author can act on. No release before this one wrote it.
fn unstorable(body: &Value) -> Option<RuleError> {
    let Value::Bytes(bytes) = body else {
        return None;
    };
    let deductive = DeductiveRule::read(bytes).err()?;
    let inductive = InductiveRule::read(bytes).err()?;
    Some(match (deductive, inductive) {
        (BodyError::IllTyped(reason), _) | (_, BodyError::IllTyped(reason)) => {
            RuleError::IllTyped { reason }
        }
        (BodyError::Undecodable(reason), _) => RuleError::IllTyped {
            reason: format!("no definition says it: {reason}"),
        },
    })
}

/// The rule `body` is under `rule`, or why a commit storing it there is
/// refused: it is no rule this release reads, or it names what is no layer.
fn read_body(rule: &Entity, body: &Value, cache: &RuleCache) -> Result<Hydrated, CommitError> {
    // What a commit writes is stored: a body concluding a relation only
    // the notation lays is no rule there.
    if !is_body(body) {
        return Err(CommitError::Fact(DialogCorpusError::ReservedRelation(
            format!(
                "{} of {rule}, which takes a rule's definition, not {body:?}",
                source()
            ),
        )));
    }
    let hydrated = (cache.stored(rule, body)).map_err(|reason| CommitError::InvalidRule {
        rule: rule.clone(),
        reason,
    })?;
    match unknown_layer(&hydrated) {
        Some(layer) => Err(CommitError::UnknownLayer {
            rule: rule.clone(),
            layer,
        }),
        None => Ok(hydrated),
    }
}

/// Refuse a rule needing a relation derived that its body does not read by
/// name ([`need_unread`]).
fn refuse_need_unread(rule: &Entity, hydrated: &Hydrated) -> Result<(), CommitError> {
    if let Hydrated::Deductive(needing) = hydrated
        && let Some(relation) = need_unread(needing)
    {
        return Err(CommitError::InvalidRule {
            rule: rule.clone(),
            reason: RuleError::NeedsUnread { relation },
        });
    }
    Ok(())
}

/// What installs the rule that `body` is under `rule`, read from a file: its
/// facts as this release writes them, whatever stood beside the body there.
///
/// Refused is what a commit refuses of the rule alone, with the error it
/// refuses with. What the rule does beside the others a branch holds is not
/// looked at: a branch sets aside one that closes a cycle, as it does with a
/// peer's.
pub(crate) fn install(
    rule: &Entity,
    body: &Value,
    cache: &RuleCache,
) -> Result<Changes, CommitError> {
    let mut changes = Changes::new();
    let hydrated = read_body(rule, body, cache)?;
    refuse_need_unread(rule, &hydrated)?;
    match hydrated {
        Hydrated::Deductive(deductive) => deductive.assert(&mut changes),
        Hydrated::Inductive(inductive) => {
            refuse_heads(rule, &inductive)?;
            inductive.assert(&mut changes);
        }
        Hydrated::Syntax(definition) => (*definition).assert(&mut changes),
    }
    Ok(changes)
}

/// The first relation `rule` needs derived that its body does not read by
/// name, as the `dialog.rule/reads` index lists what it reads.
pub(crate) fn need_unread(rule: &DeductiveRule) -> Option<String> {
    let needs = rule.needs();
    if needs.is_empty() {
        return None;
    }
    let read = reads_entities(rule);
    let unread = |need: &&String| {
        let on = need
            .parse::<Relation>()
            .ok()
            .and_then(|the| on_entity(&the));
        on.is_none_or(|on| !read.contains(&on))
    };
    needs.iter().find(unread).cloned()
}

/// The source map of `rule` the commit's writes `written` hold, bound
/// for the primary or into a layer: the first in order that reads
/// against the body `body` and holds the variable `name`
/// ([`source::pick`]). The commit's own maps are its author's, so a map
/// the branch held before is not asked.
fn written_in(written: &Staged, rule: &Entity, body: &Value, name: &str) -> Option<SourceMap> {
    let mut facts = written.scan(&source::maps_of(rule));
    let (names, at) = (names_attr(), maps_at(rule));
    for (_, share) in written.shares() {
        facts.extend(share.iter().filter_map(|(of, the, change)| match change {
            Change::Assert(is, _) if *the == names && *of == at => Some(Fact {
                the: the.clone(),
                of: of.clone(),
                is: is.clone(),
            }),
            _ => None,
        }));
    }
    source::pick(source::map_values(facts), &body_variables(body)?, name)
}

/// The first layer `rule` names whose name is no layer: its scheme is
/// none of `memory:`, `session:` and `channel:`. A rule names a layer in
/// each place [`each_layer_named`] visits: its head, a concept or
/// attribute premise under `when` or `unless`, a premise binding a layer
/// variable, an equality or a `coalesce` setting one. A layer a premise
/// binds at run time is not seen here: such a layer reads nothing and
/// takes no write.
pub(crate) fn unknown_layer(rule: &Hydrated) -> Option<Entity> {
    let (head, analysis) = match rule {
        Hydrated::Deductive(rule) => (Head::deductive(rule), rule.analysis()),
        Hydrated::Inductive(rule) => (Head::inductive(rule), rule.analysis()),
        Hydrated::Syntax(_) => return None,
    };
    let mut unknown = None;
    each_layer_named(head, analysis, &mut |place, value| {
        if unknown.is_none()
            && place.naming() == Naming::Layer
            && let Value::Entity(layer) = value
            && !is_layer(layer)
        {
            unknown = Some(layer.clone());
        }
    });
    unknown
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::{Hydrated, RuleError, Type, judge};
    use crate::RuleCache;
    use dialog_corpus::Entity;
    use dialog_query::DeductiveRule;
    use dialog_query::Value;
    use dialog_query::rule::DeductiveRuleDescriptor;

    /// `doc/tag(x) := label :- doc/label(x) = label`.
    fn rule() -> DeductiveRule {
        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": { "with": { "tag": { "the": "doc/tag", "as": "text:" } } },
            "when": [{
                "assert": { "with": { "label": { "the": "doc/label", "as": "text:" } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "label": { "?": { "name": "tag" } }
                }
            }]
        }))
        .expect("a descriptor");
        descriptor.compile().expect("the rule compiles")
    }

    /// A body is judged a rule under its identity and forged under any
    /// other; bytes that are no body are undecodable.
    #[dialog_common::test]
    fn it_judges_a_body_by_what_it_is() {
        let rule = rule();
        let stored = rule.stored();
        assert!(matches!(
            judge(&rule.this(), &stored),
            Ok(Hydrated::Deductive(_))
        ));
        let elsewhere: Entity = "deduce:1:elsewhere".parse().expect("an entity");
        assert!(matches!(judge(&elsewhere, &stored), Err(RuleError::Forged)));
        for no_rule in [Value::Bytes(vec![0xff, 0x00]), Value::from(true)] {
            assert!(matches!(
                judge(&elsewhere, &no_rule),
                Err(RuleError::Undecodable { .. })
            ));
        }
    }

    /// A body an earlier release wrote is older, not forged, whichever entity
    /// it is under: on a replica that release wrote, that is every rule until
    /// `migrate` stores it again. One in the last format of bytes named
    /// its rule by what it said, so under another entity it is forged.
    #[dialog_common::test]
    fn it_judges_an_earlier_body_under_its_earlier_entity_older() {
        use dialog_query::rule::body::{FORMAT, PATTERN_FORMAT, TERMS_FORMAT, format_of};
        /// A stored body: the rule beside the format it names.
        #[derive(serde::Serialize)]
        struct Envelope<T> {
            format: u64,
            rule: T,
        }
        let rule = rule();
        let earlier: Entity = "rule:earlier".parse().expect("an entity");
        for format in [TERMS_FORMAT, PATTERN_FORMAT] {
            let bytes = serde_ipld_dagcbor::to_vec(&Envelope {
                format,
                rule: rule.descriptor(),
            })
            .expect("a body");
            let bytes = Value::Bytes(bytes);
            let judged = judge(&earlier, &bytes);
            assert!(
                matches!(judged, Err(RuleError::Older { format: named }) if named == format),
                "format {format}: {judged:?}"
            );
        }
        let last = rule.encode();
        assert_eq!(format_of(&last), Some(FORMAT));
        let last = Value::Bytes(last);
        assert!(matches!(
            judge(&rule.earlier_identity(), &last),
            Err(RuleError::Older { format: FORMAT })
        ));
        assert!(matches!(judge(&earlier, &last), Err(RuleError::Forged)));
    }

    /// A rule cache remembers a body that is no rule as it remembers one
    /// that is: the second read is the first's verdict, from the cache.
    #[dialog_common::test]
    fn it_remembers_a_body_that_is_no_rule() {
        let cache = RuleCache::default();
        let garbage: Entity = "rule:garbage".parse().expect("an entity");
        let bytes = Value::Bytes(vec![0xff, 0x00]);
        assert!(cache.failure(&garbage, &bytes).is_none());
        let first = cache.judged(&garbage, &bytes).err();
        assert!(matches!(first, Some(RuleError::Undecodable { .. })));
        assert_eq!(cache.failure(&garbage, &bytes), first);
        assert_eq!(cache.judged(&garbage, &bytes).err(), first);

        let rule = rule();
        let body = rule.stored();
        assert!(matches!(
            cache.judged(&rule.this(), &body),
            Ok(Hydrated::Deductive(_))
        ));
        assert!(cache.body(&rule.this(), &body).is_some());
        assert!(cache.failure(&rule.this(), &body).is_none());
    }

    /// The diagnostic begins with the kind, and only a cycle depends on
    /// which other rules a branch holds.
    #[dialog_common::test]
    fn it_names_the_kind_first() {
        let cycle = RuleError::Cycle {
            concept: "on:test/q".parse().expect("an entity"),
            cycle: vec!["on:test/p".parse().expect("an entity")],
        };
        assert!(cycle.to_string().starts_with("cycle: "));
        assert!(cycle.depends_on_other_rules());
        assert_eq!(cycle.invalid_reason(), None);
        let ill_typed = RuleError::IllTyped {
            reason: "refused".into(),
        };
        assert_eq!(ill_typed.to_string(), "ill-typed: refused");
        assert!(!ill_typed.depends_on_other_rules());
        assert_eq!(
            ill_typed.invalid_reason().as_deref(),
            Some("undecodable: refused")
        );
    }

    /// The rules a refusal for a cycle typed twice names as in the way are
    /// told to be uninstalled, the word a document takes a rule out by.
    #[dialog_common::test]
    fn it_says_to_uninstall_what_stands_in_the_way() -> anyhow::Result<()> {
        let refused = RuleError::TypedRecursion {
            concept: "concept:c".parse()?,
            relation: "on:x/v".parse()?,
            cycle: vec!["concept:c".parse()?],
            expected: Type::SignedInt,
            found: Type::String,
            beside: vec!["rule:one".parse()?],
        }
        .to_string();
        assert!(
            refused.ends_with(
                "It does so beside rule:one, which answers nothing here: uninstall it to write \
                 this rule"
            ),
            "{refused}"
        );
        Ok(())
    }
}
