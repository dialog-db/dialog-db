//! The evaluation scope: the environment bundle every premise
//! executes against.
//!
//! Evaluation reaches the world exclusively through effects the
//! environment provides: range scans ([`Select`]) with demand
//! recording, rule discovery ([`SelectRules`], and [`DerivesRelation`]
//! to ask first whether any rule derives a relation, and [`SetAside`]
//! to set aside a rule of a cycle evaluation found, told by
//! [`AsideEpoch`] which rules the evaluation ran without, and
//! [`Unsettled`] to report the rules a recursion does not end with),
//! idempotent
//! content-addressed loads for resolver premises (tree nodes through
//! [`archive::Load`], spilled values through [`blob::Load`]), and
//! advisory replication hints ([`Preload`]) for ranges evaluation
//! expects to need, taken as [`Lookahead`] says. It also holds what evaluation keeps between
//! queries ([`Holds`]): the outputs of formulas that ask to be cached.
//! `Scope` names that bundle once so premise evaluation signatures stay
//! stable as effects are added.

use dialog_capability::Provider;
use dialog_common::{ConditionalSync, Holds};
use dialog_corpus::tree::CorpusNode;
use dialog_corpus::{
    AtHand, EachAtHand, Estimate, Fetches, Lookahead, Measure, Narrowest, Preload, Select, SelectIn,
};
use dialog_effects::{archive, blob};
use dialog_search_tree::nodes;

use crate::recall::BodyMemo;
use crate::source::{
    AsideEpoch, DerivesRelation, PassedOver, SelectRules, SetAside, Settled, Unsettled,
};
use crate::unmade::LeavesOut;

/// The full provider bundle premise evaluation requires. Blanket
/// implemented: any environment providing the effects is a `Scope`.
/// Two are no effects: [`BodyMemo`], the per-query memo rule heads
/// share their body's rows through, which an environment may decline
/// to keep, and [`LeavesOut`], which is told of the rows left out because
/// a value would be past a limit.
pub trait Scope<'a>:
    Provider<Select<'a>>
    + Provider<SelectIn<'a>>
    + Provider<SelectRules>
    + Provider<DerivesRelation>
    + Provider<SetAside>
    + Provider<AsideEpoch>
    + Provider<Settled>
    + Provider<Unsettled>
    + Provider<PassedOver>
    + Provider<archive::Load>
    + Provider<nodes::Read<CorpusNode>>
    + Provider<nodes::Preload<CorpusNode>>
    + ConditionalSync
    + Provider<blob::Load>
    + Provider<Preload>
    + Provider<Lookahead>
    + Provider<Estimate>
    + Provider<Measure>
    + Provider<AtHand>
    + Provider<Fetches>
    + Provider<Narrowest>
    + Provider<EachAtHand>
    + BodyMemo
    + LeavesOut
    + Holds
    + ConditionalSync
{
}

impl<'a, T> Scope<'a> for T where
    T: Provider<Select<'a>>
        + Provider<SelectIn<'a>>
        + Provider<SelectRules>
        + Provider<DerivesRelation>
        + Provider<SetAside>
        + Provider<AsideEpoch>
        + Provider<Settled>
        + Provider<Unsettled>
        + Provider<PassedOver>
        + Provider<archive::Load>
        + Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + ConditionalSync
        + Provider<blob::Load>
        + Provider<Preload>
        + Provider<Lookahead>
        + Provider<Estimate>
        + Provider<Measure>
        + Provider<AtHand>
        + Provider<Fetches>
        + Provider<Narrowest>
        + Provider<EachAtHand>
        + BodyMemo
        + LeavesOut
        + Holds
        + ConditionalSync
{
}
