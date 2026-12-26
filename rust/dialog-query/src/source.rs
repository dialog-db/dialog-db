use std::collections::BTreeSet;
use std::fmt::{self, Display, Formatter};

use dialog_capability::Command;

use crate::concept::descriptor::ConceptDescriptor;
use crate::concept::query::ConceptRules;
use crate::corpus::CorpusRelation;
use crate::error::EvaluationError;
use crate::rule::statement::Reach;
use crate::session::Quarantine;

/// Command for acquiring deductive rules for a concept.
///
/// Given a `ConceptDescriptor`, returns the `ConceptRules` bundle
/// containing default and installed rules with a plan cache.
pub struct SelectRules;

impl Command for SelectRules {
    type Input = ConceptDescriptor;
    type Output = Result<ConceptRules, EvaluationError>;
}

/// Command asking whether some rule may derive a fact inside a
/// [`Reach`]: `false` only when no rule the environment holds derives
/// one, so a read of it is the facts written there and asks for no
/// rules.
///
/// A relation is reached by a rule deriving it and by one concluding
/// entries of the keyed collection it is an entry of (the half of its
/// domain its name's shape is in); a domain half, the entries of a
/// collection, by a rule concluding entries of it.
///
/// An environment looks up the keys the reach is filed under, and no
/// other, so what an answer costs does not grow with the rules it holds;
/// it keeps the answer, yes or no, while its rules are unchanged, so
/// asking again touches no storage. `true` sends the read to
/// [`SelectRules`], which may still find no rule (one that does not
/// compile, say).
pub struct DerivesRelation;

impl Command for DerivesRelation {
    type Input = Reach;
    type Output = Result<bool, EvaluationError>;
}

/// Command telling the environment that a read went round a cycle of
/// rules its program analysis did not see
/// ([`EvaluationError::ReadsItself`]): the input is the [`MissedCycle`]
/// the read met. The environment sets a rule of the cycle aside, leaves
/// it out of every evaluation from then on, and reports it, as it does a
/// rule its analysis sets aside.
///
/// `true` when the read is to run again: the environment set a rule
/// aside now, or the rules it has set aside changed since the read began
/// ([`AsideEpoch`]), in which case it sets nothing aside, since the read
/// may have gone round a cycle another reader broke meanwhile. A rule is
/// chosen only by a read that ran, from beginning to end, without the
/// rules set aside when it is chosen. `false` leaves the read's error
/// standing: the environment has no rule of the cycle to set aside.
///
/// Every `true` follows a change of what the environment has set aside,
/// made by this read or by another since this read began, so a read
/// runs again at most once per such change.
pub struct SetAside;

impl Command for SetAside {
    type Input = MissedCycle;
    type Output = Result<bool, EvaluationError>;
}

/// A cycle of rules a read went round that the environment's program
/// analysis did not see: what the read tells the environment
/// ([`SetAside`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MissedCycle {
    /// The cycle's concepts, as the read named them.
    pub cycle: Vec<crate::Entity>,
    /// The environment's [`AsideEpoch`] when the read began: which rules
    /// it ran without.
    pub under: u64,
}

/// Command telling the environment which rules an evaluation of a recursion
/// left out because it does not end with them, over the facts it read: none
/// where it ends with all. What an environment kept of the same recursion
/// is over. The evaluation answers without them either way; the environment
/// reports them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unsettled {
    /// The concepts of the recursion, sorted.
    pub component: Vec<crate::Entity>,
    /// The rules left out of it, in the order they were installed.
    pub rules: Vec<Quarantine>,
    /// What the environment answered to [`Settled`] before the evaluation
    /// began: over which facts it was.
    pub over: Option<u64>,
    /// The relations the recursion and all it rests on read, where rules
    /// were left out and that can be named in full. While no fact of one
    /// changes, the same rules are left out.
    pub reads: Option<BTreeSet<CorpusRelation>>,
}

/// Command asking the environment which rules it was last told a recursion
/// is evaluated without ([`Unsettled`]), where the rules and facts it reads are
/// still those. Which they are follows from those alone, so an evaluation need not
/// find out again. An environment that keeps nothing, or that has to know all
/// that a rule reads, answers the default. One that fails ends the evaluation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settled {
    /// The concepts of the recursion, sorted.
    pub component: Vec<crate::Entity>,
}

/// What an environment kept of a recursion ([`Settled`]).
#[derive(Debug, Clone, Default)]
pub struct Verdict {
    /// Names the rules and facts read now, to hand back with what is found.
    pub over: Option<u64>,
    /// The rules left out, where that is known.
    pub rules: Option<Vec<Quarantine>>,
}

impl Command for Settled {
    type Input = Settled;
    type Output = Result<Verdict, EvaluationError>;
}

impl Command for Unsettled {
    type Input = Unsettled;
    type Output = ();
}

/// Command asking the environment for the epoch of the rules it has set
/// aside over cycles its analysis did not see ([`SetAside`]): a count
/// that moves whenever that set changes, and stands while it does not.
/// A read asks before it begins and hands the answer back with a cycle
/// it meets ([`MissedCycle::under`]), so the environment can tell a read
/// that ran without the rules now set aside from one that began before
/// another reader set a rule aside.
///
/// An environment that sets nothing aside answers a constant. One that
/// does answers without waiting
/// ([`Resume::now`](dialog_capability::Resume::now)): every read asks.
pub struct AsideEpoch;

impl Command for AsideEpoch {
    type Input = ();
    type Output = u64;
}

/// Command telling the environment of the deductions a read left out
/// because they lie in no one layer ([`Unplaced`]). The read answers its
/// every other row, and the environment reports what it is told where it
/// reports what else a read leaves out.
///
/// An environment that reports nothing answers at once.
pub struct LeaveOut;

impl Command for LeaveOut {
    type Input = BTreeSet<Unplaced>;
    type Output = ();
}

/// Deductions a read asking for their layer left out, because each lies
/// in no one layer: its rule read two or more layers with no order
/// between them, those it names whether or not they held a fact it used (two session layers, a session layer and a memory layer),
/// so it holds only where all of them are visible, and no one of them
/// says where. A read naming no layer, or every one, answers them.
///
/// Said once for a rule, a relation and the layers cited, as a rule left
/// out is said once, however many facts lie so: what a peer wrote makes
/// it no longer, and it names no fact the order of a read would choose.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Unplaced {
    /// The rule that made the deductions, where it is a stored one.
    pub rule: Option<crate::Entity>,
    /// The relation deduced.
    pub relation: String,
    /// The layers each was read from but the primary, in the order of
    /// their names: of a row of a recursion, those of every derivation of
    /// it that lies in no one layer.
    pub layers: Vec<crate::Entity>,
}

impl Display for Unplaced {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "deductions of {} that read {}, which have no order, lie in no one layer, and \
             a read asking for their layer leaves them out",
            self.relation,
            self.layers
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(" and ")
        )
    }
}

#[cfg(test)]
pub(crate) mod test {
    use super::*;
    use crate::recall::{BodyMemo, Memo};
    use crate::session::RuleRegistry;
    use dialog_capability::Provider;
    use dialog_capability::Resume;
    use dialog_corpus::selector::Constrained;
    use dialog_corpus::tree::CorpusNode;
    use dialog_corpus::{
        DialogCorpusError, FactStream, Layered, Select, SelectIn, Selector, memory_layer,
    };
    use dialog_effects::archive::{self, ArchiveError};
    use dialog_effects::blob;
    use dialog_peer::Peer as DialogOperator;
    use dialog_repository::Branch;
    use dialog_search_tree::nodes;
    use dialog_storage::provider::storage::VolatileSpace;
    use futures_util::StreamExt;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    type Operator = DialogOperator<VolatileSpace, dialog_peer::Session>;

    /// Test environment that implements both `Provider<Select<'a>>` and
    /// `Provider<SelectRules>`, bridging a Branch + Operator with a RuleRegistry.
    pub struct TestEnv<'b> {
        branch: &'b Branch,
        operator: &'b Operator,
        rules: RuleRegistry,
        memo: Memo,
        streamed: Arc<AtomicUsize>,
        /// How often it was asked what a range holds or whether it is held.
        measured: AtomicUsize,
        /// Whether what it reads is held locally, as it says it is.
        at_hand: bool,
    }

    /// What evaluation keeps between queries is the operator's to hold.
    impl dialog_common::Holds for TestEnv<'_> {
        fn held(&self, key: &str) -> Option<dialog_common::Held> {
            self.operator.held(key)
        }

        fn hold(&self, key: String, handle: dialog_common::Held) {
            self.operator.hold(key, handle)
        }

        fn held_or(
            &self,
            key: &str,
            make: &dyn Fn() -> dialog_common::Held,
        ) -> dialog_common::Held {
            self.operator.held_or(key, make)
        }
    }

    impl<'b> TestEnv<'b> {
        pub fn new(branch: &'b Branch, operator: &'b Operator, rules: RuleRegistry) -> Self {
            Self {
                branch,
                operator,
                rules,
                memo: Memo::default(),
                streamed: Arc::default(),
                measured: AtomicUsize::new(0),
                at_hand: true,
            }
        }

        /// This env, saying that nothing it reads is held locally.
        pub fn holding_nothing(mut self) -> Self {
            self.at_hand = false;
            self
        }

        /// How often evaluation asked this env what a range holds, or
        /// whether it is held, since it was made.
        pub fn measured(&self) -> usize {
            self.measured.load(Ordering::SeqCst)
        }

        /// How many facts the selects made through this env have streamed
        /// since it was made or [`reset`](Self::reset): the work a query
        /// did, counted where it reads the tree.
        pub fn streamed(&self) -> usize {
            self.streamed.load(Ordering::SeqCst)
        }

        /// Start counting streamed facts from zero.
        pub fn reset(&self) {
            self.streamed.store(0, Ordering::SeqCst);
        }
    }

    impl BodyMemo for TestEnv<'_> {
        fn memo(&self) -> Option<&Memo> {
            Some(&self.memo)
        }
    }

    /// A branch holds one layer, the primary (`memory:`): a read naming
    /// another layer (`in:` a constant) reads that layer alone, and the
    /// branch holds no row of it.
    #[dialog_capability::provider]
    impl<'a> Provider<Select<'a>> for TestEnv<'a> {
        async fn execute(
            &self,
            input: Selector<Constrained>,
        ) -> Result<FactStream<'a>, DialogCorpusError> {
            if input.layer().is_some_and(|layer| *layer != memory_layer()) {
                let empty: FactStream<'a> = Box::pin(futures_util::stream::empty());
                return Ok(empty);
            }
            let stream = self
                .branch
                .claims()
                .select(input)
                .perform(self.operator)
                .await?;
            let streamed = self.streamed.clone();
            Ok(Box::pin(stream.inspect(move |_| {
                streamed.fetch_add(1, Ordering::SeqCst);
            })))
        }
    }

    /// A branch holds one layer, the primary: every row is read from it.
    #[dialog_capability::provider]
    impl<'a> Provider<SelectIn<'a>> for TestEnv<'a> {
        async fn execute(
            &self,
            input: Selector<Constrained>,
        ) -> Result<Layered<'a>, DialogCorpusError> {
            Ok(Layered::primary(
                Provider::<Select<'a>>::execute(self, input).await?,
            ))
        }
    }

    #[dialog_capability::provider]
    impl Provider<SelectRules> for TestEnv<'_> {
        async fn execute(&self, input: ConceptDescriptor) -> Result<ConceptRules, EvaluationError> {
            self.rules.acquire(&input)
        }
    }

    #[dialog_capability::provider]
    impl Provider<DerivesRelation> for TestEnv<'_> {
        async fn execute(&self, input: Reach) -> Result<bool, EvaluationError> {
            self.rules.derives_relation(&input)
        }
    }

    /// A registry's analysis sees every rule it holds: nothing is set
    /// aside after the fact.
    #[dialog_capability::provider]
    impl Provider<SetAside> for TestEnv<'_> {
        async fn execute(&self, _met: MissedCycle) -> Result<bool, EvaluationError> {
            Ok(false)
        }
    }

    #[dialog_capability::provider]
    impl Provider<Settled> for TestEnv<'_> {
        async fn execute(&self, _: Settled) -> Result<Verdict, EvaluationError> {
            Ok(Verdict::default())
        }
    }

    #[dialog_capability::provider]
    impl Provider<Unsettled> for TestEnv<'_> {
        async fn execute(&self, _: Unsettled) {}
    }

    impl Provider<AsideEpoch> for TestEnv<'_> {
        fn execute(&self, _: ()) -> Resume<'_, u64> {
            Resume::now(0)
        }
    }

    /// A test environment reports nothing.
    impl Provider<LeaveOut> for TestEnv<'_> {
        fn execute(&self, _: BTreeSet<Unplaced>) -> Resume<'_, ()> {
            Resume::now(())
        }
    }

    #[dialog_capability::provider]
    impl Provider<dialog_corpus::Estimate> for TestEnv<'_> {
        async fn execute(
            &self,
            input: Selector<Constrained>,
        ) -> Result<Option<u64>, DialogCorpusError> {
            self.measured.fetch_add(1, Ordering::SeqCst);
            self.branch
                .claims()
                .select(input)
                .estimate_perform(self.operator)
                .await
        }
    }

    #[dialog_capability::provider]
    impl Provider<dialog_corpus::Measure> for TestEnv<'_> {
        async fn execute(
            &self,
            input: dialog_corpus::Measuring,
        ) -> Result<Option<dialog_corpus::Extent>, DialogCorpusError> {
            self.measured.fetch_add(1, Ordering::SeqCst);
            if self.at_hand {
                return Ok(None);
            }
            self.branch
                .claims()
                .select(input.selector)
                .extent_perform(input.nodes, self.operator)
                .await
        }
    }

    /// A test environment has no remote: all it reads is at hand, unless it
    /// is told to say otherwise.
    #[dialog_capability::provider]
    impl Provider<dialog_corpus::AtHand> for TestEnv<'_> {
        async fn execute(&self, _: Selector<Constrained>) -> bool {
            self.measured.fetch_add(1, Ordering::SeqCst);
            self.at_hand
        }
    }

    #[dialog_capability::provider]
    impl Provider<dialog_corpus::Fetches> for TestEnv<'_> {
        async fn execute(&self, _: ()) -> bool {
            !self.at_hand
        }
    }

    // Preload hints have no listener in the test env: refuse them so
    // evaluation stops composing hints after the first.
    #[dialog_capability::provider]
    impl Provider<dialog_corpus::Preload> for TestEnv<'_> {
        async fn execute(&self, _input: dialog_corpus::PreloadRequest) -> bool {
            false
        }
    }

    #[dialog_capability::provider]
    impl Provider<dialog_corpus::Lookahead> for TestEnv<'_> {
        async fn execute(&self, _: dialog_corpus::Holding) -> dialog_corpus::Outlook {
            dialog_corpus::Outlook::default()
        }
    }

    // Raw node loads for resolver premises, which ask for a block anywhere
    // the query reads: the branch's archive catalog, through the operator.
    #[dialog_capability::provider]
    impl Provider<archive::Load> for TestEnv<'_> {
        async fn execute(
            &self,
            load: archive::Load,
        ) -> Result<Option<dialog_common::Buffer>, ArchiveError> {
            archive::Load {
                catalog: self.branch.archive().index(),
                ..load
            }
            .perform(self.operator)
            .await
        }
    }
    // Node reads for the scans, of the branch's subject: what the operator
    /// answers at once is at once here too.
    impl Provider<nodes::Read<CorpusNode>> for TestEnv<'_> {
        fn execute(
            &self,
            read: nodes::Read<CorpusNode>,
        ) -> Resume<'_, Result<Option<CorpusNode>, dialog_search_tree::DialogSearchTreeError>>
        {
            let mut line = read;
            line.subject = self.branch.subject();
            line.perform(self.operator)
        }
    }

    #[dialog_capability::provider]
    impl Provider<nodes::Preload<CorpusNode>> for TestEnv<'_> {
        async fn execute(&self, preload: nodes::Preload<CorpusNode>) {
            let mut line = preload;
            line.subject = self.branch.subject();
            line.perform(self.operator).await
        }
    }

    #[dialog_capability::provider]
    impl Provider<blob::Load> for TestEnv<'_> {
        async fn execute(
            &self,
            load: blob::Load,
        ) -> Result<Option<dialog_common::Buffer>, ArchiveError> {
            blob::Load {
                archive: self.branch.archive(),
                ..load
            }
            .perform(self.operator)
            .await
        }
    }
}
