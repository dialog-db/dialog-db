use dialog_capability::Command;

use crate::concept::descriptor::ConceptDescriptor;
use crate::concept::query::ConceptRules;
use crate::error::EvaluationError;

/// Command for acquiring deductive rules for a concept.
///
/// Given a `ConceptDescriptor`, returns the `ConceptRules` bundle
/// containing default and installed rules with a plan cache.
pub struct SelectRules;

impl Command for SelectRules {
    type Input = ConceptDescriptor;
    type Output = Result<ConceptRules, EvaluationError>;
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
        Among, DialogCorpusError, FactStream, Layered, Select, SelectAmong, SelectIn, Selector,
        memory_layer,
    };
    use dialog_effects::archive::{self, ArchiveError};
    use dialog_effects::blob;
    use dialog_peer::Peer as DialogOperator;
    use dialog_repository::Branch;
    use dialog_search_tree::nodes;
    use dialog_storage::provider::storage::VolatileSpace;

    type Operator = DialogOperator<VolatileSpace, dialog_peer::Session>;

    /// Test environment that implements both `Provider<Select<'a>>` and
    /// `Provider<SelectRules>`, bridging a Branch + Operator with a RuleRegistry.
    pub struct TestEnv<'b> {
        branch: &'b Branch,
        operator: &'b Operator,
        rules: RuleRegistry,
        memo: Memo,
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
            }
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
            Ok(Box::pin(stream))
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

    /// A branch holds one layer, the primary: a read listing it reads
    /// every row from it, and a read listing other layers alone, or naming
    /// another layer as the one its row must lie in, reads nothing. The
    /// join environment's reads agree (`JoinEnv`, in `helpers.rs`).
    #[dialog_capability::provider]
    impl<'a> Provider<SelectAmong<'a>> for TestEnv<'a> {
        async fn execute(&self, input: Among) -> Result<Layered<'a>, DialogCorpusError> {
            let elsewhere = input
                .selector
                .layer()
                .is_some_and(|layer| *layer != memory_layer());
            if elsewhere || !input.layers.contains(&memory_layer()) {
                let empty: FactStream<'a> = Box::pin(futures_util::stream::empty());
                return Ok(Layered::primary(empty));
            }
            Ok(Layered::primary(
                Provider::<Select<'a>>::execute(self, input.selector).await?,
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
    impl Provider<dialog_corpus::Estimate> for TestEnv<'_> {
        async fn execute(
            &self,
            input: Selector<Constrained>,
        ) -> Result<Option<u64>, DialogCorpusError> {
            self.branch
                .claims()
                .select(input)
                .estimate_perform(self.operator)
                .await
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

    /// The test environment reads a list of layers as the join
    /// environment does (`it_reads_a_list_of_layers_on_the_primary_alone`
    /// in `helpers.rs`): a branch holds the primary alone, so a read
    /// listing it reads every row, and a read listing other layers alone,
    /// or required to lie in another layer though it lists the primary,
    /// reads nothing.
    #[dialog_common::test]
    async fn it_reads_a_list_of_layers_on_the_primary_alone() -> anyhow::Result<()> {
        use dialog_peer::helpers::{test_repo, test_session_with_peer};
        use futures_util::TryStreamExt as _;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let mut transaction = branch.transaction();
        for name in ["a", "b", "c"] {
            transaction = transaction.assert(
                crate::the!("person/name")
                    .of(crate::Entity::new()?)
                    .is(name.to_string()),
            );
        }
        transaction.commit().publish().perform(&operator).await?;
        let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

        let rows = async |layers: &[&str], within: Option<&str>| -> anyhow::Result<usize> {
            let mut selector = Selector::new().the("person/name".parse()?);
            if let Some(layer) = within {
                selector = selector.in_layer(layer.parse()?);
            }
            let layers = layers
                .iter()
                .map(|layer| layer.parse())
                .collect::<Result<Vec<_>, _>>()?;
            let among = Among {
                selector,
                layers,
                apart: true,
            };
            let read = Provider::<SelectAmong<'_>>::execute(&source, among).await?;
            let rows: Vec<_> = read.rows.try_collect().await?;
            Ok(rows.len())
        };

        let both = ["memory:", "session:"];
        assert_eq!(rows(&both, None).await?, 3);
        assert_eq!(rows(&both, Some("memory:")).await?, 3);
        assert_eq!(rows(&both, Some("session:")).await?, 0);
        assert_eq!(rows(&["session:"], None).await?, 0);
        Ok(())
    }
}
