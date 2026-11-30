//! [`Read`] for the repository's branch, stack and transactions.

use dialog_common::ConditionalSend;
use dialog_query::DeductiveRule;
use dialog_query::error::EvaluationError;
use dialog_query::query::{Application, Output as _};
use dialog_repository::{Branch, Stack, StackTransaction, Transaction};

use super::Read;
use crate::live::Reader;

/// A branch as it stands, its session overlay included.
impl<E: Reader> Read<E> for Branch {
    async fn read<'a, Q>(
        &'a self,
        query: Q,
        rules: &'a [DeductiveRule],
        env: &'a E,
    ) -> Result<Vec<Q::Conclusion>, EvaluationError>
    where
        Q: Application + ConditionalSend + 'a,
        Q::Conclusion: ConditionalSend,
    {
        let mut layer = self.query();
        for rule in rules {
            layer = layer.with(rule.clone());
        }
        layer.select(query).perform(env).try_vec().await
    }
}

/// A stack as it stands: its primary and every layer it holds.
impl<E: Reader> Read<E> for Stack {
    async fn read<'a, Q>(
        &'a self,
        query: Q,
        rules: &'a [DeductiveRule],
        env: &'a E,
    ) -> Result<Vec<Q::Conclusion>, EvaluationError>
    where
        Q: Application + ConditionalSend + 'a,
        Q::Conclusion: ConditionalSend,
    {
        let mut layer = self.query();
        for rule in rules {
            layer = layer.with(rule.clone());
        }
        layer.select(query).perform(env).try_vec().await
    }
}

/// A transaction on a branch, read with what it stages.
impl<E: Reader> Read<E> for Transaction<&Branch> {
    async fn read<'a, Q>(
        &'a self,
        query: Q,
        rules: &'a [DeductiveRule],
        env: &'a E,
    ) -> Result<Vec<Q::Conclusion>, EvaluationError>
    where
        Q: Application + ConditionalSend + 'a,
        Q::Conclusion: ConditionalSend,
    {
        let mut layer = self.query();
        for rule in rules {
            layer = layer.with_rule(rule.clone());
        }
        layer.select(query).perform(env).try_vec().await
    }
}

/// A transaction through a stack, read with what it stages.
impl<E: Reader> Read<E> for StackTransaction<&Branch> {
    async fn read<'a, Q>(
        &'a self,
        query: Q,
        rules: &'a [DeductiveRule],
        env: &'a E,
    ) -> Result<Vec<Q::Conclusion>, EvaluationError>
    where
        Q: Application + ConditionalSend + 'a,
        Q::Conclusion: ConditionalSend,
    {
        let mut layer = self.query();
        for rule in rules {
            layer = layer.with_rule(rule.clone());
        }
        layer.select(query).perform(env).try_vec().await
    }
}
