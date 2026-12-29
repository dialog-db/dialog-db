//! [`Read`] for the repository's branch, stack and transactions.

use std::pin::pin;

use dialog_capability::Pending;
use dialog_common::ConditionalSend;
use dialog_query::DeductiveRule;
use dialog_query::attribute::query::all::AttributeQueryAll;
use dialog_query::error::EvaluationError;
use dialog_query::query::Application;
use dialog_repository::{Asker, Branch, Entry, Report, Stack, StackTransaction, Transaction};
use futures_util::StreamExt;

use super::{LeftOut, Read, Rows};
use crate::live::Reader;

/// A branch as it stands, its session overlay included.
impl<E: Reader> Read<E> for Branch {
    fn read<'a, Q>(
        &'a self,
        query: Q,
        rules: &'a [DeductiveRule],
        env: &'a E,
    ) -> Pending<'a, Result<Rows<Q::Conclusion>, EvaluationError>>
    where
        Q: Application + ConditionalSend + 'a,
        Q::Conclusion: ConditionalSend,
    {
        Box::pin(async move {
            let asker = Asker::default();
            self.read_for(&asker, query, rules, env).await
        })
    }

    fn read_for<'a, Q>(
        &'a self,
        asker: &'a Asker,
        query: Q,
        rules: &'a [DeductiveRule],
        env: &'a E,
    ) -> Pending<'a, Result<Rows<Q::Conclusion>, EvaluationError>>
    where
        Q: Application + ConditionalSend + 'a,
        Q::Conclusion: ConditionalSend,
    {
        Box::pin(async move {
            let mut layer = self.query();
            for rule in rules {
                layer = layer.with(rule.clone());
            }
            let (rows, report) = layer
                .select(query)
                .asked_by(asker)
                .perform(env)
                .try_report()
                .await?;
            Ok(rows_of(rows, &report))
        })
    }

    fn begin<'a>(&'a self, query: AttributeQueryAll, env: &'a E) -> Pending<'a, ()> {
        Box::pin(async move {
            let asker = Asker::default();
            self.begin_for(&asker, query, env).await
        })
    }

    fn begin_for<'a>(
        &'a self,
        asker: &'a Asker,
        query: AttributeQueryAll,
        env: &'a E,
    ) -> Pending<'a, ()> {
        Box::pin(async move {
            let layer = self.query();
            let rows = layer.select(query).asked_by(asker).perform(env);
            let _ = pin!(rows).next().await;
        })
    }
}

/// A stack as it stands: its primary and every layer it holds.
impl<E: Reader> Read<E> for Stack {
    fn read<'a, Q>(
        &'a self,
        query: Q,
        rules: &'a [DeductiveRule],
        env: &'a E,
    ) -> Pending<'a, Result<Rows<Q::Conclusion>, EvaluationError>>
    where
        Q: Application + ConditionalSend + 'a,
        Q::Conclusion: ConditionalSend,
    {
        Box::pin(async move {
            let asker = Asker::default();
            self.read_for(&asker, query, rules, env).await
        })
    }

    fn read_for<'a, Q>(
        &'a self,
        asker: &'a Asker,
        query: Q,
        rules: &'a [DeductiveRule],
        env: &'a E,
    ) -> Pending<'a, Result<Rows<Q::Conclusion>, EvaluationError>>
    where
        Q: Application + ConditionalSend + 'a,
        Q::Conclusion: ConditionalSend,
    {
        Box::pin(async move {
            let mut layer = self.query();
            for rule in rules {
                layer = layer.with(rule.clone());
            }
            let (rows, report) = layer
                .select(query)
                .asked_by(asker)
                .perform(env)
                .try_report()
                .await?;
            Ok(rows_of(rows, &report))
        })
    }

    fn begin<'a>(&'a self, query: AttributeQueryAll, env: &'a E) -> Pending<'a, ()> {
        Box::pin(async move {
            let asker = Asker::default();
            self.begin_for(&asker, query, env).await
        })
    }

    fn begin_for<'a>(
        &'a self,
        asker: &'a Asker,
        query: AttributeQueryAll,
        env: &'a E,
    ) -> Pending<'a, ()> {
        Box::pin(async move {
            let layer = self.query();
            let rows = layer.select(query).asked_by(asker).perform(env);
            let _ = pin!(rows).next().await;
        })
    }
}

/// A transaction on a branch, read with what it stages.
impl<E: Reader> Read<E> for Transaction<&Branch> {
    fn read<'a, Q>(
        &'a self,
        query: Q,
        rules: &'a [DeductiveRule],
        env: &'a E,
    ) -> Pending<'a, Result<Rows<Q::Conclusion>, EvaluationError>>
    where
        Q: Application + ConditionalSend + 'a,
        Q::Conclusion: ConditionalSend,
    {
        Box::pin(async move {
            let mut layer = self.query();
            for rule in rules {
                layer = layer.with_rule(rule.clone());
            }
            let (rows, report) = layer.select(query).perform(env).try_report().await?;
            Ok(rows_of(rows, &report))
        })
    }

    fn begin<'a>(&'a self, query: AttributeQueryAll, env: &'a E) -> Pending<'a, ()> {
        Box::pin(async move {
            let _ = pin!(self.query().select(query).perform(env)).next().await;
        })
    }

    fn begin_commit<'a>(&'a self, env: &'a E) -> Pending<'a, ()> {
        Box::pin(self.read_ahead(env))
    }
}

/// A transaction through a stack, read with what it stages.
impl<E: Reader> Read<E> for StackTransaction<&Branch> {
    fn read<'a, Q>(
        &'a self,
        query: Q,
        rules: &'a [DeductiveRule],
        env: &'a E,
    ) -> Pending<'a, Result<Rows<Q::Conclusion>, EvaluationError>>
    where
        Q: Application + ConditionalSend + 'a,
        Q::Conclusion: ConditionalSend,
    {
        Box::pin(async move {
            let mut layer = self.query();
            for rule in rules {
                layer = layer.with_rule(rule.clone());
            }
            let (rows, report) = layer.select(query).perform(env).try_report().await?;
            Ok(rows_of(rows, &report))
        })
    }

    fn begin<'a>(&'a self, query: AttributeQueryAll, env: &'a E) -> Pending<'a, ()> {
        Box::pin(async move {
            let _ = pin!(self.query().select(query).perform(env)).next().await;
        })
    }

    fn begin_commit<'a>(&'a self, env: &'a E) -> Pending<'a, ()> {
        Box::pin(self.read_ahead(env))
    }
}

/// `rows`, with what `report` says the read left out.
fn rows_of<T>(rows: Vec<T>, report: &Report) -> Rows<T> {
    Rows {
        rows,
        left_out: left_out_of(report.entries()),
    }
}

/// What the store says `entries` left out, in the notation's terms.
pub(crate) fn left_out_of(entries: Vec<Entry>) -> Vec<LeftOut> {
    entries
        .into_iter()
        .map(|entry| match entry {
            Entry::RuleSkipped {
                rule,
                concludes,
                reason,
            } => LeftOut::Rule {
                rule,
                concludes,
                laid: matches!(
                    &reason,
                    dialog_repository::RuleError::Reserved { attribute }
                        if dialog_query::notation::is_laid_only(attribute)
                ),
                reason: reason.to_string(),
            },
            // The rule itself is said beside it, in its stored names.
            Entry::NamesUnread { rule, error } => LeftOut::Other(format!(
                "the names the author of `{rule}` wrote could not be read: {error}"
            )),
            Entry::LayerUnread { layer, reason, .. } => LeftOut::Other(format!(
                "the rules of the layer `{layer}`, which could not be read here: {reason}"
            )),
            // Which rule, by its entity: its relation is not said.
            Entry::RowsLeftOut { rule, limit } => LeftOut::Other(match rule {
                Some(rule) => format!(
                    "rows of the rule `{rule}`, each for a value {limit}, which no value may be"
                ),
                None => format!(
                    "rows of the read itself, each for a value {limit}, which no value may be"
                ),
            }),
            Entry::PassedOver { of, why } => {
                LeftOut::Other(format!("the definition `{of}`: {why}"))
            }
            other => LeftOut::Other(format!("{other:?}")),
        })
        .collect()
}
