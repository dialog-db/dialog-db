//! The rules a read of a relation is answered by, as the engine says.
//!
//! A branch holds rules that no read runs: one that closes a circle with a
//! list or an absence test, one whose body a peer replaced, one of a later
//! release. Which they are is the engine's to say, so a page that draws a view
//! from the form beside its rule asks it here, and works nothing out of its
//! own (#2442).

use dialog_capability::Provider;
use dialog_corpus::{Entity, Relation, Value};
use dialog_query::source::SelectRules;
use dialog_query::stream::TryStreamExt as _;
use dialog_query::{
    Any, Application, AttributeDescriptor, Cardinality, ConceptDescriptor, Conclusion,
    EvaluationError, Match, Scope, Selection, Term,
};
use futures_util::stream;

use crate::Error;

/// What a row names the rule by.
const RULE: &str = "rule";

/// Asks for the rules a read of one relation is answered by. What the engine
/// leaves out, of those rules and of the ones behind them, is in the report of
/// the query.
///
/// It reads what a select of the relation reads to find its rules, and no
/// fact of the relation: the select beside it finds them held.
#[derive(Clone)]
pub(crate) struct Answering(ConceptDescriptor);

/// A rule a read is answered by.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Answers(pub(crate) Entity);

impl Conclusion for Answers {
    fn this(&self) -> &Entity {
        &self.0
    }
}

impl Answering {
    /// The rules a read of `relation` is answered by.
    pub(crate) fn of(relation: &Relation) -> Result<Self, Error> {
        let read = AttributeDescriptor::new(relation.clone().into(), "", Cardinality::Many, None);
        ConceptDescriptor::try_from(vec![("value".to_string(), read)])
            .map(Self)
            .map_err(|error| Error::Refused(error.to_string()))
    }
}

impl Application for Answering {
    type Conclusion = Answers;

    fn evaluate<'a, Env, M: Selection + 'a>(self, _: M, env: &'a Env) -> impl Selection + 'a
    where
        Env: Scope<'a>,
    {
        let asked = async move {
            let rules = match Provider::<SelectRules>::execute(env, self.0).await {
                Ok(rules) => rules,
                // A read of the relation is refused whole and says so itself,
                // where a page asks for one. No rule of it answers.
                Err(EvaluationError::AggregationThroughRecursion { .. }) => {
                    return Ok(stream::iter(Vec::new()));
                }
                Err(error) => return Err(error),
            };
            let held = rules.installed().iter();
            let held = held.flat_map(|rule| rules.held_as(&rule.this()));
            let rows: Vec<Result<Match, EvaluationError>> = held
                .map(|rule| {
                    let mut row = Match::new();
                    row.bind(&Term::<Any>::var(RULE), Value::Entity(rule))?;
                    Ok(row)
                })
                .collect();
            Ok::<_, EvaluationError>(stream::iter(rows))
        };
        stream::once(asked).try_flatten()
    }

    fn realize(&self, input: Match) -> Result<Answers, EvaluationError> {
        let rule = input.lookup(&Term::<Any>::var(RULE))?.content()?;
        Ok(Answers(Entity::try_from(rule)?))
    }
}
