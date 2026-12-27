//! What a read outside a cycle of rules reads of it.
//!
//! The fixpoint of a cycle yields every candidate of a relation, and a read
//! outside the cycle elects among them, picks from them or holds them as they
//! are stored. The rows that leave are the same for every row the read joins
//! them with. A read in the body of a rule is evaluated for each entity the
//! rule is asked about, so they are kept for the query on its
//! [`Memo`](crate::recall::Memo), and each entity looks its own up.

use super::fixpoint::{self, Answer};
use super::nesting::Descent;
use super::rules::ConceptRules;
use super::{ConceptQuery, Election, by_layer, declared, layer_slot, pick_rows};
use crate::concept::descriptor::ConceptDescriptor;
use crate::corpus::Value;
use crate::error::EvaluationError;
use crate::parameters::Parameters;
use crate::selection::Match;
use crate::selective::Ranking;
use crate::session::ProgramAnalysis;
use crate::term::Term;
use crate::type_system::Type as Kind;
use dialog_corpus::Entity;
use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

/// How a read takes the rows of a cycle out of it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Exiting {
    /// Elected by the field's cardinality.
    Elected {
        /// Whether each number is held as it is stored.
        stored: bool,
        /// The type the caller reads an attribute of any type through: among
        /// its values alone the field elects.
        lens: Option<Kind>,
    },
    /// Picked by a ranking, among the values the caller's type reads.
    Picked {
        ranking: Ranking,
        lens: Option<Kind>,
    },
}

impl Exiting {
    /// What leaves of `rows`, every candidate of `concept`: of each layer on
    /// its own, where the concept binds the layer of a row.
    fn take(
        &self,
        rows: Vec<Answer>,
        concept: &ConceptDescriptor,
    ) -> Result<Vec<Answer>, EvaluationError> {
        let mut taken = Vec::new();
        for rows in by_layer(rows, layer_slot(concept)) {
            taken.extend(self.take_within(rows, concept)?);
        }
        Ok(taken)
    }

    /// What leaves of `rows`, every candidate of `concept` in one layer, or in
    /// all of them where it binds none.
    fn take_within(
        &self,
        rows: Vec<Answer>,
        concept: &ConceptDescriptor,
    ) -> Result<Vec<Answer>, EvaluationError> {
        let mut rows = fixpoint::read_out(rows, concept);
        match self {
            // The component yields its candidates as a set; a read under
            // cardinality one elects one of them at the exit, so a reader
            // outside the component sees one value. Each row stands as the
            // newest fact any of its derivations consumed, ranked past the
            // values of its cell it displaced, so it competes as it would
            // had its relation not been recursive.
            Exiting::Elected { stored, lens } => {
                if let Some((name, field)) = concept.attribute_field() {
                    let election = Election::of(field);
                    if election.elects() {
                        // What the type does not read is a value of another
                        // attribute, and is no candidate.
                        if let Some(lens) = lens {
                            rows.retain(|answer| {
                                let value = answer.row.get(name);
                                value.is_some_and(|value| lens.reads(value))
                            });
                        }
                        rows = election.elect_component(rows, name)?;
                    }
                }
                match stored {
                    true => fixpoint::hold(&mut rows),
                    false => fixpoint::mark_repeats(&mut rows),
                }
                Ok(rows)
            }
            // What the type of the field or of the caller's variable does
            // not read is a value of another attribute, and is no candidate.
            Exiting::Picked { ranking, lens } => {
                rows.retain(|answer| {
                    answer
                        .row
                        .get(ConceptDescriptor::VALUE)
                        .is_some_and(|value| lens.as_ref().is_none_or(|kind| kind.reads(value)))
                });
                fixpoint::rank_successions(&mut rows, ConceptDescriptor::VALUE);
                Ok(pick_rows(rows, ranking, declared(concept).as_ref()))
            }
        }
    }
}

/// The rows that left a cycle of rules by one reading.
#[derive(Debug)]
pub(crate) struct Exit {
    concept: ConceptDescriptor,
    /// What the fixpoint was computed by. A query that sets a rule of the
    /// cycle aside goes on by another analysis, and derives the rows anew.
    analysis: Arc<ProgramAnalysis>,
    reading: Exiting,
    rows: Vec<Answer>,
    /// Whether some row reads as one before it.
    pub(crate) repeats: bool,
    /// Where the rows of each entity are, once one is asked for.
    by_entity: OnceLock<HashMap<Entity, Vec<usize>>>,
}

impl Exit {
    /// What `reading` reads of the concept `query` asks for, by the fixpoint
    /// of the cycle that `rules` found it on in `analysis`, evaluated once a
    /// query. One kept up by a subscription is carried over its changes
    /// instead, and its rows are kept for one read that asks for that
    /// ([`Descent::keeping`]).
    pub(crate) async fn of<'a, Env>(
        query: &ConceptQuery,
        rules: &ConceptRules,
        analysis: &Arc<ProgramAnalysis>,
        reading: Exiting,
        env: &'a Env,
        descent: &Descent<'a>,
    ) -> Result<Arc<Self>, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let concept = &query.predicate;
        let memo = env.memo().filter(|_| rules.continuation().is_none());
        if let Some(exit) = memo.and_then(|memo| memo.exit(concept, analysis, &reading)) {
            return Ok(exit);
        }
        if let Some(exit) = descent.settled(concept, analysis, &reading) {
            return Ok(exit);
        }
        let rows = match rules.continuation() {
            Some(continuation) => {
                // One carried over a change answers for what the change moved
                // alone. Two reads need every row: one that adds the stored
                // claims of a type below, where one may change and no row
                // does, and one whose rows are kept, for reads that ask of
                // every thing.
                let typed = matches!(&reading, Exiting::Elected { lens: Some(_), .. });
                let continuation = match typed || descent.keeps() {
                    true => continuation.clone().whole(),
                    false => continuation.clone(),
                };
                continuation.rows(concept, analysis, env, descent).await?
            }
            None => fixpoint::evaluate_within(concept, analysis, env, descent).await?,
        };
        // The cycle holds the newest stored value of a cell, whatever its
        // type, and not the one the caller's type elects.
        let rows = match &reading {
            Exiting::Elected {
                lens: Some(kind), ..
            } => {
                let own = rules.implicit();
                fixpoint::with_stored_of(rows, concept, own, kind, env, descent).await?
            }
            _ => rows,
        };
        let rows = reading.take(rows, concept)?;
        let exit = Arc::new(Exit {
            concept: concept.clone(),
            analysis: analysis.clone(),
            reading,
            repeats: rows.iter().any(|answer| answer.repeats),
            rows,
            by_entity: OnceLock::new(),
        });
        match memo {
            Some(memo) => memo.remember_exit(exit.clone()),
            None => descent.settle(&exit),
        }
        Ok(exit)
    }

    /// Whether this is what `reading` reads of `concept` by `analysis`.
    pub(crate) fn answers(
        &self,
        concept: &ConceptDescriptor,
        analysis: &Arc<ProgramAnalysis>,
        reading: &Exiting,
    ) -> bool {
        Arc::ptr_eq(&self.analysis, analysis)
            && self.reading == *reading
            && self.concept == *concept
    }

    /// The rows `input` may meet as `terms` ask, in order: those of the
    /// entity it asks about, or every one where it names none.
    pub(crate) fn rows_for<'e>(
        &'e self,
        input: &Match,
        terms: &Parameters,
    ) -> impl Iterator<Item = &'e Answer> + use<'e> {
        let asked = match terms.get("this") {
            Some(Term::Constant(value)) => Some(value),
            Some(Term::Variable {
                name: Some(name), ..
            }) => input.value_of(name),
            _ => None,
        };
        let own = match asked {
            Some(Value::Entity(entity)) => {
                Some(self.by_entity().get(entity).map_or(&[][..], Vec::as_slice))
            }
            _ => None,
        };
        let every = own.is_none().then_some(self.rows.iter());
        let own = own.unwrap_or_default().iter().map(|at| &self.rows[*at]);
        every.into_iter().flatten().chain(own)
    }

    fn by_entity(&self) -> &HashMap<Entity, Vec<usize>> {
        self.by_entity.get_or_init(|| {
            let mut index: HashMap<Entity, Vec<usize>> = HashMap::new();
            for (at, answer) in self.rows.iter().enumerate() {
                if let Some(Value::Entity(entity)) = answer.row.get("this") {
                    index.entry(entity.clone()).or_default().push(at);
                }
            }
            index
        })
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use crate::attribute::AttributeStatement;
    use crate::query::Output as _;
    use crate::recall::evaluations;
    use crate::rule::{DeductiveRule, DeductiveRuleDescriptor};
    use crate::session::RuleRegistry;
    use crate::source::test::TestEnv;
    use crate::types::Any;
    use crate::{Entity, Environment, Match, Planner, Premise, Proposition, Relation, Term, Value};
    use anyhow::Result;
    use dialog_peer::helpers::{test_repo, test_session_with_peer};
    use serde_json::{Value as Json, json};

    /// How many folders each test reads through.
    const FOLDERS: usize = 9;

    fn var(name: &str) -> Json {
        json!({ "?": { "name": name } })
    }

    fn entity(the: &str) -> Json {
        json!({ "the": the, "as": "entity:", "cardinality": "many" })
    }

    fn text(the: &str) -> Json {
        json!({ "the": the, "as": "text:", "cardinality": "many" })
    }

    /// A read of `field` of `this` as `value`.
    fn read(field: Json, this: &str, value: Json) -> Json {
        json!({
            "assert": { "with": { "is": field } },
            "where": { "this": var(this), "is": value }
        })
    }

    /// `head` of `this` is `is`, where `when` and not `unless`.
    fn rule(head: Json, when: Vec<Json>, unless: Option<Json>) -> Result<DeductiveRule> {
        let mut rule = json!({ "deduce": { "with": { "is": head } }, "when": when });
        if let Some(unless) = unless {
            rule["unless"] = json!([unless]);
        }
        Ok(serde_json::from_value::<DeductiveRuleDescriptor>(rule)?.compile()?)
    }

    /// The folders above a folder, by a recursive pair of rules.
    fn above() -> Result<Vec<DeductiveRule>> {
        let parent = || entity("folder/parent");
        Ok(vec![
            rule(
                entity("folder/above"),
                vec![read(parent(), "this", var("is"))],
                None,
            )?,
            rule(
                entity("folder/above"),
                vec![
                    read(entity("folder/above"), "this", var("y")),
                    read(parent(), "y", var("is")),
                ],
                None,
            )?,
        ])
    }

    /// The rows of `query` over a chain of folders, each in a document of its
    /// own, with the rules of [`above`] and `reader`: `d` and `is` of each,
    /// sorted. And how often a cycle of rules was evaluated for them.
    async fn asked(
        reader: Option<DeductiveRule>,
        query: Vec<Json>,
    ) -> Result<(Vec<String>, usize)> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let folder = |at: usize| format!("folder:{at}").parse::<Entity>();
        let fact = |the: &str, of: Entity, is: Value| -> Result<AttributeStatement> {
            Ok(AttributeStatement {
                the: the.parse::<Relation>()?,
                of,
                is,
                cardinality: None,
            })
        };
        let mut transaction = branch.transaction();
        for at in 0..FOLDERS {
            let title = Value::String(format!("title {at}"));
            transaction = transaction
                .assert(fact("folder/title", folder(at)?, title)?)
                .assert(fact(
                    "doc/folder",
                    format!("doc:{at}").parse()?,
                    Value::Entity(folder(at)?),
                )?);
            if at > 0 {
                let parent = Value::Entity(folder(at - 1)?);
                transaction = transaction.assert(fact("folder/parent", folder(at)?, parent)?);
            }
        }
        transaction.commit().publish().perform(&operator).await?;
        let mut registry = RuleRegistry::new();
        for rule in above()?.into_iter().chain(reader) {
            registry.register(rule)?;
        }
        let source = TestEnv::new(&branch, &operator, registry);
        let premises = query
            .into_iter()
            .map(|premise| {
                Ok(Premise::Assert(serde_json::from_value::<Proposition>(
                    premise,
                )?))
            })
            .collect::<Result<Vec<_>>>()?;
        evaluations::take_settled();
        let rows = Planner::from(premises)
            .plan(&Environment::new())?
            .evaluate(Match::new().seed(), &source)
            .try_vec()
            .await?;
        let evaluated = evaluations::take_settled();
        let mut said = Vec::new();
        for row in rows {
            let of = row.lookup(&Term::<Any>::var("d"))?.content()?;
            let is = row.lookup(&Term::<Any>::var("is"))?.content()?;
            said.push(format!("{} {}", said_as(&of), said_as(&is)));
        }
        said.sort();
        Ok((said, evaluated))
    }

    fn said_as(value: &Value) -> String {
        match value {
            Value::Entity(entity) => entity.to_string(),
            Value::String(text) => text.clone(),
            other => format!("{other:?}"),
        }
    }

    /// The folder of each document, and `field` of that folder.
    fn of_each_document(field: Json) -> Vec<Json> {
        vec![
            read(entity("doc/folder"), "d", var("x")),
            read(field, "x", var("is")),
        ]
    }

    /// A rule that reads a cycle has its body run for each entity it is asked
    /// about, and the cycle is evaluated once for them all (#1671).
    #[dialog_common::test]
    async fn it_evaluates_a_cycle_once_for_every_entity_a_rule_is_asked_about() -> Result<()> {
        let titles = rule(
            text("folder/titles"),
            vec![
                read(entity("folder/above"), "this", var("y")),
                read(text("folder/title"), "y", var("is")),
            ],
            None,
        )?;
        let (rows, evaluated) =
            asked(Some(titles), of_each_document(text("folder/titles"))).await?;
        let mut expected = Vec::new();
        for at in 0..FOLDERS {
            expected.extend((0..at).map(|above| format!("doc:{at} title {above}")));
        }
        expected.sort();
        assert_eq!(rows, expected);
        assert_eq!(evaluated, 1);
        Ok(())
    }

    /// The same where the rule picks one of the values the cycle derives.
    #[dialog_common::test]
    async fn it_evaluates_a_cycle_once_for_every_entity_a_pick_is_of() -> Result<()> {
        let mut picked = entity("folder/above");
        picked["pick"] = json!("max");
        let nearest = rule(
            entity("folder/nearest"),
            vec![read(picked, "this", var("is"))],
            None,
        )?;
        let (rows, evaluated) =
            asked(Some(nearest), of_each_document(entity("folder/nearest"))).await?;
        let expected: Vec<String> = (1..FOLDERS)
            .map(|at| format!("doc:{at} folder:{}", at - 1))
            .collect();
        assert_eq!(rows, expected);
        assert_eq!(evaluated, 1);
        Ok(())
    }

    /// The same where the rule holds unless the cycle derives a value.
    #[dialog_common::test]
    async fn it_evaluates_a_cycle_once_for_every_entity_an_absence_is_of() -> Result<()> {
        let outside = rule(
            text("folder/outside"),
            vec![read(text("folder/title"), "this", var("is"))],
            Some(read(
                entity("folder/above"),
                "this",
                json!({ "entity:": "folder:3" }),
            )),
        )?;
        let (rows, evaluated) =
            asked(Some(outside), of_each_document(text("folder/outside"))).await?;
        let expected: Vec<String> = (0..4).map(|at| format!("doc:{at} title {at}")).collect();
        assert_eq!(rows, expected);
        assert_eq!(evaluated, 1);
        Ok(())
    }

    /// The same for a read that says a layer: the primary one, where what these
    /// rules derive is found, or each, bound to a variable.
    #[dialog_common::test]
    async fn it_evaluates_a_cycle_once_for_every_entity_asked_in_a_layer() -> Result<()> {
        for layer in [json!({ "entity:": "memory:" }), var("layer")] {
            let titles = rule(
                text("folder/titles"),
                vec![
                    read(entity("folder/above"), "this", var("y")),
                    read(text("folder/title"), "y", var("is")),
                ],
                None,
            )?;
            let query = vec![
                read(entity("doc/folder"), "d", var("x")),
                json!({
                    "assert": { "the": { "symbol:": "folder/titles" }, "cardinality": "many" },
                    "where": { "of": var("x"), "is": var("is"), "in": layer }
                }),
            ];
            let (rows, evaluated) = asked(Some(titles), query).await?;
            assert_eq!(rows.len(), FOLDERS * (FOLDERS - 1) / 2, "{layer}");
            assert_eq!(evaluated, 1, "{layer}");
        }
        Ok(())
    }
}
