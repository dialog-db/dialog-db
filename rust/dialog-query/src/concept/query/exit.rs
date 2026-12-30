//! What a read outside a cycle of rules reads of it.
//!
//! The fixpoint of a cycle yields every candidate of a relation, and a read
//! outside the cycle elects among them, picks from them or holds them as they
//! are stored. The rows that leave are the same for every row the read joins
//! them with. A read in the body of a rule is evaluated for each entity the
//! rule is asked about, so they are kept for the query on its
//! [`Memo`](crate::recall::Memo), and each entity looks its own up.

use super::ahead::Sizes;
use super::fixpoint::{self, Answer};
use super::lookup::{At, Lookup};
use super::nesting::Descent;
use super::rules::ConceptRules;
use super::{ConceptQuery, Election, by_layer, declared, layer_slot, pick_rows};
use crate::attribute::layer::LayersRead;
use crate::concept::descriptor::ConceptDescriptor;
use crate::dependencies::Yielded;
use crate::error::EvaluationError;
use crate::selection::Match;
use crate::selective::Ranking;
use crate::session::ProgramAnalysis;
use crate::term::Term;
use crate::type_system::Type as Kind;
use crate::types::Any;
use futures_util::future::try_join;
use std::sync::{Arc, Mutex};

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

    /// `rows`, of the entries of `concept` no cycle yields, which are elected
    /// or picked already, as they stand beside those that left the cycles.
    fn beside(&self, rows: Vec<Answer>, concept: &ConceptDescriptor) -> Vec<Answer> {
        let Exiting::Elected { stored, .. } = self else {
            return rows;
        };
        let mut taken = Vec::new();
        for mut rows in by_layer(rows, layer_slot(concept)) {
            match stored {
                true => fixpoint::hold(&mut rows),
                false => fixpoint::mark_repeats(&mut rows),
            }
            taken.extend(rows);
        }
        taken
    }

    /// The ranking this picks by, if it picks.
    fn ranking(&self) -> Option<&Ranking> {
        match self {
            Exiting::Elected { .. } => None,
            Exiting::Picked { ranking, .. } => Some(ranking),
        }
    }

    /// The type this reads each value through, if it reads through one.
    fn lens(&self) -> Option<&Kind> {
        match self {
            Exiting::Elected { lens, .. } | Exiting::Picked { lens, .. } => lens.as_ref(),
        }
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

/// The cycles a read goes by.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Way {
    on: Yielded,
    /// The layers the read is in, where some of what it reads is on no cycle:
    /// that is read by the rules that conclude in those layers alone.
    layers: Option<LayersRead>,
}

impl Way {
    /// The way `query` goes by `analysis`.
    fn of(query: &ConceptQuery, analysis: &ProgramAnalysis) -> Self {
        let on = analysis.yielding(query);
        let layers = matches!(on, Yielded::InPart(_))
            .then(|| LayersRead::of(&query.predicate, Some(&query.terms)));
        Self { on, layers }
    }
}

/// The rows that left the cycles of rules a read goes by, by one reading.
#[derive(Debug)]
pub(crate) struct Exit {
    concept: ConceptDescriptor,
    /// What the fixpoint was computed by. A query that sets a rule of the
    /// cycle aside goes on by another analysis, and derives the rows anew.
    analysis: Arc<ProgramAnalysis>,
    way: Way,
    reading: Exiting,
    rows: Vec<Answer>,
    /// Whether some row reads as one before it.
    pub(crate) repeats: bool,
    /// Where the rows of each value are, sorted once a caller asks by one.
    lookup: Mutex<Lookup>,
}

impl Exit {
    /// What `reading` reads of the concept `query` asks for, by the fixpoint
    /// of the cycle that `rules` found it on in `analysis`, evaluated once a
    /// query. Of a keyed collection read whole that is each entry by the cycle
    /// that yields it, and beside them the entries no cycle yields. One kept up by a subscription is carried over its changes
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
        let way = Way::of(query, analysis);
        let memo = env.memo().filter(|_| rules.continuation().is_none());
        if let Some(exit) = memo.and_then(|memo| memo.exit(concept, analysis, &way, &reading)) {
            return Ok(exit);
        }
        if let Some(exit) = descent.settled(concept, analysis, &way, &reading) {
            return Ok(exit);
        }
        // One carried over a change answers for what the change moved alone.
        // Two reads need every row: one that adds the stored claims of a type
        // below, where one may change and no row does, and one whose rows are
        // kept, for reads that ask of every thing. No read is both carried and
        // kept yet: only a subscribed concept is carried, and a premise that
        // has its rows kept has none.
        let typed = matches!(&reading, Exiting::Elected { lens: Some(_), .. });
        let whole = rules.continuation().is_none() || typed || descent.keeps();
        // The rules of the entries no cycle yields are read after the cycles,
        // and what they read is asked for before.
        let beside = query.beside_cycles(rules);
        let sizes = match &beside {
            Some(rest) => Box::pin(query.ask_off(rest, reading.lens(), env)).await?,
            None => Sizes::default(),
        };
        let cycles = Box::pin(query.cycles(rules, whole, env, descent));
        let (rows, ()) = try_join(cycles, Box::pin(sizes.ask(env))).await?;
        // The cycle holds the newest stored value of a cell, whatever its
        // type, and not the one the caller's type elects.
        let rows = match &reading {
            Exiting::Elected {
                lens: Some(kind), ..
            } => {
                let own = rules.implicit();
                let mut rows =
                    fixpoint::with_stored_of(rows, concept, own, kind, env, descent).await?;
                if way.layers.is_some() {
                    rows.retain(|answer| query.on_cycle(rules, answer));
                }
                rows
            }
            _ => rows,
        };
        let mut rows = reading.take(rows, concept)?;
        if let Some(rest) = beside {
            let (lens, ranking) = (reading.lens(), reading.ranking());
            let read = query.read_off(rest, lens, ranking, env, descent);
            let mut rest = Box::pin(read).await?;
            rest.retain(|answer| !query.on_cycle(rules, answer));
            rows.extend(reading.beside(rest, concept));
        }
        let exit = Arc::new(Exit {
            concept: concept.clone(),
            analysis: analysis.clone(),
            way,
            reading,
            repeats: rows.iter().any(|answer| answer.repeats),
            rows,
            lookup: Mutex::default(),
        });
        match memo {
            Some(memo) => memo.remember_exit(exit.clone()),
            // A part of the rows is never kept as them all, also if keeping
            // were switched on since it was asked above. Nothing switches it
            // on in the middle of a read today.
            None if whole => descent.settle(&exit),
            None => {}
        }
        Ok(exit)
    }

    /// How many rows left the cycle.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.rows.len()
    }

    /// Whether this is what `reading` reads of `concept` by `analysis` and
    /// `way`.
    pub(crate) fn answers(
        &self,
        concept: &ConceptDescriptor,
        analysis: &Arc<ProgramAnalysis>,
        way: &Way,
        reading: &Exiting,
    ) -> bool {
        Arc::ptr_eq(&self.analysis, analysis)
            && self.way == *way
            && self.reading == *reading
            && self.concept == *concept
    }

    /// Keep `exit` among `kept`, in place of one of the same reading by an
    /// earlier analysis. Rules that are looked up anew for each entity bring
    /// an analysis each time, and the rows would be held once for every one.
    pub(crate) fn keep(kept: &mut Vec<Arc<Self>>, exit: Arc<Self>) {
        let same = |it: &&mut Arc<Self>| {
            it.way == exit.way && it.reading == exit.reading && it.concept == exit.concept
        };
        match kept.iter_mut().find(same) {
            Some(earlier) => *earlier = exit,
            None => kept.push(exit),
        }
    }

    /// The rows `input` can meet by what it binds to `operands`, in order
    /// ([`Lookup::find`]). The rows are sorted by an operand once for all the
    /// reads of the query, however many there are of one entity each.
    pub(super) fn rows_for<'e, 't>(
        &'e self,
        input: &Match,
        operands: impl Iterator<Item = (&'t str, &'t Term<Any>)>,
    ) -> At<'e, Answer> {
        let mut lookup = self.lookup.lock().expect("lookup lock");
        lookup.find(&self.rows, operands, input)
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::attribute::AttributeStatement;
    use crate::concept::query::fixpoint::Continuation;
    use crate::concept::query::lookup::tally;
    use crate::corpus::Fact;
    use crate::query::Output as _;
    use crate::recall::{BodyMemo as _, evaluations};
    use crate::rule::{DeduceDescriptor, DeductiveRule};
    use crate::session::RuleRegistry;
    use crate::source::test::TestEnv;
    use crate::types::Any;
    use crate::{Entity, Environment, Match, Planner, Premise, Proposition, Relation, Term, Value};
    use anyhow::Result;
    use dialog_peer::helpers::{test_repo, test_session_with_peer};
    use futures_util::stream;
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

    /// `head` of `this` is `is`, where `when` and not `unless`: written as the
    /// notation compiles a rule, whose body is run for each entity it is asked
    /// about.
    fn rule(head: Json, when: Vec<Json>, unless: Option<Json>) -> Result<DeductiveRule> {
        let mut rule = json!({
            "when": when,
            "deduce": [{ "attribute": head, "of": var("this"), "is": var("is") }]
        });
        if let Some(unless) = unless {
            rule["unless"] = json!([unless]);
        }
        Ok(serde_json::from_value::<DeduceDescriptor>(rule)?.compile()?)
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
        let mut query = query.into_iter().map(|premise| -> Result<Premise> {
            Ok(Premise::Assert(serde_json::from_value(premise)?))
        });
        // The documents and their folders are found first, so that what reads
        // the cycle is planned to be asked for each folder.
        let documents: Vec<Premise> = query.next().transpose()?.into_iter().collect();
        let documents: Vec<Match> = Planner::from(documents)
            .plan(&Environment::new())?
            .evaluate(Match::new().seed(), &source)
            .try_vec()
            .await?;
        let mut found = Environment::new();
        found.add("d");
        found.add("x");
        evaluations::take_settled();
        tally::take();
        tally::take_sorted();
        let rows = Planner::from(query.collect::<Result<Vec<_>>>()?)
            .plan(&found)?
            .evaluate(stream::iter(documents.into_iter().map(Ok)), &source)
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

    /// Each entity finds its own among the rows that left the cycle, whether it
    /// asks of a row's subject or by its value. The rows are sorted for that
    /// once a query, however many entities ask.
    #[dialog_common::test]
    async fn it_sorts_the_rows_of_a_cycle_once_for_every_entity_that_asks() -> Result<()> {
        let found = |premise| rule(entity("folder/found"), vec![premise], None);
        let above = entity("folder/above");
        let nearest = json!({
            "assert": {
                "the": { "symbol:": "folder/above" },
                "cardinality": "one",
                "pick": { "aggregate": "max", "listed": [] }
            },
            "where": { "of": var("is"), "is": var("x") }
        });
        let pairs = (0..FOLDERS).flat_map(|at| (0..at).map(move |above| (at, above)));
        for (name, reader, query, expected) in [
            (
                "of its subject",
                Some(found(read(above.clone(), "this", var("is")))?),
                of_each_document(entity("folder/found")),
                pairs.clone().collect::<Vec<_>>(),
            ),
            (
                "by its value",
                Some(found(read(above, "is", var("this")))?),
                of_each_document(entity("folder/found")),
                pairs.map(|(at, above)| (above, at)).collect(),
            ),
            (
                "by the value picked",
                None,
                vec![read(entity("doc/folder"), "d", var("x")), nearest],
                (1..FOLDERS).map(|at| (at - 1, at)).collect(),
            ),
        ] {
            let (rows, evaluated) = asked(reader, query).await?;
            let counted = (evaluated, tally::take_sorted(), tally::take());
            let mut expected: Vec<String> = expected
                .into_iter()
                .map(|(of, is)| format!("doc:{of} folder:{is}"))
                .collect();
            expected.sort();
            assert_eq!(rows, expected, "{name}");
            assert_eq!(counted, (1, 1, expected.len()), "{name}");
        }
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

    /// Where the rules are looked up anew for each entity, the cycle is
    /// evaluated for each, and its rows are held once and not once for each.
    #[dialog_common::test]
    async fn it_holds_the_rows_of_a_cycle_once_where_rules_are_looked_up_anew() -> Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let folder = |at: usize| format!("folder:{at}").parse::<Entity>();
        let mut transaction = branch.transaction();
        for at in 1..FOLDERS {
            transaction = transaction.assert(AttributeStatement {
                the: "folder/parent".parse::<Relation>()?,
                of: folder(at)?,
                is: Value::Entity(folder(at - 1)?),
                cardinality: None,
            });
        }
        transaction.commit().publish().perform(&operator).await?;
        let nearest = || {
            let mut picked = entity("folder/above");
            picked["pick"] = json!("max");
            let body = vec![read(picked, "this", var("is"))];
            rule(entity("folder/nearest"), body, None)
        };
        let mut registry = RuleRegistry::new();
        for rule in above()?.into_iter().chain([nearest()?]) {
            registry.register(rule)?;
        }
        let source = TestEnv::new(&branch, &operator, registry.clone());
        let reader = read(entity("folder/nearest"), "x", var("is"));
        let reader = Premise::Assert(serde_json::from_value(reader)?);
        let mut found = Environment::new();
        found.add("x");
        let plan = Planner::from(vec![reader]).plan(&found)?;
        evaluations::take_settled();
        for at in 1..FOLDERS {
            // What is registered again changes no rule, and what was made of
            // the rules is made anew.
            registry.register(nearest()?)?;
            let mut asked = Match::new();
            asked.bind(&Term::<Any>::var("x"), Value::Entity(folder(at)?))?;
            let rows = plan.clone().evaluate(asked.seed(), &source);
            assert_eq!(rows.try_vec().await?.len(), 1, "{at}");
        }
        assert_eq!(evaluations::take_settled(), FOLDERS - 1, "looked up anew");
        let memo = source.memo().expect("a memo");
        // Each folder with each above it. The one is picked of these later.
        assert_eq!(memo.exits(), [FOLDERS * (FOLDERS - 1) / 2]);
        Ok(())
    }

    /// Rules looked up anew for each entity bring an analysis each time. What
    /// is kept of one reading is what the last of them read, once, and beside
    /// it what another reading read.
    #[dialog_common::test]
    fn it_keeps_one_exit_of_each_reading_whatever_the_analysis() -> Result<()> {
        let concept: ConceptDescriptor =
            serde_json::from_value(json!({ "with": { "is": entity("folder/above") } }))?;
        let elected = |stored| Exiting::Elected { stored, lens: None };
        let way = Way {
            on: Yielded::By(0),
            layers: None,
        };
        let read = |analysis: &Arc<ProgramAnalysis>, stored| {
            Arc::new(Exit {
                concept: concept.clone(),
                analysis: analysis.clone(),
                way: way.clone(),
                reading: elected(stored),
                rows: Vec::new(),
                repeats: false,
                lookup: Mutex::default(),
            })
        };
        let analyses: Vec<_> = (0..3)
            .map(|_| Arc::new(ProgramAnalysis::analyze([])))
            .collect();
        let mut kept = vec![read(&analyses[0], true)];
        for analysis in &analyses {
            Exit::keep(&mut kept, read(analysis, false));
        }
        assert_eq!(kept.len(), 2);
        let answers = |at: usize, stored| {
            let mut kept = kept.iter();
            kept.any(|exit| exit.answers(&concept, &analyses[at], &way, &elected(stored)))
        };
        assert!(answers(0, true));
        assert!(answers(2, false));
        assert!(!answers(0, false) && !answers(1, false));
        Ok(())
    }

    /// A cycle a subscription carries answers for what a change moved alone,
    /// and that is never kept as if it were every row: a read whose rows are
    /// kept takes them all.
    #[dialog_common::test]
    async fn it_keeps_every_row_of_a_cycle_carried_over_a_change() -> Result<()> {
        for keeping in [false, true] {
            let (operator, profile) = test_session_with_peer().await;
            let repo = test_repo(&operator, &profile).await;
            let branch = repo.branch("main").open().perform(&operator).await?;
            let folder = |at: usize| format!("folder:{at}").parse::<Entity>();
            let parent = |at: usize| -> Result<AttributeStatement> {
                Ok(AttributeStatement {
                    the: "folder/parent".parse::<Relation>()?,
                    of: folder(at)?,
                    is: Value::Entity(folder(at - 1)?),
                    cardinality: None,
                })
            };
            let mut transaction = branch.transaction();
            for at in 1..FOLDERS {
                transaction = transaction.assert(parent(at)?);
            }
            transaction.commit().publish().perform(&operator).await?;
            let mut registry = RuleRegistry::new();
            for rule in above()? {
                registry.register(rule)?;
            }
            let query: ConceptQuery =
                serde_json::from_value(read(entity("folder/above"), "this", var("is"))).map(
                    |query: Proposition| match query {
                        Proposition::Concept(query) => query,
                        other => panic!("a read of a concept: {other:?}"),
                    },
                )?;
            let query = query.canonical().clone();
            let analysis = registry.analysis()?;
            let held = Continuation::default();
            let source = TestEnv::new(&branch, &operator, registry.clone());
            let Yielded::By(on) = analysis.yielding(&query) else {
                panic!("read by one cycle");
            };
            let every = held
                .rows(
                    &query.predicate,
                    &analysis,
                    on,
                    &source,
                    &Descent::default(),
                )
                .await?;
            assert_eq!(every.len(), FOLDERS * (FOLDERS - 1) / 2);
            held.settle();

            let added = parent(FOLDERS)?;
            let change = Fact {
                the: "folder/parent".parse()?,
                of: added.of.clone(),
                is: added.is.clone(),
            };
            let transaction = branch.transaction().assert(added);
            transaction.commit().publish().perform(&operator).await?;
            let changed = held.with_changes(Arc::new(vec![change]), Arc::default());
            let rules = registry.acquire(&query.predicate)?;
            let rules = rules.with_continuation(changed);
            let source = TestEnv::new(&branch, &operator, registry.clone());
            let descent = match keeping {
                true => Descent::default().keeping(),
                false => Descent::default().root(),
            };
            let reading = Exiting::Elected {
                stored: false,
                lens: None,
            };
            let read = Exit::of(
                &query,
                &rules,
                &analysis,
                reading.clone(),
                &source,
                &descent,
            );
            let read = read.await?;
            let kept = descent.settled(
                &query.predicate,
                &analysis,
                &Way::of(&query, &analysis),
                &reading,
            );
            match keeping {
                true => assert_eq!(read.rows.len(), FOLDERS * (FOLDERS + 1) / 2),
                false => assert_eq!(read.rows.len(), FOLDERS, "what moved"),
            }
            assert_eq!(
                kept.map(|kept| kept.rows.len()),
                keeping.then_some(read.rows.len())
            );
        }
        Ok(())
    }
}
