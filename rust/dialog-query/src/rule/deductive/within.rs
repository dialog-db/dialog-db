//! A rule evaluated within one layer: what a read of its concept `:in` a
//! layer evaluates (taken by agents 2026-12-19, to confirm).
//!
//! A concept's rule is stored with no layer: its body reads each relation
//! as its author wrote it, most often naming no layer, and so electing
//! one value across every layer. A read of the concept `:in` a layer asks
//! for the concept as that layer holds it. It is answered by the rule's
//! body with every member that names no layer read in one layer, the same
//! layer for all of them: the variable [`LAYER`]. A member naming its own
//! layer keeps it, as SPARQL's inner `GRAPH` wins over an outer one. A
//! concept premise of the body is read in that layer too, so a concept
//! built of concepts is evaluated within the layer to any depth.
//!
//! The rule rewritten is never stored and has an identity of its own: the
//! stored rule, and so what an older release reads, does not change.
//!
//! A negated member (`unless`) and an optional member naming no layer are
//! read within the layer too: a negated one as SPARQL's `FILTER NOT
//! EXISTS` inside a `GRAPH`, the deduction holding in a layer where the
//! layer holds no match of it, and an optional one as an `OPTIONAL`
//! inside it. A member written `:in _` says which layers it reads, every
//! one, and keeps them as a member naming its layer keeps it (see
//! [`layer`](crate::attribute::layer)).
//!
//! Which layer [`LAYER`] holds is [`Within`]: for a read naming one layer,
//! that layer, bound before any member runs; for a read binding each
//! layer, each layer a positive member of the body binds it to. An
//! optional or a negated member binds no layer, and runs once a positive
//! member has bound it; in a body whose every positive member names its
//! own layer, nothing binds a layer for a read binding each, and the rule
//! is not rewritten for it. A read naming one layer evaluates such a body
//! within it all the same, each member in the layer it names, so the
//! deduction lies in the layer read (decision A', taken by agents
//! 2026-12-20, to confirm: a read naming no layer reads the primary, so a
//! definition pinned to its own layers must answer a read in one).
//!
//! A member reading a relation or a concept derived on a cycle of rules
//! is not rewritten: a cycle is evaluated by its fixpoint, whose rows keep
//! no layer, so such a member reads every layer, as it did before reads
//! `:in` a layer evaluated a body within the layer. Which members read
//! one is the program's to say, and the caller's to give
//! ([`DeductiveRule::within_layer`]).
//!
//! A rule that folds is rewritten as any other, and folds the rows of each
//! layer apart ([`DeductiveRule::reducer`]): read in one layer it folds what
//! that layer holds, and read in each, once for each, so a value two layers
//! hold counts in both.

use super::DeductiveRule;
use crate::attribute::layer::{each_place, every_layer, unsaid};
use crate::concept::descriptor::ConceptDescriptor;
use crate::concept::query::ConceptQuery;
use crate::constraint::Constraint;
use crate::constraint::equality::Equality;
use crate::corpus::{Entity, Value};
use crate::error::TypeError;
use crate::negation::Negation;
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::proposition::shaped::Shaped;
use crate::reduce::ReduceSpec;
use crate::rule::compile_within;
use crate::rule::deductive::rename::variables;
use crate::term::Term;
use crate::types::Any;
#[cfg(test)]
use std::cell::Cell;
use std::sync::Arc;

/// The variable the members of a rule rewritten [within a
/// layer](DeductiveRule::within_layer) read their layer by. No author can
/// name it: a variable an author writes never begins with `~`, and the
/// canonical names a rule's locals are given are `~` and a number.
pub(crate) const LAYER: &str = "~within";

/// Which layer the members of a rule rewritten within a layer read in.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum Within {
    /// Each layer a positive member binds [`LAYER`] to: a read binding
    /// the layer.
    Each,
    /// The one layer a read names, by a constant or a variable bound
    /// before it: [`LAYER`] is bound to it before any member runs.
    Layer(Entity),
    /// None: each member reads every layer, and answers what it keeps
    /// once for each place it lies in ([`each_place`]). For a read binding
    /// each layer of a body that binds none, whose members say where its
    /// deductions lie, and for what those members read, at any depth.
    Places,
}

impl Within {
    /// The bytes telling this layer apart in a plan's key.
    pub(crate) fn key(&self) -> Vec<u8> {
        match self {
            Within::Each => b"each".to_vec(),
            Within::Places => b"places".to_vec(),
            Within::Layer(layer) => [b"layer ".as_slice(), layer.to_string().as_bytes()].concat(),
        }
    }
}

impl DeductiveRule {
    /// This rule with every member of its body that names no layer read
    /// in the layer `within` says, but the premises at the indices in
    /// `cyclic`, which read what a cycle of rules derives and are kept as
    /// they are (see the module). `None` where nothing would bind the
    /// layer, or, for a read binding each layer or
    /// a body reading a cycle and no member said to read every layer,
    /// where no member changes. A read naming one
    /// layer of a body whose every member names its own is the body with
    /// [`LAYER`] bound to it, so its deduction lies in that layer.
    ///
    /// The rule rewritten is planned under `plan_key` where one is given:
    /// it has no identity of its own to be planned under.
    pub(crate) fn within_layer(
        &self,
        within: &Within,
        cyclic: &[usize],
        plan_key: Option<(Entity, Vec<u8>)>,
    ) -> Result<Option<Self>, TypeError> {
        // A fold answers once for a group, not for each place a member
        // lies in.
        if !self.reduce().is_empty() && *within == Within::Places {
            return Ok(None);
        }
        #[cfg(test)]
        if FAIL_WITHIN.with(Cell::get) {
            return Err(TypeError::TypeInference {
                reason: "a rewriting within a layer made to fail".to_string(),
            });
        }
        if *within == Within::Places {
            return self.by_place(cyclic, plan_key);
        }
        let mut binds = false;
        let mut changed = false;
        let mut everywhere = false;
        let mut premises = Vec::with_capacity(self.analysis.premises.len() + 1);
        for (index, premise) in self.analysis.premises.iter().enumerate() {
            let rewritten = if cyclic.contains(&index) {
                None
            } else {
                match premise {
                    Premise::Assert(proposition) => layered(proposition)?.map(|layered| {
                        binds |= binds_layer(proposition);
                        Premise::Assert(layered)
                    }),
                    Premise::Unless(Negation(proposition)) => {
                        layered(proposition)?.map(|layered| Premise::Unless(Negation(layered)))
                    }
                }
            };
            changed |= rewritten.is_some();
            everywhere |= reads_every_layer(premise);
            premises.push(rewritten.unwrap_or_else(|| premise.clone()));
        }
        match within {
            // A read naming one layer evaluates within it a body whose
            // every member names its own layer too, as SPARQL's
            // `GRAPH <g> { GRAPH <h> { … } }` answers the inner pattern:
            // the deduction lies in the layer read (decision A', taken by
            // agents 2026-12-20, to confirm). A body reading a cycle of
            // rules keeps the placement it had, unless a member is said to
            // read every layer: beside one the cycle, which reads every
            // layer too, holds within whichever layer is read.
            Within::Layer(_) if !changed && !everywhere && !cyclic.is_empty() => {
                return Ok(None);
            }
            Within::Each if !changed => return Ok(None),
            Within::Each if !binds => return Ok(None),
            Within::Each | Within::Places => {}
            // The layer named is bound before any member runs, so every
            // member reads it, an optional or a negated one too.
            Within::Layer(layer) => premises.insert(
                0,
                Premise::Assert(Proposition::Constraint(Constraint::Equality(
                    Equality::new(
                        Term::<Any>::var(LAYER),
                        Term::<Any>::Constant(Value::Entity(layer.clone())),
                    ),
                ))),
            ),
        }
        self.running(premises, plan_key).map(Some)
    }

    /// This rule with every positive member of its body that names no
    /// layer, or is written `:in _`, answering what it keeps once for each
    /// place it lies in ([`Within::Places`]). A member under `unless` asks
    /// only whether there is a match, and is kept as it is. `None` where no
    /// member changes.
    fn by_place(
        &self,
        cyclic: &[usize],
        plan_key: Option<(Entity, Vec<u8>)>,
    ) -> Result<Option<Self>, TypeError> {
        let mut changed = false;
        let mut premises = Vec::with_capacity(self.analysis.premises.len());
        for (index, premise) in self.analysis.premises.iter().enumerate() {
            let placed = match premise {
                Premise::Assert(proposition) if !cyclic.contains(&index) => placed(proposition)?,
                _ => None,
            };
            changed |= placed.is_some();
            premises.push(placed.map_or_else(|| premise.clone(), Premise::Assert));
        }
        match changed {
            true => self.running(premises, plan_key).map(Some),
            false => Ok(None),
        }
    }

    /// This rule over `premises`, planned under `plan_key` where one is
    /// given.
    fn running(
        &self,
        premises: Vec<Premise>,
        plan_key: Option<(Entity, Vec<u8>)>,
    ) -> Result<Self, TypeError> {
        // Compiled to run as it is written, so the body reads its layer by
        // [`LAYER`] and a reader finds it there; a canonical spelling,
        // taken on first ask, would rename it. The head is kept as it is,
        // its writes among it, so a head split from this rule takes its
        // layer from the write it concludes.
        let head = self
            .analysis
            .writes
            .as_deref()
            .map(|writes| (writes.clone(), self.analysis.shaped));
        let reduce = self
            .reduce()
            .iter()
            .map(|entry| (entry.field.clone(), ReduceSpec::from(entry)))
            .collect();
        let mut rule: Self = compile_within(self.conclusion().clone(), premises, reduce, head)?;
        if let Some(key) = plan_key
            && let Some(analysis) = Arc::get_mut(&mut rule.analysis)
        {
            analysis.plan_key = Some(Arc::new(key));
        }
        Ok(rule)
    }

    /// Whether this rule is one rewritten within a layer, whose body binds
    /// [`LAYER`].
    pub(crate) fn reads_within(&self) -> bool {
        variables(&self.analysis.premises)
            .iter()
            .any(|variable| variable.as_str() == LAYER)
    }

    /// Whether this rule, which a read binding each layer evaluates as it
    /// is, would be evaluated within any one layer a read names, its body
    /// reading the same in each: its deductions then hold within every
    /// layer, and where one lies only says where it is answered. `cyclic`
    /// is as [`within_layer`](Self::within_layer) takes it.
    pub(crate) fn holds_in_every_layer(&self, cyclic: &[usize]) -> Result<bool, TypeError> {
        if !self.reduce().is_empty() {
            return Ok(false);
        }
        if cyclic.is_empty() {
            return Ok(true);
        }
        for (index, premise) in self.analysis.premises.iter().enumerate() {
            let (Premise::Assert(proposition) | Premise::Unless(Negation(proposition))) = premise;
            if reads_every_layer(premise)
                || (!cyclic.contains(&index) && layered(proposition)?.is_some())
            {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

#[cfg(test)]
thread_local! {
    /// Whether this thread's rewritings within a layer fail, so a test
    /// can reach the error a reader is given for one.
    static FAIL_WITHIN: Cell<bool> = const { Cell::new(false) };
}

/// Runs `read` with every rewriting within a layer this thread makes
/// failing (see [`DeductiveRule::within_layer`]).
#[cfg(test)]
pub(crate) async fn with_failing_rewrite<R>(read: impl AsyncFnOnce() -> R) -> R {
    FAIL_WITHIN.with(|flag| flag.set(true));
    let result = read().await;
    FAIL_WITHIN.with(|flag| flag.set(false));
    result
}

/// Whether `premise` says that it reads every layer, `:in _`.
fn reads_every_layer(premise: &Premise) -> bool {
    let (Premise::Assert(proposition) | Premise::Unless(Negation(proposition))) = premise;
    let layer = match proposition {
        Proposition::Attribute(query) => query.layer(),
        Proposition::OptionalAttribute(query) => query.query().layer(),
        Proposition::Shaped(shaped) => match &**shaped {
            Shaped::Read(read) => &read.layer,
            _ => return false,
        },
        Proposition::Concept(query) => {
            return query
                .predicate
                .with()
                .iter()
                .any(|(_, field)| field.descriptor().layer() == Some(&every_layer()));
        }
        _ => return false,
    };
    *layer == every_layer()
}

/// Whether a positive member reading `proposition` binds the layer it
/// reads in: an optional read binds none where the entity holds nothing.
fn binds_layer(proposition: &Proposition) -> bool {
    match proposition {
        Proposition::OptionalAttribute(_) => false,
        Proposition::Shaped(shaped) => match &**shaped {
            Shaped::Read(read) => !read.optional,
            _ => false,
        },
        _ => true,
    }
}

/// The variable term [`LAYER`].
fn layer() -> Term<Entity> {
    Term::var(LAYER)
}

/// `proposition` read in [`LAYER`], or `None` where it names its own
/// layer or reads none.
fn layered(proposition: &Proposition) -> Result<Option<Proposition>, TypeError> {
    let layered = match proposition {
        Proposition::Attribute(query) if unsaid(query.layer()) => {
            Proposition::Attribute(Box::new((**query).clone().with_layer(layer())))
        }
        Proposition::OptionalAttribute(query) if unsaid(query.query().layer()) => {
            Proposition::OptionalAttribute(Box::new((**query).clone().with_layer(layer())))
        }
        Proposition::Shaped(shaped) => match &**shaped {
            Shaped::Read(read) if unsaid(&read.layer) => {
                let mut read = read.clone();
                read.layer = layer();
                Proposition::Shaped(Box::new(Shaped::Read(read)))
            }
            _ => return Ok(None),
        },
        Proposition::Concept(query) => match concept_within(query)? {
            Some(query) => Proposition::Concept(query),
            None => return Ok(None),
        },
        _ => return Ok(None),
    };
    Ok(Some(layered))
}

/// `proposition` answering once for each place ([`each_place`]), or `None`
/// where it names its layer or reads none.
fn placed(proposition: &Proposition) -> Result<Option<Proposition>, TypeError> {
    let every = |layer: &Term<Entity>| unsaid(layer) || *layer == every_layer();
    Ok(Some(match proposition {
        Proposition::Attribute(query) if every(query.layer()) => {
            Proposition::Attribute(Box::new((**query).clone().with_layer(each_place())))
        }
        Proposition::OptionalAttribute(query) if every(query.query().layer()) => {
            Proposition::OptionalAttribute(Box::new((**query).clone().with_layer(each_place())))
        }
        Proposition::Shaped(shaped) => match &**shaped {
            Shaped::Read(read) if every(&read.layer) => {
                let mut read = read.clone();
                read.layer = each_place();
                Proposition::Shaped(Box::new(Shaped::Read(read)))
            }
            _ => return Ok(None),
        },
        Proposition::Concept(query) => {
            let mut changed = false;
            let mut fields = Vec::new();
            for (name, field) in query.predicate.with().iter() {
                let every = field.descriptor().layer().is_none_or(every);
                changed |= every;
                let field = match every {
                    true => field.in_layer(each_place()),
                    false => field.clone(),
                };
                fields.push((name.to_string(), field));
            }
            if !changed {
                return Ok(None);
            }
            Proposition::Concept(ConceptQuery {
                predicate: ConceptDescriptor::try_from(fields)?,
                terms: query.terms.clone(),
            })
        }
        _ => return Ok(None),
    }))
}

/// `query` with each field that names no layer read in [`LAYER`], under a
/// slot of its own, `title/in`, as a read written `:in` binds it; `None`
/// when every field names its own.
fn concept_within(query: &ConceptQuery) -> Result<Option<ConceptQuery>, TypeError> {
    let mut terms = query.terms.clone();
    let mut changed = false;
    let mut fields = Vec::new();
    for (name, field) in query.predicate.with().iter() {
        if field.descriptor().layer().is_some() {
            fields.push((name.to_string(), field.clone()));
            continue;
        }
        let mut slot = format!("{name}/in");
        while terms.contains(&slot) || query.predicate.binds(&slot) {
            slot.push('~');
        }
        terms.set(slot.clone(), Term::<Any>::var(LAYER));
        fields.push((name.to_string(), field.in_layer(Term::var(&slot))));
        changed = true;
    }
    if !changed {
        return Ok(None);
    }
    Ok(Some(ConceptQuery {
        predicate: ConceptDescriptor::try_from(fields)?,
        terms,
    }))
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::attribute::query::AttributeQuery;
    use crate::attribute::{AttributeDescriptor, Relation};
    use crate::concept::query::ConceptRules;
    use crate::concept::query::PlanCache;
    use crate::concept::query::adornment::Adornment;
    use crate::environment::Environment;
    use crate::optional::OptionalAttributeQuery;
    use crate::parameters::Parameters;
    use crate::{Cardinality, EvaluationError, Type, Write};

    /// A concept of one text field, `shown`, over `the`.
    fn concept(the: &str) -> ConceptDescriptor {
        ConceptDescriptor::try_from(vec![(
            "shown",
            AttributeDescriptor::new(
                the.parse().expect("a relation"),
                "",
                Cardinality::One,
                Some(Type::String),
            ),
        )])
        .expect("a concept")
    }

    /// A read of `the` of `this`, binding `is`, in `layer`.
    fn read(the: &str, is: Term<Any>, layer: Term<Entity>) -> AttributeQuery {
        AttributeQuery::new(
            Term::from(the.parse::<Relation>().expect("a relation")),
            Term::<Entity>::var("this"),
            is,
            Term::blank(),
            Some(Cardinality::One),
        )
        .with_layer(layer)
    }

    /// The layer each positive attribute read of `rule` reads, and each
    /// negated one, in the rule's order.
    fn layers(rule: &DeductiveRule) -> (Vec<Term<Entity>>, Vec<Term<Entity>>) {
        let mut asserted = Vec::new();
        let mut negated = Vec::new();
        for premise in &rule.analysis().premises {
            match premise {
                Premise::Assert(Proposition::Attribute(query)) => {
                    asserted.push(query.layer().clone())
                }
                Premise::Unless(Negation(Proposition::Attribute(query))) => {
                    negated.push(query.layer().clone())
                }
                _ => {}
            }
        }
        (asserted, negated)
    }

    /// `premise` read in [`LAYER`], or `None` where it names its own
    /// layer, reads none, or is negated.
    fn within(premise: &Premise) -> Option<Premise> {
        let Premise::Assert(proposition) = premise else {
            return None;
        };
        layered(proposition)
            .expect("the premise rewrites")
            .map(Premise::Assert)
    }

    /// A rule of a read naming no layer, one naming the session, and a
    /// negated read naming none.
    fn mixed() -> DeductiveRule {
        let session: Entity = "session:".parse().expect("a layer");
        DeductiveRule::new(
            concept("probe.within/shown"),
            vec![
                read("probe.within/title", Term::var("shown"), Term::blank()).into(),
                read(
                    "probe.within/flag",
                    Term::blank(),
                    Term::Constant(session.into()),
                )
                .into(),
                Premise::Unless(Negation(Proposition::Attribute(Box::new(read(
                    "probe.within/done",
                    Term::blank(),
                    Term::blank(),
                ))))),
            ],
        )
        .expect("the rule compiles")
    }

    /// Each member naming no layer, positive or negated, reads in
    /// [`LAYER`]; a member naming its own layer keeps it. The stored rule
    /// is not changed: its identity is what it was, and the rewritten rule
    /// has one of its own.
    #[dialog_common::test]
    fn it_reads_each_member_naming_no_layer_in_the_layer() -> anyhow::Result<()> {
        let rule = mixed();
        let identity = rule.this();
        let within = rule
            .within_layer(&Within::Each, &[], None)?
            .ok_or_else(|| anyhow::anyhow!("a member names no layer"))?;
        let (asserted, negated) = layers(&within);
        assert_eq!(asserted.len(), 2, "{asserted:?}");
        assert!(asserted.contains(&Term::var(LAYER)), "{asserted:?}");
        assert!(
            asserted.contains(&Term::Constant("session:".parse::<Entity>()?.into())),
            "{asserted:?}"
        );
        assert_eq!(negated, vec![Term::var(LAYER)]);
        assert_eq!(rule.this(), identity, "the stored rule is as it was");
        assert_ne!(within.this(), identity, "the rewritten rule is another");
        let (before, _) = layers(&rule);
        assert!(
            !before.contains(&Term::var(LAYER)),
            "the stored rule reads no layer variable: {before:?}"
        );
        Ok(())
    }

    /// A negated member naming its own layer keeps it, as a positive one
    /// does; one naming none is tested within the layer.
    #[dialog_common::test]
    fn it_keeps_the_layer_a_negated_member_names() -> anyhow::Result<()> {
        let session: Entity = "session:".parse()?;
        let rule = DeductiveRule::new(
            concept("probe.within/shown"),
            vec![
                read("probe.within/title", Term::var("shown"), Term::blank()).into(),
                Premise::Unless(Negation(Proposition::Attribute(Box::new(read(
                    "probe.within/done",
                    Term::blank(),
                    Term::Constant(session.clone().into()),
                ))))),
                Premise::Unless(Negation(Proposition::Attribute(Box::new(read(
                    "probe.within/hidden",
                    Term::blank(),
                    Term::blank(),
                ))))),
            ],
        )?;
        let within = rule
            .within_layer(&Within::Each, &[], None)?
            .ok_or_else(|| anyhow::anyhow!("a member names no layer"))?;
        let (_, mut negated) = layers(&within);
        negated.sort_by_key(|layer| layer.is_variable());
        assert_eq!(
            negated,
            vec![Term::Constant(session.into()), Term::var(LAYER)],
        );
        Ok(())
    }

    /// Where every positive member names its layer, nothing binds the
    /// layer a negated member would be tested in: the rule is not
    /// rewritten, and its negated member tests every layer.
    #[dialog_common::test]
    fn it_leaves_a_negated_member_no_positive_member_binds_the_layer_of() -> anyhow::Result<()> {
        let memory: Entity = "memory:".parse()?;
        let rule = DeductiveRule::new(
            concept("probe.within/shown"),
            vec![
                read(
                    "probe.within/title",
                    Term::var("shown"),
                    Term::Constant(memory.into()),
                )
                .into(),
                Premise::Unless(Negation(Proposition::Attribute(Box::new(read(
                    "probe.within/done",
                    Term::blank(),
                    Term::blank(),
                ))))),
            ],
        )?;
        assert!(rule.within_layer(&Within::Each, &[], None)?.is_none());
        Ok(())
    }

    /// A rule whose every member names its layer reads the same within a
    /// layer: nothing is rewritten.
    #[dialog_common::test]
    fn it_leaves_a_rule_whose_members_name_their_layers() -> anyhow::Result<()> {
        let memory: Entity = "memory:".parse()?;
        let rule = DeductiveRule::new(
            concept("probe.within/shown"),
            vec![
                read(
                    "probe.within/title",
                    Term::var("shown"),
                    Term::Constant(memory.into()),
                )
                .into(),
            ],
        )?;
        assert!(rule.within_layer(&Within::Each, &[], None)?.is_none());
        Ok(())
    }

    /// A rule whose every member names its layer, read in one layer, is
    /// evaluated within it all the same (decision A', taken by agents
    /// 2026-12-20, to confirm): its members keep their layers, and
    /// [`LAYER`] is bound to the layer read, which its deduction lies in.
    /// A body reading a cycle of rules is left as it is.
    #[dialog_common::test]
    fn it_evaluates_a_rule_whose_members_name_their_layers_in_a_named_layer() -> anyhow::Result<()>
    {
        let memory: Entity = "memory:".parse()?;
        let session: Entity = "session:".parse()?;
        let rule = DeductiveRule::new(
            concept("probe.within/shown"),
            vec![
                read(
                    "probe.within/title",
                    Term::var("shown"),
                    Term::Constant(session.into()),
                )
                .into(),
            ],
        )?;
        let within = rule
            .within_layer(&Within::Layer(memory.clone()), &[], None)?
            .ok_or_else(|| anyhow::anyhow!("a read in a named layer evaluates it within"))?;
        let (asserted, _) = layers(&within);
        assert!(
            !asserted.contains(&Term::var(LAYER)),
            "the member keeps the layer it names: {asserted:?}"
        );
        assert!(
            within.analysis().premises.len() > rule.analysis().premises.len(),
            "the layer read is bound before the members"
        );
        assert!(
            rule.within_layer(&Within::Layer(memory), &[0], None)?
                .is_none()
        );
        Ok(())
    }

    /// A concept premise naming no layer reads each field in [`LAYER`],
    /// under a slot of its own, as a read written `:in` binds it.
    #[dialog_common::test]
    fn it_reads_a_concept_premise_in_the_layer() -> anyhow::Result<()> {
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::<Entity>::var("this").into());
        terms.insert("shown".into(), Term::var("shown"));
        let premise = Premise::Assert(Proposition::Concept(ConceptQuery {
            predicate: concept("probe.within/inner"),
            terms,
        }));
        let Some(Premise::Assert(Proposition::Concept(layered))) = within(&premise) else {
            panic!("a concept premise naming no layer is read in the layer");
        };
        let (_, field) = layered
            .predicate
            .with()
            .iter()
            .next()
            .ok_or_else(|| anyhow::anyhow!("a field"))?;
        assert_eq!(field.descriptor().layer(), Some(&Term::var("shown/in")));
        assert_eq!(layered.terms.get("shown/in"), Some(&Term::var(LAYER)));
        assert!(
            within(&Premise::Assert(Proposition::Concept(layered))).is_none(),
            "a field naming its layer keeps it"
        );
        Ok(())
    }

    /// The bundle a read `:in` a layer plans by holds each installed
    /// rule rewritten, in the order the plan holds them, and a rule
    /// reading the same as it is; a second read finds the same rewriting,
    /// cached by the rule's identity.
    #[dialog_common::test]
    fn it_rewrites_a_concepts_rules_in_order_and_once() -> anyhow::Result<()> {
        let descriptor = concept("probe.within/shown");
        let cache = PlanCache::default();
        let mut rules = ConceptRules::with_plan_cache(&descriptor, cache.clone());
        let memory: Entity = "memory:".parse()?;
        let named = DeductiveRule::new(
            descriptor.clone(),
            vec![
                read(
                    "probe.within/title",
                    Term::var("shown"),
                    Term::Constant(memory.into()),
                )
                .into(),
            ],
        )?;
        rules.install(mixed());
        rules.install(named.clone());
        let within = rules.within_layer(&Within::Each)?;
        let installed = within.installed();
        assert_eq!(installed.len(), 2);
        assert!(layers(&installed[0]).0.contains(&Term::var(LAYER)));
        assert!(
            installed[1].same(&named),
            "a rule naming its layers is kept"
        );
        let again = rules.within_layer(&Within::Each)?;
        assert_eq!(
            again.installed()[0].memo_key(),
            installed[0].memo_key(),
            "the rewritten rule is the cached one"
        );
        assert!(cache.within_layer(&mixed(), &Within::Each, &[])?.is_some());
        Ok(())
    }

    /// Read in one named layer, the layer is bound before any member runs,
    /// so a body whose one positive member names its layer reads its
    /// optional and negated members in the layer named; read binding each
    /// layer, nothing binds it, an optional member binding none where the
    /// entity holds nothing, and the rule is not rewritten.
    #[dialog_common::test]
    fn it_binds_a_named_layer_before_any_member() -> anyhow::Result<()> {
        let memory: Entity = "memory:".parse()?;
        let flag = || {
            OptionalAttributeQuery::new(
                Term::from("probe.within/flag".parse::<Relation>().expect("a relation")),
                Term::<Entity>::var("this"),
                Term::var("flag"),
                Term::blank(),
                Some(Cardinality::One),
            )
        };
        let rule = DeductiveRule::new(
            concept("probe.within/shown"),
            vec![
                read(
                    "probe.within/title",
                    Term::var("shown"),
                    Term::Constant(memory.clone().into()),
                )
                .into(),
                Premise::Assert(Proposition::OptionalAttribute(Box::new(flag()))),
                Premise::Unless(Negation(Proposition::Attribute(Box::new(read(
                    "probe.within/done",
                    Term::blank(),
                    Term::blank(),
                ))))),
            ],
        )?;
        assert!(rule.within_layer(&Within::Each, &[], None)?.is_none());
        let within = rule
            .within_layer(&Within::Layer(memory.clone()), &[], None)?
            .ok_or_else(|| anyhow::anyhow!("the optional and negated members name no layer"))?;
        let premises = &within.analysis().premises;
        assert!(
            premises.iter().any(|premise| matches!(
                premise,
                Premise::Assert(Proposition::Constraint(Constraint::Equality(equality)))
                    if *equality == Equality::new(
                        Term::<Any>::var(LAYER),
                        Term::<Any>::Constant(Value::Entity(memory.clone())),
                    )
            )),
            "{premises:?}"
        );
        assert!(
            premises.iter().any(|premise| matches!(
                premise,
                Premise::Assert(Proposition::OptionalAttribute(optional))
                    if *optional.query().layer() == Term::var(LAYER)
            )),
            "{premises:?}"
        );
        assert_eq!(layers(&within).1, vec![Term::var(LAYER)]);
        Ok(())
    }

    /// A premise reading what a cycle of rules derives is kept as it is,
    /// reading every layer; where it is the one positive member naming
    /// no layer, nothing binds the layer for a read binding each, and the
    /// rule is not rewritten for it.
    #[dialog_common::test]
    fn it_keeps_a_premise_reading_a_cycle() -> anyhow::Result<()> {
        let rule = mixed();
        let title = rule
            .analysis()
            .premises
            .iter()
            .position(|premise| {
                matches!(
                    premise,
                    Premise::Assert(Proposition::Attribute(query))
                        if query.the().to_string().contains("title")
                )
            })
            .ok_or_else(|| anyhow::anyhow!("the rule reads a title"))?;
        assert!(rule.within_layer(&Within::Each, &[title], None)?.is_none());
        let memory: Entity = "memory:".parse()?;
        let within = rule
            .within_layer(&Within::Layer(memory), &[title], None)?
            .ok_or_else(|| anyhow::anyhow!("the negated member names no layer"))?;
        let (asserted, negated) = layers(&within);
        assert!(
            asserted
                .iter()
                .any(|layer| matches!(layer, Term::Variable { name: None, .. })),
            "the premise reading a cycle reads every layer: {asserted:?}"
        );
        assert_eq!(negated, vec![Term::var(LAYER)]);
        Ok(())
    }

    /// A rule rewritten through the cache is planned under the key it is
    /// cached by: a second plan of it, as a second read `:in` the layer
    /// makes, is the cached one. Each layer read is a rewriting of its own.
    #[dialog_common::test]
    fn it_plans_a_rewritten_rule_once() -> anyhow::Result<()> {
        let cache = PlanCache::default();
        let memory: Entity = "memory:".parse()?;
        let named = Within::Layer(memory);
        let within = cache
            .within_layer(&mixed(), &named, &[])?
            .ok_or_else(|| anyhow::anyhow!("a member names no layer"))?;
        assert!(within.compiled_identity().is_none());
        let key = within
            .plan_key()
            .ok_or_else(|| anyhow::anyhow!("the rewritten rule has a plan key"))?;
        let each = cache
            .within_layer(&mixed(), &Within::Each, &[])?
            .ok_or_else(|| anyhow::anyhow!("a member names no layer"))?;
        assert_ne!(
            each.plan_key(),
            Some(key.clone()),
            "each layer read is its own"
        );
        let operands = within.conclusion().sorted_operands();
        let scope = Environment::new();
        let adornment = Adornment::binding(&operands, &scope);
        let mut planned = 0;
        for _ in 0..2 {
            let again = cache
                .within_layer(&mixed(), &named, &[])?
                .ok_or_else(|| anyhow::anyhow!("a member names no layer"))?;
            assert_eq!(again.plan_key(), Some(key.clone()));
            cache.get_or_plan(&again, adornment, || {
                planned += 1;
                again.plan(&scope)
            });
        }
        assert_eq!(planned, 1, "the second plan is the cached one");
        Ok(())
    }

    /// A rewritten rule's memo key is what it was rewritten from and
    /// for, not where it is held: two rewritings of one source for one
    /// layer share it, even when neither is the cache's (one freed and
    /// another allocated in its place keeps its rows), and another layer
    /// read, or the source itself, has a key of its own.
    #[dialog_common::test]
    fn it_keys_a_rewritten_rules_memo_by_what_it_was_rewritten_for() -> anyhow::Result<()> {
        use std::sync::Arc;
        let memory: Entity = "memory:".parse()?;
        let session: Entity = "session:".parse()?;
        let rewrite = |within: Within| -> anyhow::Result<DeductiveRule> {
            PlanCache::default()
                .within_layer(&mixed(), &within, &[])?
                .ok_or_else(|| anyhow::anyhow!("a member names no layer"))
        };
        let first = rewrite(Within::Layer(memory.clone()))?;
        let second = rewrite(Within::Layer(memory))?;
        assert!(!Arc::ptr_eq(&first.analysis, &second.analysis));
        assert_eq!(first.memo_key(), second.memo_key());
        assert_ne!(
            first.memo_key(),
            rewrite(Within::Layer(session))?.memo_key()
        );
        assert_ne!(first.memo_key(), rewrite(Within::Each)?.memo_key());
        assert_ne!(first.memo_key(), mixed().memo_key());
        Ok(())
    }

    /// A head split from a rule of several writes keeps its origin
    /// rewritten within the layer: every head of it still shares one
    /// evaluation of its body, now read in the layer, and takes the layer
    /// its write spells from the write it concludes.
    #[dialog_common::test]
    fn it_keeps_the_origin_of_a_head_rewritten() -> anyhow::Result<()> {
        let session: Entity = "session:".parse()?;
        let attribute = |the: &str| {
            AttributeDescriptor::new(
                the.parse().expect("a relation"),
                "",
                Cardinality::One,
                Some(Type::String),
            )
        };
        let source = DeductiveRule::deduce(
            vec![
                Write::new(
                    attribute("probe.within/shown"),
                    Term::<Any>::var("this"),
                    Term::<Any>::var("shown"),
                ),
                Write::new(
                    attribute("probe.within/echo").in_layer(Term::Constant(session.clone().into())),
                    Term::<Any>::var("this"),
                    Term::<Any>::var("shown"),
                ),
            ],
            vec![read("probe.within/title", Term::var("shown"), Term::blank()).into()],
        )?;
        let heads = source.heads()?;
        assert_eq!(heads.len(), 2);
        let echo = heads
            .iter()
            .find(|head| head.field.the().to_string() == "probe.within/echo")
            .ok_or_else(|| anyhow::anyhow!("a head of the echo"))?;
        let mut rules = ConceptRules::with_plan_cache(echo.rule.conclusion(), PlanCache::default());
        rules.install(echo.rule.clone());
        let memory: Entity = "memory:".parse()?;
        let within = rules.within_layer(&Within::Layer(memory))?;
        let head = &within.installed()[0];
        let origin = head
            .origin()
            .ok_or_else(|| anyhow::anyhow!("the head keeps its origin"))?;
        assert!(
            layers(&origin.rule).0.contains(&Term::var(LAYER)),
            "the source is rewritten"
        );
        assert_eq!(origin.rule.writes(), source.writes(), "its writes are kept");
        assert_eq!(head.write_layer(), echo.rule.write_layer());
        assert_eq!(
            head.write_layer(),
            Some(&Term::Constant(session.into())),
            "the echo's write spells the session"
        );
        Ok(())
    }

    /// A rule that cannot be rewritten fails the bundle's rewriting with
    /// [`EvaluationError::UnlayeredRule`](crate::EvaluationError::UnlayeredRule):
    /// the read is never answered with the rule as it is.
    #[dialog_common::test]
    async fn it_fails_a_rewriting_that_fails() -> anyhow::Result<()> {
        let descriptor = concept("probe.within/shown");
        let mut rules = ConceptRules::with_plan_cache(&descriptor, PlanCache::default());
        rules.install(mixed());
        let failed = with_failing_rewrite(async || rules.within_layer(&Within::Each)).await;
        assert!(
            matches!(failed, Err(EvaluationError::UnlayeredRule { .. })),
            "{failed:?}"
        );
        assert!(rules.within_layer(&Within::Each).is_ok());
        Ok(())
    }
}
