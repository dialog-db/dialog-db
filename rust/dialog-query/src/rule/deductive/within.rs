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
//! A negated member (`unless`) naming no layer is tested within the layer
//! too, as SPARQL's `FILTER NOT EXISTS` inside a `GRAPH`: the deduction
//! holds in a layer where the layer holds no match of it. A member
//! written `:in _` cannot be told from one naming no layer, as both are
//! stored as a blank, and so is read in the layer the outer read fills.
//!
//! A negated member is rewritten only where a positive member reads in
//! [`LAYER`] and so binds it: in a body whose every positive member names
//! its own layer, nothing binds the layer, and a negated member keeps
//! testing every layer. What a fold takes of the outer layer is not
//! decided: a rule that folds is not rewritten.

use super::DeductiveRule;
use crate::concept::descriptor::ConceptDescriptor;
use crate::concept::query::ConceptQuery;
use crate::corpus::Entity;
use crate::error::TypeError;
use crate::negation::Negation;
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::proposition::shaped::Shaped;
use crate::rule::compile_concept;
use crate::term::Term;
use crate::types::Any;

/// The variable the members of a rule rewritten [within a
/// layer](DeductiveRule::within_layer) read their layer by. No author can
/// name it: a variable an author writes never begins with `~`, and the
/// canonical names a rule's locals are given are `~` and a number.
pub(crate) const LAYER: &str = "~within";

impl DeductiveRule {
    /// This rule with every positive member of its body that names no
    /// layer read in the layer [`LAYER`] binds, and every negated one
    /// tested in it; `None` when no positive member changes, or the rule
    /// folds (see the module).
    pub(crate) fn within_layer(&self) -> Result<Option<Self>, TypeError> {
        if !self.reduce().is_empty() {
            return Ok(None);
        }
        let mut bound = false;
        let mut premises: Vec<Premise> = self
            .analysis
            .premises
            .iter()
            .map(|premise| match within(premise) {
                Some(layered) => {
                    bound = true;
                    layered
                }
                None => premise.clone(),
            })
            .collect();
        if !bound {
            return Ok(None);
        }
        // A negated member is tested within the layer the positive ones
        // bind: rewritten once they bind it.
        for premise in &mut premises {
            if let Premise::Unless(Negation(proposition)) = premise
                && let Some(layered) = layered(proposition)
            {
                *proposition = layered;
            }
        }
        // Compiled to run as it is written, so the body reads its layer by
        // [`LAYER`] and a reader finds it there; a canonical spelling,
        // taken on first ask, would rename it.
        compile_concept::<Self>(self.conclusion().clone(), premises, Vec::new()).map(Some)
    }
}

/// Whether `layer` names no layer: the blank a member written without
/// `:in` carries.
fn unnamed(layer: &Term<Entity>) -> bool {
    matches!(layer, Term::Variable { name: None, .. })
}

/// The variable term [`LAYER`].
fn layer() -> Term<Entity> {
    Term::var(LAYER)
}

/// `premise` read in [`LAYER`], or `None` where it names its own layer,
/// reads none, or is negated.
fn within(premise: &Premise) -> Option<Premise> {
    let Premise::Assert(proposition) = premise else {
        return None;
    };
    layered(proposition).map(Premise::Assert)
}

/// `proposition` read in [`LAYER`], or `None` where it names its own
/// layer or reads none.
fn layered(proposition: &Proposition) -> Option<Proposition> {
    let layered = match proposition {
        Proposition::Attribute(query) if unnamed(query.layer()) => {
            Proposition::Attribute(Box::new((**query).clone().with_layer(layer())))
        }
        Proposition::OptionalAttribute(query) if unnamed(query.query().layer()) => {
            Proposition::OptionalAttribute(Box::new((**query).clone().with_layer(layer())))
        }
        Proposition::Shaped(shaped) => match &**shaped {
            Shaped::Read(read) if unnamed(&read.layer) => {
                let mut read = read.clone();
                read.layer = layer();
                Proposition::Shaped(Box::new(Shaped::Read(read)))
            }
            _ => return None,
        },
        Proposition::Concept(query) => Proposition::Concept(concept_within(query)?),
        _ => return None,
    };
    Some(layered)
}

/// `query` with each field that names no layer read in [`LAYER`], under a
/// slot of its own, `title/in`, as a read written `:in` binds it; `None`
/// when every field names its own.
fn concept_within(query: &ConceptQuery) -> Option<ConceptQuery> {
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
        return None;
    }
    Some(ConceptQuery {
        predicate: ConceptDescriptor::try_from(fields).ok()?,
        terms,
    })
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
    use crate::parameters::Parameters;
    use crate::{Cardinality, Type};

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
            .within_layer()?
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
            .within_layer()?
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
        assert!(rule.within_layer()?.is_none());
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
        assert!(rule.within_layer()?.is_none());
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
        let within = rules.within_layer();
        let installed = within.installed();
        assert_eq!(installed.len(), 2);
        assert!(layers(&installed[0]).0.contains(&Term::var(LAYER)));
        assert!(
            installed[1].same(&named),
            "a rule naming its layers is kept"
        );
        let again = rules.within_layer();
        assert_eq!(
            again.installed()[0].memo_key(),
            installed[0].memo_key(),
            "the rewritten rule is the cached one"
        );
        assert!(cache.within_layer(&mixed()).is_some());
        Ok(())
    }
}
