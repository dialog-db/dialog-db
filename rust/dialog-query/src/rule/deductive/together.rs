//! Reading together what one rule derives together.
//!
//! A stored rule reads each fact by itself, so that whether a cycle of rules
//! settles can be judged by the relation each premise reads. Two facts of one
//! entity that one rule concludes from one row of its body are then two reads
//! of that body for each entity. A rule on no cycle reads them as the one
//! concept they are, whose rows are the rows of the body. So does it the facts
//! no rule derives, where no other premise could be read between them.

use std::collections::BTreeSet;
use std::slice;

use super::rename::variables;
use super::{DeductiveRule, compile_selective, compile_writes_internal};
use crate::Cardinality;
use crate::attribute::The;
use crate::concept::descriptor::{ConceptDescriptor, ConceptFieldDescriptor};
use crate::concept::query::ConceptQuery;
use crate::corpus::Entity;
use crate::parameters::Parameters;
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::reduce::ReduceSpec;
use crate::rule::write::{Polarity, Write, Writes};
use crate::term::Term;
use crate::types::Any;

/// What gives the facts of a relation, all there are.
#[derive(Clone, Debug)]
pub enum Source {
    /// They are written: no rule derives one.
    Written,
    /// One rule derives them.
    Rule(Box<DeductiveRule>),
}

impl Source {
    fn same(&self, other: &Self) -> bool {
        match (self, other) {
            (Source::Written, Source::Written) => true,
            (Source::Rule(one), Source::Rule(other)) => one.same(other),
            _ => false,
        }
    }

    /// What tells it from another.
    pub(crate) fn key(&self) -> SourceKey {
        match self {
            Source::Written => SourceKey::Written,
            Source::Rule(rule) => SourceKey::Rule(rule.this()),
        }
    }
}

/// A premise that reads one fact, and no more of it than its value.
struct Fact<'a> {
    /// The entity the fact is of.
    of: &'a Term<Any>,
    query: &'a ConceptQuery,
    /// What the concept of the fact calls its value.
    name: &'a str,
    field: &'a ConceptFieldDescriptor,
}

impl<'a> Fact<'a> {
    fn of(premise: &'a Premise) -> Option<Self> {
        let Premise::Assert(Proposition::Concept(query)) = premise else {
            return None;
        };
        let mut fields = query.predicate.with().iter();
        let (Some((name, field)), None) = (fields.next(), fields.next()) else {
            return None;
        };
        let is_plain = !field.is_optional()
            && field.conforms().is_none()
            && field.ranking().is_none()
            && field.descriptor().layer().is_none()
            && matches!(field.the(), The::Relation(_));
        let of = query.terms.get("this").filter(|_| is_plain)?;
        if of.is_blank() {
            return None;
        }
        Some(Self {
            of,
            query,
            name,
            field,
        })
    }
}

/// The facts of one entity that one source gives.
struct Together<'a> {
    source: Source,
    /// Each fact, with its place in the body.
    facts: Vec<(usize, Fact<'a>)>,
}

impl<'a> Together<'a> {
    /// The one premise that reads them all, in place of theirs in `premises`.
    ///
    /// Where one rule derives them it answers it as it answers each: every fact
    /// of it from one row for an entity. Facts that are written are read so
    /// where none of the other premises has to be free to be read between them.
    fn premise(&self, premises: &[Premise]) -> Option<Premise> {
        let one_row = match &self.source {
            Source::Written => {
                self.is_of_one_value() && !self.is_joined(premises) && !self.is_filtered(premises)
            }
            Source::Rule(rule) => rule.single_valued(),
        };
        if self.facts.len() < 2 || !one_row {
            return None;
        }
        let mut terms = Parameters::new();
        let mut with = Vec::with_capacity(self.facts.len());
        for (at, (_, fact)) in self.facts.iter().enumerate() {
            if at == 0 {
                terms.insert("this".into(), fact.query.terms.get("this")?.clone());
            }
            let name = format!("value-{at}");
            terms.set(name.clone(), fact.query.terms.pattern(fact.name)?);
            with.push((name, fact.field.clone()));
        }
        let predicate = ConceptDescriptor::try_from(with).ok()?;
        if let Source::Rule(rule) = &self.source {
            rule.covering(&predicate)?;
        }
        let query = ConceptQuery { predicate, terms };
        Some(Premise::Assert(Proposition::Concept(query)))
    }

    /// Whether each of the facts is one of an entity at most. Of several values
    /// a concept gives a row for each choice, where premises give one for each
    /// binding.
    fn is_of_one_value(&self) -> bool {
        (self.facts.iter()).all(|(_, fact)| fact.field.cardinality() == Cardinality::One)
    }

    /// Whether a comparison among `premises` can leave few of some of these and
    /// says nothing of another. The other is then looked up for these alone,
    /// where a read of them together reads it for every entity.
    ///
    /// A comparison with what is read only once these are cannot.
    fn is_filtered(&self, premises: &[Premise]) -> bool {
        let own = self.values();
        let after = self.after(premises);
        premises.iter().any(|premise| {
            let Premise::Assert(Proposition::Constraint(_)) = premise else {
                return false;
            };
            let compared = variables(slice::from_ref(premise));
            let is_compared =
                |name: &Option<&str>| name.is_some_and(|name| compared.contains(name));
            let some = own.iter().any(is_compared) && !own.iter().all(is_compared);
            some && !(compared.iter())
                .any(|name| !own.contains(&Some(name)) && after.contains(name.as_str()))
        })
    }

    /// Whether another of `premises` may have to be read before one of these and
    /// after another: it reads facts by a value of one, or the entity they are
    /// of as a value.
    ///
    /// Facts of an entity that is a value of these are looked up once these are
    /// read, unless something else tells which of them there are.
    fn is_joined(&self, premises: &[Premise]) -> bool {
        let of = self.facts.first().and_then(|(_, fact)| fact.of.name());
        // Of an entity that is known each is a look-up.
        if of.is_none() {
            return false;
        }
        let own = self.own(premises);
        premises.iter().enumerate().any(|(at, premise)| {
            if matches!(
                premise,
                Premise::Assert(Proposition::Constraint(_)) | Premise::Unless(_)
            ) {
                return false;
            }
            let entity = entity(premise).filter(|name| Some(*name) == of);
            self.facts.iter().all(|(own, _)| *own != at)
                && !self.is_after(at, premises)
                && (variables(slice::from_ref(premise)).iter())
                    .any(|name| own.contains(name) && Some(name.as_str()) != entity)
        })
    }

    /// The variables of these.
    fn own(&self, premises: &[Premise]) -> BTreeSet<String> {
        (self.facts.iter())
            .flat_map(|(at, _)| variables(slice::from_ref(&premises[*at])))
            .collect()
    }

    /// What each of these calls its value, where that is a variable.
    fn values(&self) -> Vec<Option<&str>> {
        let value = |(_, fact): &(usize, Fact<'a>)| fact.query.terms.get(fact.name);
        (self.facts.iter())
            .map(|fact| value(fact).and_then(Term::name))
            .collect()
    }

    /// The variables that the premises read after these bind.
    fn after(&self, premises: &[Premise]) -> BTreeSet<String> {
        let after = (0..premises.len()).filter(|at| self.is_after(*at, premises));
        let mut bound: BTreeSet<String> = after
            .flat_map(|at| variables(slice::from_ref(&premises[at])))
            .collect();
        let own = self.own(premises);
        bound.retain(|name| !own.contains(name));
        bound
    }

    /// Whether the premise at `at` reads facts of an entity that is a value of
    /// these, and nothing else in the body tells which: neither it nor a premise
    /// it leads to, but through these, names anything.
    fn is_after(&self, at: usize, premises: &[Premise]) -> bool {
        let is_own = |at: usize| self.facts.iter().any(|(own, _)| *own == at);
        if is_own(at) || !entity(&premises[at]).is_some_and(|it| self.values().contains(&Some(it)))
        {
            return false;
        }
        let own = self.own(premises);
        let mut reached = BTreeSet::from([at]);
        let mut next = vec![at];
        while let Some(from) = next.pop() {
            if names_something(&premises[from]) {
                return false;
            }
            let shared = variables(slice::from_ref(&premises[from]));
            for (to, premise) in premises.iter().enumerate() {
                let leads = !is_own(to)
                    && (variables(slice::from_ref(premise)).iter())
                        .any(|name| shared.contains(name) && !own.contains(name));
                if leads && reached.insert(to) {
                    next.push(to);
                }
            }
        }
        true
    }
}

/// What `premise` calls the entity whose facts it reads.
fn entity(premise: &Premise) -> Option<&str> {
    match premise {
        Premise::Assert(Proposition::Concept(query)) => {
            query.terms.get("this").and_then(Term::name)
        }
        Premise::Assert(Proposition::Attribute(query)) => query.of().name(),
        _ => None,
    }
}

/// Whether a constant in `premise` tells some of what it reads apart: all but a
/// read of facts whose terms are variables, and a comparison of variables.
fn names_something(premise: &Premise) -> bool {
    match premise {
        Premise::Assert(Proposition::Concept(query)) => {
            query.terms.iter().any(|(_, term)| term.is_constant())
        }
        Premise::Assert(Proposition::Attribute(query)) => {
            query.of().is_constant() || query.is().is_constant()
        }
        Premise::Assert(Proposition::Constraint(_)) => {
            variables(slice::from_ref(premise)).len() < 2
        }
        _ => true,
    }
}

impl DeductiveRule {
    /// The rule whose body this one's rows are of.
    fn body_of(&self) -> &DeductiveRule {
        self.origin().map_or(self, |origin| &origin.rule)
    }

    /// The facts this rule reads that stand beside another of the same
    /// entity: those that [`reading_together`](Self::reading_together) asks
    /// the source of.
    pub fn beside(&self) -> Vec<&ConceptFieldDescriptor> {
        let premises = &self.body_of().analysis.premises;
        let facts: Vec<Fact<'_>> = premises.iter().filter_map(Fact::of).collect();
        let several = |of| facts.iter().filter(|fact| fact.of == of).nth(1).is_some();
        let beside = facts.iter().filter(|fact| several(fact.of));
        beside.map(|fact| fact.field).collect()
    }

    /// This rule reading the facts of one entity that one source gives as the
    /// one concept they are, where `source` gives the source of a fact, if there
    /// is one alone. `None` where no two are so, and where the rule read so does not
    /// compile: this is a shortcut, and the rule as it is answers the same.
    ///
    /// It goes by the name this rule goes by, where that is a definition's.
    pub fn reading_together(
        &self,
        source: &dyn Fn(&ConceptFieldDescriptor) -> Option<Source>,
    ) -> Option<Self> {
        if let Some(origin) = self.origin() {
            let read = origin.rule.reading_together(source)?;
            let at = same_write(&origin.rule, origin.at, &read)?;
            let is_it = |head: &DeductiveRule| head.origin().is_some_and(|it| it.at == at);
            let heads = read.heads().ok()?;
            return heads.into_iter().map(|head| head.rule).find(is_it);
        }
        let mut groups: Vec<Together<'_>> = Vec::new();
        for (at, premise) in self.analysis.premises.iter().enumerate() {
            let Some(fact) = Fact::of(premise) else {
                continue;
            };
            let Some(source) = source(fact.field) else {
                continue;
            };
            let with = groups.iter_mut().find(|group| {
                group.source.same(&source)
                    && group.facts[0].1.of == fact.of
                    // Two reads of one relation are two of its values.
                    && (group.facts.iter()).all(|(_, other)| other.field.the() != fact.field.the())
            });
            match with {
                Some(group) => group.facts.push((at, fact)),
                None => groups.push(Together {
                    source,
                    facts: vec![(at, fact)],
                }),
            }
        }
        let mut read: Vec<Option<Premise>> =
            self.analysis.premises.iter().cloned().map(Some).collect();
        let mut rewritten = false;
        for group in &groups {
            let Some(premise) = group.premise(&self.analysis.premises) else {
                continue;
            };
            rewritten = true;
            group.facts.iter().for_each(|(at, _)| read[*at] = None);
            read[group.facts[0].0] = Some(premise);
        }
        if !rewritten {
            return None;
        }
        let premises: Vec<Premise> = read.into_iter().flatten().collect();
        let rule = match self.writes().filter(|_| !self.is_shaped()) {
            Some(writes) => compile_writes_internal::<Self>(writes.clone(), premises),
            None => {
                let reduce = self.analysis.reduce.iter();
                let reduce = reduce.map(|entry| (entry.field.clone(), ReduceSpec::from(entry)));
                compile_selective::<Self>(self.conclusion().clone(), premises, reduce.collect())
            }
        };
        let rule = rule.ok()?;
        Some(match &self.analysis.definition {
            Some(definition) => rule.defined_as(definition.clone()),
            None => rule,
        })
    }
}

/// Where `read`, which is `rule` with its premises read together, lists the
/// write that `rule` lists at `at`.
///
/// Both list their writes in the order of their variables' numbers, and other
/// premises number them otherwise. So a write is found by what it concludes:
/// of several that conclude the same, whichever each is taken for, a read of
/// it asks them all. `None` where the two do not list as many.
fn same_write(rule: &DeductiveRule, at: usize, read: &DeductiveRule) -> Option<usize> {
    let listed = |rule: &DeductiveRule| match rule.writes() {
        Some(writes) => writes.assert.clone(),
        None => Writes::of_concept(rule.conclusion(), Polarity::Assert).assert,
    };
    let concludes = |write: &Write| {
        let key = write.key.as_ref().and_then(Term::as_constant).cloned();
        (write.attribute.clone().plain(), write.optional, key)
    };
    let (before, after) = (listed(rule), listed(read));
    let sought = concludes(before.get(at)?);
    let alike = |writes: &[Write]| -> Vec<usize> {
        let writes = writes.iter().enumerate();
        let alike = writes.filter(|(_, write)| concludes(write) == sought);
        alike.map(|(at, _)| at).collect()
    };
    let (before, after) = (alike(&before), alike(&after));
    let place = before.iter().position(|held| *held == at)?;
    (before.len() == after.len()).then(|| after[place])
}

/// What the way a rule reads together depends on: the source of each fact it
/// asks one of, then the rule it is a head of and its own name.
pub(crate) type Sources = Vec<Option<SourceKey>>;

/// What tells one [`Source`] from another, and one rule from another.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum SourceKey {
    Written,
    Rule(Entity),
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::definition::text::named;

    /// `out/v` of `?0` is `?1`, where `when`.
    fn rule(when: &str) -> DeductiveRule {
        let text = format!(
            "(deduce {{:when #{{{when}}}
                       :assert #{{(_ dialog/claim-one {{:the :out/v :of ?0 :is (text ?1)}})}}}})"
        );
        DeductiveRule::restore(named(&text).value()).expect("a rule")
    }

    fn read(the: &str, of: &str, is: &str) -> String {
        format!("(_ dialog/claim-one {{:the :{the} :of {of} :is {is}}})")
    }

    /// Each head of a rule concludes, reading together, the value it concluded
    /// before: what is read together numbers the variables otherwise.
    #[dialog_common::test]
    fn it_concludes_each_value_from_the_fact_it_was_read_from() {
        for turn in 0..3 {
            let from = |at: usize| ["a", "b", "c"][(at + turn) % 3];
            let read =
                |at: usize| read(&format!("in/{}", from(at)), "?0", &format!("(text ?{at})"));
            let text = format!(
                "(deduce {{:when #{{{} {} {}}}
                           :assert #{{(_ dialog/claim-many {{:the :out/v :of ?0 :is (text ?1)}})
                                     (_ dialog/claim-many {{:the :out/v :of ?0 :is (text ?2)}})
                                     (_ dialog/claim-one {{:the :out/c :of ?0 :is (text ?3)}})}}}})",
                read(1),
                read(2),
                read(3),
            );
            let rule = DeductiveRule::restore(named(&text).value()).expect("a rule");
            // The relation the value of a head is read from, by the head's own.
            let concluded = |rules: Vec<DeductiveRule>| {
                let found = rules.iter().map(|rule| {
                    let (_, head) = rule.conclusion().attribute_field().expect("a head");
                    let source = rule.analysis().premises().find_map(|premise| {
                        let Premise::Assert(Proposition::Concept(query)) = premise else {
                            return None;
                        };
                        let mut fields = query.predicate.with().iter();
                        fields.find_map(|(name, field)| {
                            let is = query.terms.get(name)?.name()?;
                            (is == ConceptDescriptor::VALUE).then(|| field.the().to_string())
                        })
                    });
                    (
                        head.the().to_string(),
                        source.expect("a value that is read"),
                    )
                });
                found.collect::<BTreeSet<_>>()
            };
            let heads: Vec<_> = rule
                .heads()
                .expect("heads")
                .into_iter()
                .map(|it| it.rule)
                .collect();
            let written = |_: &ConceptFieldDescriptor| Some(Source::Written);
            let together = heads.iter().map(|head| {
                let head = head
                    .reading_together(&written)
                    .expect("facts read together");
                assert_eq!(head.beside().len(), 0, "they are one read");
                head
            });
            let together = together.collect();
            assert_eq!(concluded(together), concluded(heads), "{text}");
        }
    }

    /// The relations each premise of `rule` reads, where `item/a` and `item/b`
    /// are what one rule derives, `item/c` what another does, and nothing says
    /// what gives an `unknown/…`.
    fn together(rule: &DeductiveRule) -> Option<Vec<Vec<String>>> {
        let deriving = |names: [&str; 2]| {
            let facts = |domain: &str| {
                let facts = names.iter().enumerate();
                let facts = facts.map(|(at, name)| {
                    let kind = ["text", "entity"][at];
                    read(
                        &format!("{domain}/{name}"),
                        "?0",
                        &format!("({kind} ?{})", at + 1),
                    )
                });
                facts.collect::<Vec<_>>().join(" ")
            };
            let text = format!(
                "(deduce {{:when #{{{}}} :assert #{{{}}}}})",
                facts("stored"),
                facts("item")
            );
            DeductiveRule::restore(named(&text).value()).expect("a rule")
        };
        let (one, other) = (deriving(["a", "b"]), deriving(["c", "d"]));
        let source = |field: &ConceptFieldDescriptor| {
            let the = field.the().to_string();
            match the.split_once('/')? {
                ("unknown", _) => None,
                ("item", "a" | "b") => Some(Source::Rule(Box::new(one.clone()))),
                ("item", _) => Some(Source::Rule(Box::new(other.clone()))),
                _ => Some(Source::Written),
            }
        };
        let rewritten = rule.reading_together(&source)?;
        assert_eq!(rewritten.this(), rule.this(), "it goes by the same name");
        let premises = rewritten.analysis().premises().filter_map(|premise| {
            let Premise::Assert(Proposition::Concept(query)) = premise else {
                return None;
            };
            let fields = query.predicate.with().iter();
            let mut read: Vec<String> = fields.map(|(_, field)| field.the().to_string()).collect();
            read.sort();
            Some(read)
        });
        let mut premises: Vec<Vec<String>> = premises.collect();
        premises.sort();
        Some(premises)
    }

    #[dialog_common::test]
    fn it_reads_together_what_one_rule_derives() {
        let body = [
            read("item/a", "?0", "(text ?1)"),
            read("item/b", "?0", "a:list"),
            read("item/c", "?0", "?2"),
            read("s/body", "?0", "?3"),
        ];
        assert_eq!(
            together(&rule(&body.join(" "))),
            Some(vec![
                vec!["item/a".to_string(), "item/b".into()],
                vec!["item/c".into()],
                vec!["s/body".into()],
            ])
        );
        // Of two entities, of one relation twice, and beside a source unknown.
        for body in [
            [
                read("item/a", "?0", "(text ?1)"),
                read("item/b", "?2", "?0"),
            ],
            [
                read("item/a", "?0", "(text ?1)"),
                read("item/a", "?0", "?2"),
            ],
            [
                read("item/a", "?0", "(text ?1)"),
                read("unknown/b", "?0", "?2"),
            ],
        ] {
            assert_eq!(together(&rule(&body.join(" "))), None, "{body:?}");
        }
    }

    /// Written facts are, but not where a premise that joins by one of them
    /// may have to be read before the other.
    #[dialog_common::test]
    fn it_reads_together_written_facts_that_no_premise_joins() {
        let two = [read("s/a", "?0", "(text ?1)"), read("s/b", "?0", "?2")].join(" ");
        let both = vec!["s/a".to_string(), "s/b".into()];
        assert_eq!(together(&rule(&two)), Some(vec![both.clone()]));
        // What a comparison of one leaves is all the other is read for, and a
        // comparison of the two needs both.
        let compared = format!("{two} (?1 dialog/> \"a\")");
        assert_eq!(together(&rule(&compared)), None);
        let texts = [
            read("s/a", "?0", "(text ?1)"),
            read("s/b", "?0", "(text ?2)"),
        ];
        let compared = format!("{} (?1 dialog/> ?2)", texts.join(" "));
        assert_eq!(together(&rule(&compared)), Some(vec![both.clone()]));
        // What is read of an entity these lead to is read after them, whatever
        // it is compared with, but where something names it.
        let within = format!(
            "{} (?1 dialog/> ?3)",
            [read("s/c", "?2", "(text ?3)")].join(" ")
        );
        for after in [read("s/c", "?2", "_"), within] {
            let body = format!("{two} {after}");
            let read = vec![both.clone(), vec!["s/c".into()]];
            assert_eq!(together(&rule(&body)), Some(read), "{body}");
        }
        let named = [
            read("s/c", "?2", "\"a\""),
            format!("{} (?3 dialog/> \"a\")", read("s/c", "?2", "(text ?3)")),
            [read("s/c", "?2", "?3"), read("s/d", "?3", "\"a\"")].join(" "),
            read("s/c", "?3", "?0"),
        ];
        for joined in named {
            assert_eq!(
                together(&rule(&format!("{two} {joined}"))),
                None,
                "{joined}"
            );
        }
        // A fact of many values is read by itself.
        let many = two.replace("claim-one {:the :s/b", "claim-many {:the :s/b");
        assert_ne!(many, two);
        assert_eq!(together(&rule(&many)), None);
        // Of an entity that is known both are look-ups.
        let known = [
            read("s/a", "a:window", "?2"),
            read("s/b", "a:window", "?3"),
            read("s/c", "?0", "(text ?1)"),
            read("t/d", "?0", "?2"),
        ];
        let known = together(&rule(&known.join(" "))).expect("rewritten");
        assert!(known.contains(&both), "{known:?}");
    }
}
