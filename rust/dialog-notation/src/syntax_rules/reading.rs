//! The stored rules about syntax that checks have read, held for the next.
//!
//! The driver reads rules together: how one is lowered depends on what the
//! others conclude, and some are refused only beside each other. So what is
//! held is a whole set, never a rule. A set is told by the entities of its
//! rules, in the order they were read, and by how they are evaluated. An
//! entity is of what its rule says, and the claims beside the rules are made
//! of the rules, so what is held of a set is what reading it again gives.
//! A rule added or retracted makes another set. What two rules are approved
//! for is asked of the branch at each use and is no part of what is held.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use dialog_common::{Holds, held_key};
use dialog_corpus::Entity;
use dialog_query::definition::syntax::SyntaxRule;

use super::Eval;
use super::engine::Rules;
use super::stored::together;
use crate::Error;

/// How many sets of rules an environment holds.
const SETS: usize = 16;

/// How many rules the sets an environment holds have in all: a rule read
/// takes about a quarter of a megabyte, with what the driver keeps of the
/// forms it was asked about. A set of more is read at each check.
pub(super) const RULES: usize = 256;

/// What an environment holds [`Readings`] under.
pub(super) const HELD: &str = "dialog-notation/syntax-rules";

/// Why the driver refuses each rule it read by itself, `None` for one it
/// does not refuse.
pub(super) type Alone = BTreeMap<Entity, Option<String>>;

/// Rules read together.
#[derive(Clone, Debug)]
pub(super) struct Reading {
    /// The rules that take part.
    pub(super) rules: Arc<Rules>,
    /// The rules refused beside the others, each with why.
    pub(super) refused: BTreeMap<Entity, String>,
    /// What is known of rules of the set read by themselves.
    alone: Alone,
}

impl Reading {
    /// Whether the driver refuses none of the rules, by itself or beside the
    /// others.
    pub(super) fn is_whole(&self) -> bool {
        self.refused.is_empty() && self.alone.values().all(Option::is_none)
    }
}

/// What tells a set of rules from another.
#[derive(Clone, Debug, PartialEq)]
struct Set {
    rules: Vec<Entity>,
    eval: Eval,
}

/// The sets of rules read through one environment, the last used first, at
/// most [`SETS`] of them and of [`RULES`] rules in all. Clones share them.
#[derive(Clone, Debug, Default)]
pub(super) struct Readings(Arc<Mutex<Kept>>);

#[derive(Debug, Default)]
struct Kept {
    sets: Vec<(Set, Reading)>,
    /// How many sets were read, for a test to tell a read from none.
    #[cfg(test)]
    read: usize,
}

impl Readings {
    /// Those `env` holds, which every check through it shares.
    pub(super) fn of<Env: Holds + ?Sized>(env: &Env) -> Readings {
        env.held_or(&held_key::<Self>(HELD), &|| Arc::new(Self::default()))
            .downcast_ref::<Self>()
            .cloned()
            // Only where something else is held under the key.
            .unwrap_or_default()
    }

    /// `rules`, the oldest first, as [`together`] reads them, without those
    /// `alone` says are refused by themselves. What reading them says of a
    /// rule by itself is noted in `alone`.
    pub(super) fn read(
        &self,
        mut rules: Vec<&SyntaxRule>,
        alone: &mut Alone,
    ) -> Result<Reading, Error> {
        rules.retain(|rule| !matches!(alone.get(rule.entity()), Some(Some(_))));
        let set = Set {
            rules: rules.iter().map(|rule| rule.entity().clone()).collect(),
            eval: Eval::chosen(),
        };
        if let Some(reading) = self.held(&set) {
            alone.extend(reading.alone.clone());
            return Ok(reading);
        }
        // Read without the lock: two checks at once may each read a set, and
        // come to the same.
        let (together, refused) = together(rules, alone)?;
        let known = |rule: &Entity| Some((rule.clone(), alone.get(rule)?.clone()));
        let reading = Reading {
            rules: Arc::new(together),
            refused,
            alone: set.rules.iter().filter_map(known).collect(),
        };
        self.hold(set, reading.clone());
        Ok(reading)
    }

    fn held(&self, set: &Set) -> Option<Reading> {
        let mut kept = self.kept();
        let at = kept.sets.iter().position(|(held, _)| held == set)?;
        kept.sets[..=at].rotate_right(1);
        Some(kept.sets[0].1.clone())
    }

    fn hold(&self, set: Set, reading: Reading) {
        let mut kept = self.kept();
        kept.sets.retain(|(held, _)| *held != set);
        if set.rules.len() <= RULES {
            kept.sets.insert(0, (set, reading));
        }
        let mut rules = 0;
        let within = kept.sets.iter().take(SETS).take_while(|(held, _)| {
            rules += held.rules.len();
            rules <= RULES
        });
        let within = within.count();
        kept.sets.truncate(within);
        #[cfg(test)]
        {
            kept.read += 1;
        }
    }

    /// A set is put in whole, so what a panic left behind is whole too.
    fn kept(&self) -> MutexGuard<'_, Kept> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
pub(super) mod tests {
    use anyhow::Result;
    use dialog_peer::helpers::{test_repo, test_session_with_peer};
    use dialog_peer::{Peer, Session};
    use dialog_repository::Branch;
    use dialog_storage::provider::storage::VolatileSpace;

    use super::super::lower;
    use super::super::stored::{attributes, defined, stored};
    use super::*;
    use crate::{Analyzer, Syntax, apply, check, phase};

    pub(in crate::syntax_rules) type Env = Peer<VolatileSpace, Session>;

    pub(in crate::syntax_rules) const CLAIMS: &str =
        "(concept :app/greeting :the demo.app/greeting :as text)
        (concept :app/name :the demo.app/name :as text)";

    const USE: &str = "(app/greet person:1 \"hello\")";

    pub(in crate::syntax_rules) fn greet(relation: &str) -> String {
        format!(
            "(deduce {{
              :when   #{{(?f :syntax-form `(app/greet ?who ?what))}}
              :assert #{{(?f :syntax-expansion* `(assert (?who {relation} ?what)))}}}})"
        )
    }

    /// Two of these with values of two types are refused only together.
    fn concludes(value: &str) -> Result<SyntaxRule> {
        let claim = tree("(concept :app-loop/a :the app.loop/a :as any)")?;
        let rule = format!(
            "(deduce {{
              :when   #{{(?f :syntax-form `(app/greet ?who ?what)) (?f :app-loop/a* ?x)}}
              :assert #{{(?f :app-loop/a* {value})}}}})"
        );
        Ok(stored(&tree(&rule)?, &[claim])?)
    }

    /// A rule the driver refuses by itself, as a peer stores it.
    fn refused() -> Result<SyntaxRule> {
        let rule = tree(
            "(deduce {
              :when   #{(?f :syntax-form `(app/greet ?x ?y))
                        (unless (?f :syntax-expansion* `(app/even ?x)))}
              :assert #{(?f :syntax-warning* \"odd\")}})",
        )?;
        assert!(stored(&rule, &[]).is_err());
        let read = lower::read(&rule, &phase::Words::new())?;
        Ok(defined(&read, &attributes(&[]))?)
    }

    pub(in crate::syntax_rules) fn tree(text: &str) -> Result<Syntax> {
        Ok(crate::parse(text)?.remove(0))
    }

    pub(in crate::syntax_rules) async fn opened() -> Result<(Env, Branch)> {
        let (env, peer) = test_session_with_peer().await;
        let repository = test_repo(&env, &peer).await;
        let branch = repository.branch("main").open().perform(&env).await?;
        Ok((env, branch))
    }

    async fn run(branch: &Branch, text: &str, env: &Env) -> Result<()> {
        let mut analyzer = Analyzer::new()?;
        let checked = check(&analyzer, branch, text, env).await?;
        apply(&mut analyzer, branch, &checked, env).await?;
        Ok(())
    }

    pub(in crate::syntax_rules) async fn store(
        branch: &Branch,
        rule: SyntaxRule,
        env: &Env,
    ) -> Result<()> {
        #[allow(deprecated)]
        (branch.transaction().assert(rule).commit().publish())
            .perform(env)
            .await?;
        Ok(())
    }

    pub(in crate::syntax_rules) fn read(env: &Env) -> usize {
        Readings::of(env).kept().read
    }

    /// Everything a check says of `text`: what it warns and refuses, what it
    /// compiles to and which rule concluded what.
    async fn said(branch: &Branch, text: &str, env: &Env) -> Result<[String; 3]> {
        let checked = check(&Analyzer::new()?, branch, text, env).await?;
        Ok([
            format!("{:#?}", checked.diagnostics()),
            format!("{:#?}", checked.steps()),
            format!("{:#?}", checked.origin.rows()),
        ])
    }

    /// What a check says of a use of the form, said alike by one that holds
    /// what the checks before it read, by the same again, which reads
    /// nothing, and by one that holds nothing.
    async fn alike(branch: &Branch, env: &Env) -> Result<[String; 3]> {
        let text = format!("{CLAIMS}\n{USE}");
        let holding = said(branch, &text, env).await?;
        let before = read(env);
        assert_eq!(said(branch, &text, env).await?, holding);
        assert_eq!(read(env), before, "the second check read rules");

        let held = Readings::of(env);
        env.hold(held_key::<Readings>(HELD), Arc::new(Readings::default()));
        assert_eq!(said(branch, &text, env).await?, holding);
        assert!(read(env) > 0, "a check that holds nothing read no rule");
        env.hold(held_key::<Readings>(HELD), Arc::new(held));
        Ok(holding)
    }

    /// A check sees the rules and the approvals the branch holds then,
    /// whatever the checks before it read.
    #[dialog_common::test]
    async fn it_says_what_a_check_that_holds_nothing_says() -> Result<()> {
        let (env, branch) = opened().await?;
        run(
            &branch,
            &format!("{CLAIMS}\n{}", greet(":app/greeting")),
            &env,
        )
        .await?;
        let [one, steps, _] = alike(&branch, &env).await?;
        assert_eq!(one, "[]");
        assert!(!steps.contains("demo.app/name"), "{steps}");

        // A second rule of the form is seen, and warned of.
        let name = greet(":app/name");
        run(&branch, &format!("{CLAIMS}\n{name}"), &env).await?;
        let [two, steps, _] = alike(&branch, &env).await?;
        assert!(two.contains("approved-with"), "{two}");
        assert!(steps.contains("demo.app/name"), "{steps}");

        // An approval is, though the rules are those read before.
        let claims = crate::parse(CLAIMS)?;
        let greeting = stored(&tree(&greet(":app/greeting"))?, &claims)?;
        let name = stored(&tree(&name)?, &claims)?;
        let approved = format!(
            "(assert ({} :syntax-approved-with* {}))",
            greeting.entity(),
            name.entity()
        );
        run(&branch, &approved, &env).await?;
        let before = read(&env);
        let [approved, ..] = alike(&branch, &env).await?;
        assert_eq!(approved, "[]");
        assert_eq!(read(&env), before, "an approval is no reason to read");

        // A rule withdrawn takes no part, and the set before it is held yet.
        run(&branch, &format!("(uninstall {})", name.entity()), &env).await?;
        let before = read(&env);
        let [_, steps, _] = alike(&branch, &env).await?;
        assert!(!steps.contains("demo.app/name"), "{steps}");
        assert_eq!(read(&env), before, "a set read before was read again");

        run(&branch, &format!("(uninstall {})", greeting.entity()), &env).await?;
        let [none, ..] = alike_without_rules(&branch, &env).await?;
        assert!(none.contains("app/greet"), "{none}");
        Ok(())
    }

    /// As [`alike`], where no rule is left to read.
    async fn alike_without_rules(branch: &Branch, env: &Env) -> Result<[String; 3]> {
        let text = format!("{CLAIMS}\n{USE}");
        let holding = said(branch, &text, env).await?;
        env.hold(held_key::<Readings>(HELD), Arc::new(Readings::default()));
        assert_eq!(said(branch, &text, env).await?, holding);
        Ok(holding)
    }

    /// A rule set aside is said at each check, one refused by itself and the
    /// newer of two refused beside each other, though neither is read again.
    #[dialog_common::test]
    async fn it_says_a_rule_set_aside_from_what_it_holds() -> Result<()> {
        let (env, branch) = opened().await?;
        run(
            &branch,
            &format!("{CLAIMS}\n{}", greet(":app/greeting")),
            &env,
        )
        .await?;
        let (older, newer) = (concludes("\"text\"")?, concludes("true")?);
        let odd = refused()?;
        for rule in [&older, &newer, &odd] {
            store(&branch, rule.clone(), &env).await?;
        }
        let [said, steps, _] = alike(&branch, &env).await?;
        assert_eq!(said.matches("takes no part").count(), 2, "{said}");
        for rule in [&newer, &odd] {
            let aside = format!("the stored rule {} about", rule.entity());
            assert!(said.contains(&aside), "{said}");
        }
        assert!(steps.contains("demo.app/greeting"), "{steps}");
        Ok(())
    }

    /// The set used longest ago goes first, and no more than the bound stay.
    #[dialog_common::test]
    fn it_holds_the_sets_used_last() -> Result<()> {
        let claims = crate::parse(CLAIMS)?;
        let rules: Vec<SyntaxRule> = (0..=SETS)
            .map(|at| {
                let rule = greet(":app/greeting").replace("app/greet ", &format!("app/greet{at} "));
                Ok(stored(&tree(&rule)?, &claims)?)
            })
            .collect::<Result<_>>()?;
        let readings = Readings::default();
        let take = |at: usize| readings.read(vec![&rules[at]], &mut Alone::new());
        for at in 0..SETS {
            take(at)?;
        }
        take(0)?;
        assert_eq!(readings.kept().read, SETS);
        take(SETS)?;
        assert_eq!(readings.kept().sets.len(), SETS);
        take(0)?;
        assert_eq!(readings.kept().read, SETS + 1);
        take(1)?;
        assert_eq!(readings.kept().read, SETS + 2);
        Ok(())
    }

    /// Nor do more rules than the bound, however few the sets: a set of more
    /// is held by nobody and puts out none that is.
    #[dialog_common::test]
    fn it_holds_no_more_rules_than_the_bound() -> Result<()> {
        let rule = stored(&tree(&greet(":app/greeting"))?, &crate::parse(CLAIMS)?)?;
        let reading = Readings::default().read(vec![&rule], &mut Alone::new())?;
        let readings = Readings::default();
        let hold = |rules: usize| {
            let set = Set {
                rules: vec![rule.entity().clone(); rules],
                eval: Eval::chosen(),
            };
            readings.hold(set, reading.clone());
            let kept = readings.kept();
            let held = kept.sets.iter().map(|(set, _)| set.rules.len());
            held.collect::<Vec<_>>()
        };
        assert_eq!(hold(RULES - 2), [RULES - 2]);
        assert_eq!(hold(2), [2, RULES - 2]);
        assert_eq!(hold(RULES + 1), [2, RULES - 2]);
        assert_eq!(hold(1), [1, 2]);
        assert_eq!(hold(RULES), [RULES]);
        Ok(())
    }
}
