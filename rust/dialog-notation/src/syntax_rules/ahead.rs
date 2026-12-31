//! The rules a document can reach, read once.
//!
//! What a form comes to may apply another operator, whose rules are then
//! needed beside those that made it. The driver reads rules together, so to
//! read them as each word turns up is to read all of them again at each step.
//! A template says which operators it can write
//! ([`SyntaxRule::makes`]), so the rules of those are looked up first, and of
//! those they can write, and all are read at once.
//!
//! That reads the rules of a word no form comes to. They have to change
//! nothing:
//!
//! - A rule is lowered by what the rules that share a relation of an author's
//!   with it conclude, and each of those is found with it, whatever else is
//!   read. The relations of syntax are the exception, which are shared by all:
//!   where a rule reads what others conclude of a form, an unreached rule may
//!   change how it is lowered.
//! - A rule the driver refuses beside another takes no part, and an unreached
//!   one may be the older.
//!
//! So where a rule was read that nothing leads to, and one of the two could
//! be, the answer is not used, and the rules are read by steps as they turn up.
//! They are too where a lookup fails, since what failed may be of a word no form
//! comes to, and where more rules are found than an environment holds
//! ([`RULES`]).

use dialog_common::Gather as _;
use std::collections::BTreeSet;

use dialog_query::definition::syntax::{FOLLOWED, SyntaxRule};
use dialog_repository::SyntaxRules;

use super::approval::Approvals;
use super::reading::{Alone, RULES, Reading, Readings};
use super::stored::{Evaluated, applied};
use crate::live::Reader;
use crate::{Error, Syntax};

/// What `forms` come to by the rules of every word they can come to, read
/// together, and `rules` with those; `None`, and `rules` with those of the
/// words of `forms` alone, where that may not be what
/// [`by_steps`](super::stored::by_steps) gives, and where no template writes a
/// word that was not looked up.
///
/// An error is a lookup of the words of `forms` that failed.
pub(super) async fn evaluated<E: Reader>(
    forms: &[Syntax],
    rules: &mut SyntaxRules,
    approvals: &Approvals<'_>,
    env: &E,
) -> Result<Option<Evaluated>, Error> {
    let mut words = BTreeSet::new();
    forms.iter().for_each(|form| applied(form, &mut words));
    (rules.take(words.iter().map(String::as_str), env).await)
        .map_err(|error| Error::Read(error.to_string()))?;
    if unknown(rules).is_empty() {
        return Ok(None);
    }
    let mut ahead = rules.clone();
    let readings = Readings::of(env);
    loop {
        if !reached(&mut ahead, env).await {
            return Ok(None);
        }
        let mut alone = Alone::new();
        let Ok(reading) = readings.read(ahead.rules().collect(), &mut alone) else {
            return Ok(None);
        };
        let expanded = reading.rules.expand_gathered(forms, approvals, env).await;
        let Ok((given, gathered)) = expanded else {
            return Ok(None);
        };
        let known = words.len();
        let made = given.iter().flatten().flat_map(|given| &given.forms);
        made.for_each(|form| applied(form, &mut words));
        // One that no template writes, as an operator a variable holds.
        if words.len() > known {
            let asked = ahead.take(words.iter().map(String::as_str), env).await;
            match asked {
                Ok(true) => continue,
                Ok(false) => {}
                Err(_) => return Ok(None),
            }
        }
        if !apart(&ahead, &reading) {
            // What a form came to on the way counts too, though it stands in
            // no result.
            let mut met = words.clone();
            for origin in reading.rules.origins(&gathered) {
                applied(&origin.concluded, &mut met);
            }
            if !all_led_to(&ahead, &met) {
                return Ok(None);
            }
        }
        let mut refused = reading.refused;
        refused.extend((alone.into_iter()).filter_map(|(entity, error)| Some((entity, error?))));
        *rules = ahead;
        return Ok(Some(Evaluated {
            forms: given,
            by: (reading.rules, gathered),
            refused,
        }));
    }
}

/// The operators the rules of `rules` write whose rules were not looked up.
fn unknown(rules: &SyntaxRules) -> BTreeSet<String> {
    let made = rules.rules().flat_map(SyntaxRule::makes);
    made.filter(|operator| !rules.holds(operator)).collect()
}

/// Look up the rules of every operator that the templates of `rules` write, and
/// of those that theirs do. Whether all were, and are not too many.
pub(super) async fn reached<E: Reader>(rules: &mut SyntaxRules, env: &E) -> bool {
    loop {
        if rules.rules().count() > RULES {
            return false;
        }
        let more = unknown(rules);
        if more.is_empty() {
            return true;
        }
        if (rules.take(more.iter().map(String::as_str), env).await).is_err() {
            return false;
        }
    }
}

/// Whether a rule of `rules` that no form leads to leaves the others as they
/// are.
fn apart(rules: &SyntaxRules, reading: &Reading) -> bool {
    let follows = |rule: &SyntaxRule| {
        let mut reads = rule.reads().iter();
        reads.any(|the| FOLLOWED.contains(&the.as_str()))
    };
    reading.is_whole() && !rules.rules().any(follows)
}

/// Whether some word of `words` leads to each rule of `rules`.
fn all_led_to(rules: &SyntaxRules, words: &BTreeSet<String>) -> bool {
    let led: BTreeSet<_> = words.iter().flat_map(|word| rules.leads_to(word)).gather();
    rules.rules().all(|rule| led.contains(rule.entity()))
}

#[cfg(test)]
mod tests {
    use anyhow::Result;
    use dialog_common::{Holds as _, held_key};
    use std::sync::Arc;

    use super::super::lower;
    use super::super::reading::tests::{Env, greet, opened, read, store, tree};
    use super::super::stored::{attributes, by_steps, defined, evaluate, stored};
    use super::*;
    use crate::phase;

    /// How the rules of a document were read.
    #[derive(Debug, PartialEq)]
    enum Way {
        /// By what the templates write.
        Ahead,
        /// As each word turned up.
        Steps,
    }

    /// A rule of `word` over two parts, that comes to `made`.
    fn taken(word: &str, made: &str) -> String {
        format!(
            "(deduce {{
              :when   #{{(?f :syntax-form `({word} ?who ?what))}}
              :assert #{{(?f :syntax-expansion* `{made})}}}})"
        )
    }

    /// Everything said of `forms`: what each comes to or why it is refused,
    /// the rules set aside, and which rule concluded what.
    fn said(evaluated: Evaluated) -> [String; 3] {
        let (rules, gathered) = evaluated.by;
        let named: Vec<_> = (evaluated.forms.iter())
            .map(|form| match form {
                Ok(form) => Ok((&form.forms, &form.warnings, rules.names(&form.through))),
                Err(error) => Err(error.to_string()),
            })
            .collect();
        [
            format!("{named:#?}"),
            format!("{:#?}", evaluated.refused),
            format!("{:#?}", rules.origins(&gathered)),
        ]
    }

    /// What `text` comes to by `rules` stored in order, which has to be what it
    /// comes to by steps; the way it was reached, and how many sets of rules
    /// were read for it.
    async fn alike(rules: &[&str], text: &str) -> Result<([String; 3], Way, usize)> {
        let rules: Result<Vec<_>> = (rules.iter())
            .map(|rule| Ok(stored(&tree(rule)?, &[])?))
            .collect();
        alike_by(rules?, text).await
    }

    async fn alike_by(rules: Vec<SyntaxRule>, text: &str) -> Result<([String; 3], Way, usize)> {
        let (env, branch) = opened().await?;
        for rule in rules {
            store(&branch, rule, &env).await?;
        }
        let approvals = Approvals::of(&branch);
        let forms = crate::parse(text)?;
        let fresh = |env: &Env| {
            env.hold(
                held_key::<Readings>(super::super::reading::HELD),
                Arc::new(Readings::default()),
            );
        };
        fresh(&env);
        let stepped = by_steps(&forms, &mut branch.syntax_rules(), &approvals, &env).await?;
        fresh(&env);
        let mut rules = branch.syntax_rules();
        let ahead = evaluated(&forms, &mut rules, &approvals, &env).await?;
        let way = match ahead {
            Some(_) => Way::Ahead,
            None => Way::Steps,
        };
        fresh(&env);
        let given = evaluate(&forms, &mut branch.syntax_rules(), &approvals, &env).await?;
        let sets = read(&env);
        let given = said(given);
        assert_eq!(given, said(stepped));
        Ok((given, way, sets))
    }

    /// A chain is read once, however long it is.
    #[dialog_common::test]
    async fn it_reads_the_rules_of_a_chain_once() -> Result<()> {
        let rules = [
            taken("app/a", "(app/b ?who ?what)"),
            taken("app/b", "(assert (?who :app/two (app/c ?who ?what)))"),
            taken("app/b", "(app/c ?who ?what)"),
            taken("app/c", "(app/d ?who ?what)"),
            taken("app/d", "(assert (?who :app/greeting ?what))"),
        ];
        let rules: Vec<&str> = rules.iter().map(String::as_str).collect();
        let ([made, ..], way, sets) = alike(&rules, "(app/a person:1 \"x\")").await?;
        assert!(made.contains("app/greeting"), "{made}");
        assert_eq!((way, sets), (Way::Ahead, 1));
        // The last of it reads no more than its own.
        let (_, way, sets) = alike(&rules, "(app/d person:1 \"x\")").await?;
        assert_eq!((way, sets), (Way::Steps, 1));
        Ok(())
    }

    /// Rules that stand for each other, by a circle of templates, are looked
    /// up once each, and the form refused as it is by steps.
    #[dialog_common::test]
    async fn it_ends_where_templates_write_each_other() -> Result<()> {
        let rules = [
            taken("app/a", "(app/b ?who ?what)"),
            taken("app/b", "(app/a ?who ?what)"),
        ];
        let rules: Vec<&str> = rules.iter().map(String::as_str).collect();
        let ([made, ..], way, sets) = alike(&rules, "(app/a person:1 \"x\")").await?;
        assert!(made.contains("Err"), "{made}");
        assert_eq!((way, sets), (Way::Ahead, 1));
        Ok(())
    }

    /// Two rules of `app/pick`, the second of which takes a map alone and writes
    /// a word that [`PICK`] never comes to.
    fn picks() -> [String; 2] {
        let map = taken("app/pick", "(app/other ?who ?what)");
        [
            taken("app/pick", "(assert (?who :app/greeting ?what))"),
            map.replace("(app/pick ?who ?what)", "(app/pick ?who {:a ?what})"),
        ]
    }

    const PICK: &str = "(app/pick person:1 \"plain\")";

    /// A rule no form comes to is read beside the others and changes nothing.
    #[dialog_common::test]
    async fn it_comes_to_the_same_beside_a_rule_no_form_reaches() -> Result<()> {
        let [one, two] = picks();
        let other = greet(":app/name").replace("app/greet ", "app/other ");
        let ([made, ..], way, sets) = alike(&[&other, &one, &two], PICK).await?;
        assert!(made.contains("app/greeting"), "{made}");
        assert_eq!((way, sets), (Way::Ahead, 1));
        Ok(())
    }

    /// One of those that the driver refuses is said of no form that does not
    /// lead to it, and one a form comes to is.
    #[dialog_common::test]
    async fn it_says_a_refused_rule_only_where_a_form_reaches_it() -> Result<()> {
        // Its template names a variable no pattern does, which the driver
        // refuses and a branch may hold.
        let rule = tree(&taken("app/odd", "(assert (?who :app/name ?waht))"))?;
        assert!(stored(&rule, &[]).is_err());
        let read = lower::read(&rule, &phase::Words::new())?;
        let odd = defined(&read, &attributes(&[]))?;
        let to_odd = "(app/odd ?who ?what)";
        let [one, two] = picks();
        let two = two.replace("(app/other ?who ?what)", to_odd);
        let rules = vec![
            odd.clone(),
            stored(&tree(&one)?, &[])?,
            stored(&tree(&two)?, &[])?,
        ];
        let ([made, aside, _], way, _) = alike_by(rules, PICK).await?;
        assert!(made.contains("app/greeting"), "{made}");
        assert_eq!((aside.as_str(), way), ("{}", Way::Steps));

        let rules = vec![odd.clone(), stored(&tree(&taken("app/a", to_odd))?, &[])?];
        let ([_, aside, _], way, _) = alike_by(rules, "(app/a person:1 \"x\")").await?;
        assert!(aside.contains(&odd.entity().to_string()), "{aside}");
        assert_eq!(way, Way::Ahead);
        Ok(())
    }

    /// Where a rule reads what others conclude of a form, one no form comes to
    /// is not read beside it.
    #[dialog_common::test]
    async fn it_reads_by_steps_where_a_rule_reads_what_others_conclude() -> Result<()> {
        let warns = "(deduce {
          :when   #{(?f :syntax-expansion* ?made)}
          :assert #{(?f :syntax-warning* \"it was expanded\")}})";
        let other = greet(":app/name").replace("app/greet ", "app/other ");
        let [one, two] = picks();
        let ([made, ..], way, _) = alike(&[warns, &other, &one, &two], PICK).await?;
        assert!(made.contains("it was expanded"), "{made}");
        assert_eq!(way, Way::Steps);
        // With every rule reached, nothing is there to tell apart.
        let a = taken("app/a", "(app/other ?who ?what)");
        let ([made, ..], way, sets) = alike(&[warns, &other, &a], "(app/a person:1 \"x\")").await?;
        assert!(made.contains("it was expanded"), "{made}");
        assert_eq!((way, sets), (Way::Ahead, 1));
        Ok(())
    }

    /// An operator no template writes, since a variable holds it, is taken once
    /// a form is known to apply it.
    #[dialog_common::test]
    async fn it_reads_on_where_a_variable_holds_the_operator() -> Result<()> {
        let a = taken("app/a", "(app/each ?what)");
        let each = "(deduce {
          :when   #{(?f :syntax-form `(app/each (?with ?who ?said)))}
          :assert #{(?f :syntax-expansion* `(?with ?said ?who))}})";
        let hail = greet(":app/greeting").replace("app/greet ?who ?what", "app/hail ?what ?who");
        let text = "(app/a person:1 (app/hail person:2 \"x\"))";
        let ([made, ..], way, _) = alike(&[&a, each, &hail], text).await?;
        assert!(made.contains("app/greeting"), "{made}");
        assert_eq!(way, Way::Ahead);
        Ok(())
    }
}
