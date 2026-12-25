//! A rule about syntax is told from another by its entity and never by
//! its name (`dialog_notation::syntax_rules`, issue #1481).
//!
//! The entity is the one of the ordinary rule the rule is on the engine
//! alone: the canonical entity of a rule, which is the same for every
//! spelling of it. So one rule written under two names, under no name,
//! with other names for its variables and with its premises in another
//! order is one rule, both where the engine evaluates the rules whole
//! and where the inversion does; two rules with one entity that take one
//! form disagree about nothing; and a refusal names each rule by its
//! name and the first characters of its entity, or, for a rule with no
//! name, by the relation it concludes and those characters.

#![allow(deprecated)]

use anyhow::{Context, Result, bail};
use dialog_corpus::Entity;
use dialog_notation::syntax_rules::lower::whole::FORM_CLAIMS;
use dialog_notation::syntax_rules::{CLAIMS, Eval, Expanded, Rules};
use dialog_notation::{Analyzer, Error, Step, Syntax, check, read};
use dialog_peer::helpers::test_session_with_peer;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// Both ways the driver evaluates rules.
const WAYS: [Eval; 2] = [Eval::Inverted, Eval::Engine];

/// The smallest rule: one pattern and one expansion.
const SMALLEST: &str = r#"(deduce (?f :syntax/expansion `(?t :todo/overdue true)) :name :app/overdue
  (?f :syntax/form `(app/overdue ?t)))"#;

/// The smallest rule under another name.
const SMALLEST_OTHER_NAME: &str = r#"(deduce (?f :syntax/expansion `(?t :todo/overdue true)) :name :app/late
  (?f :syntax/form `(app/overdue ?t)))"#;

/// The smallest rule under no name.
const SMALLEST_NO_NAME: &str = r#"(deduce (?f :syntax/expansion `(?t :todo/overdue true))
  (?f :syntax/form `(app/overdue ?t)))"#;

/// The smallest rule with other names for its variables.
const SMALLEST_OTHER_VARIABLES: &str = r#"(deduce (?form :syntax/expansion `(?todo :todo/overdue true)) :name :app/overdue
  (?form :syntax/form `(app/overdue ?todo)))"#;

/// The smallest rule with no name and other names for its variables.
const SMALLEST_NO_NAME_OTHER_VARIABLES: &str = r#"(deduce (?form :syntax/expansion `(?todo :todo/overdue true))
  (?form :syntax/form `(app/overdue ?todo)))"#;

/// Another rule for the same form: it concludes another expansion.
const ANOTHER: &str = r#"(deduce (?f :syntax/expansion `(?t :todo/late true)) :name :app/overdue
  (?f :syntax/form `(app/overdue ?t)))"#;

/// The smallest rule with two premises: one that leaves a shape out.
const NARROWED: &str = r#"(deduce (?f :syntax/expansion `(?t :todo/overdue true)) :name :app/overdue
  (?f :syntax/form `(app/overdue ?t))
  (unless (?f :syntax/form `(app/overdue :never))))"#;

/// The same with its premises in the opposite order, other names for
/// its variables, and another name.
const NARROWED_RESPELLED: &str = r#"(deduce (?form :syntax/expansion `(?todo :todo/overdue true)) :name :app/late
  (unless (?form :syntax/form `(app/overdue :never)))
  (?form :syntax/form `(app/overdue ?todo)))"#;

/// The claims of the relations the rules with a set and a rest reach
/// their result through.
const DO_CLAIMS: &str = r#"
(claim (:app.do/assert* any) :app.do.form/assert)
(claim (:app.do/retract* any) :app.do.form/retract)
"#;

/// What a rule with a set and a rest reads: each fact an effect asserts
/// and each one it retracts, a row for each member of the set.
const DO_PARTS: &str = r#"
(deduce (?f :app.do/assert* ?fact) :name :app.do/assert
  (?f :syntax/form `(app/do {:effect #{... ?effects} ... ?keys}))
  (?effects collection/member ?effect)
  (?effect = `(assert ?fact)))
(deduce (?f :app.do/retract* ?fact) :name :app.do/retract
  (?f :syntax/form `(app/do {:effect #{... ?effects} ... ?keys}))
  (?effects collection/member ?effect)
  (?effect = `(retract ?fact)))
"#;

/// A rule with a set and a rest: every member of a set, one at a time,
/// and the rest of the keys of a record.
const SET: &str = r#"(deduce (?f :app.do/assert* ?fact) :name :app.do/assert
  (?f :syntax/form `(app/do {:effect #{... ?effects} ... ?keys}))
  (?effects collection/member ?effect)
  (?effect = `(assert ?fact)))"#;

/// The same under another name, with other names for its variables.
const SET_RESPELLED: &str = r#"(deduce (?form :app.do/assert* ?asserted) :name :app.do/asserted
  (?form :syntax/form `(app/do {:effect #{... ?all} ... ?more}))
  (?all collection/member ?one)
  (?one = `(assert ?asserted)))"#;

/// The same under no name.
const SET_NO_NAME: &str = r#"(deduce (?f :app.do/assert* ?fact)
  (?f :syntax/form `(app/do {:effect #{... ?effects} ... ?keys}))
  (?effects collection/member ?effect)
  (?effect = `(assert ?fact)))"#;

/// A rule with a set and a rest and three premises: the rest of a set
/// written into the set it concludes, the rest of the keys of a record,
/// and two sets gathered from what other rules conclude.
const INDUCE: &str = r#"(deduce (?f :syntax/induction* `(induce {:when #{... ?premises} :assert ?asserts :retract ?retracts}))
  :name :app.do/induce
  (?f :syntax/form `(app/do {:when #{... ?premises} ... ?keys}))
  (?f :app.do/assert* (distinct ?asserts))
  (?f :app.do/retract* (distinct ?retracts)))"#;

/// The same under another name, with other names for its variables and
/// its premises in the opposite order.
const INDUCE_RESPELLED: &str = r#"(deduce (?form :syntax/induction* `(induce {:when #{... ?when} :assert ?a :retract ?r}))
  :name :app.do/pull
  (?form :app.do/retract* (distinct ?r))
  (?form :app.do/assert* (distinct ?a))
  (?form :syntax/form `(app/do {:when #{... ?when} ... ?rest})))"#;

/// The same under no name, its premises in a third order.
const INDUCE_NO_NAME: &str = r#"(deduce (?f :syntax/induction* `(induce {:when #{... ?premises} :assert ?asserts :retract ?retracts}))
  (?f :app.do/assert* (distinct ?asserts))
  (?f :syntax/form `(app/do {:when #{... ?premises} ... ?keys}))
  (?f :app.do/retract* (distinct ?retracts)))"#;

/// Retagging, a form the rules with a set and a rest take.
const RETAG: &str = r#"(app/do {:effect #{(assert (?i :item/tag* ?b)) (retract (?i :item/tag* ?a))}
     :when #{(_ :item/retag! {:item ?i :from ?a :to ?b})}})"#;

/// The tree of the one form `text` writes.
fn tree(text: &str) -> Result<Syntax> {
    let forms = read(text)?;
    let form = forms.first().context("a form")?;
    Ok(Syntax::try_from(form)?)
}

/// What tells the last rule `text` writes from another, evaluated as
/// `eval` says.
fn told(text: &str, eval: Eval) -> Result<Entity> {
    let rules = Rules::read_by(text, eval)?;
    Ok(rules.told().last().context("a rule")?.clone())
}

/// The first characters of `entity` a rule is said by.
fn segment(entity: &Entity) -> Result<String> {
    let entity = entity.to_string();
    let hash = entity.strip_prefix("rule:").context("a rule's entity")?;
    Ok(hash.chars().take(6).collect())
}

/// What the rules `text` writes make of `form`, evaluated as `eval`
/// says.
async fn expanded(text: &str, form: &str, eval: Eval) -> Result<Result<Expanded, Error>> {
    let (operator, _profile) = test_session_with_peer().await;
    let rules = Rules::read_by(text, eval)?;
    Ok(rules.expand(&[tree(form)?], &operator).await?.remove(0))
}

/// Every spelling in `spellings` is told by one entity, in both ways of
/// evaluating and the same entity in both, and `other` by another.
fn one_entity(before: &str, spellings: &[&str], other: &str) -> Result<Entity> {
    let first = told(&format!("{before}\n{}", spellings[0]), Eval::Engine)?;
    assert!(first.to_string().starts_with("rule:"), "{first}");
    for eval in WAYS {
        for spelling in spellings {
            assert_eq!(
                told(&format!("{before}\n{spelling}"), eval)?,
                first,
                "{eval:?}: {spelling}"
            );
        }
        assert_ne!(
            told(&format!("{before}\n{other}"), eval)?,
            first,
            "{eval:?}"
        );
    }
    Ok(first)
}

/// The smallest rule is one entity under two names, under no name and
/// with other names for its variables, and the entity is the canonical
/// entity of the ordinary rule it is compiled to on the engine alone.
/// A rule that concludes something else is another.
#[dialog_common::test]
fn the_smallest_rule_is_one_entity_however_it_is_written() -> Result<()> {
    let entity = one_entity(
        "",
        &[
            SMALLEST,
            SMALLEST_OTHER_NAME,
            SMALLEST_NO_NAME,
            SMALLEST_OTHER_VARIABLES,
            SMALLEST_NO_NAME_OTHER_VARIABLES,
        ],
        ANOTHER,
    )?;
    for spelling in [SMALLEST, SMALLEST_OTHER_NAME, SMALLEST_NO_NAME] {
        // The ordinary rule it is lowered to, compiled here as any rule
        // is and not by the driver, which compiles a copy of it that
        // also says which rule concluded.
        let rules = Rules::read_by(spelling, Eval::Engine)?;
        let mut text = format!("{CLAIMS}{FORM_CLAIMS}");
        for rule in rules.lowered() {
            text.push_str(&rule.text());
        }
        let checked = check(&mut Analyzer::new()?, &text);
        let compiled: Vec<Entity> = checked
            .steps()
            .iter()
            .filter_map(|step| match step {
                Step::Deduce(rule) => Some(rule.this()),
                _ => None,
            })
            .collect();
        assert_eq!(compiled, std::slice::from_ref(&entity), "{spelling}");
    }
    Ok(())
}

/// The premises of a rule may be written in any order: the smallest
/// rule with two is one entity in both, and another than the rule with
/// one.
#[dialog_common::test]
fn the_premises_of_a_rule_are_in_no_order() -> Result<()> {
    one_entity("", &[NARROWED, NARROWED_RESPELLED], SMALLEST)?;
    Ok(())
}

/// A rule with a set and a rest is one entity under two names, under no
/// name, with other names for its variables and with its premises in
/// another order.
#[dialog_common::test]
fn a_rule_with_a_set_and_a_rest_is_one_entity_however_it_is_written() -> Result<()> {
    let retract = r#"(deduce (?f :app.do/retract* ?fact) :name :app.do/assert
  (?f :syntax/form `(app/do {:effect #{... ?effects} ... ?keys}))
  (?effects collection/member ?effect)
  (?effect = `(retract ?fact)))"#;
    one_entity(DO_CLAIMS, &[SET, SET_RESPELLED, SET_NO_NAME], retract)?;

    let before = format!("{DO_CLAIMS}\n{DO_PARTS}");
    let without = r#"(deduce (?f :syntax/induction* `(induce {:when #{... ?premises} :assert ?asserts}))
  :name :app.do/induce
  (?f :syntax/form `(app/do {:when #{... ?premises} ... ?keys}))
  (?f :app.do/assert* (distinct ?asserts)))"#;
    one_entity(
        &before,
        &[INDUCE, INDUCE_RESPELLED, INDUCE_NO_NAME],
        without,
    )?;
    Ok(())
}

/// The same rule met more than once is no conflict: every spelling of
/// one rule read together takes a form as the rule alone does, and the
/// form is said to have gone through the one rule, by the least of its
/// names.
#[dialog_common::test]
async fn one_rule_written_more_than_once_is_no_conflict() -> Result<()> {
    for eval in WAYS {
        let alone = expanded(SMALLEST, "(app/overdue ?x)", eval).await??;
        let together = [
            SMALLEST,
            SMALLEST_OTHER_NAME,
            SMALLEST_NO_NAME,
            SMALLEST_OTHER_VARIABLES,
            SMALLEST_NO_NAME_OTHER_VARIABLES,
        ]
        .join("\n");
        let all = expanded(&together, "(app/overdue ?x)", eval).await??;
        assert_eq!(all.forms, alone.forms, "{eval:?}");
        assert_eq!(all.through, ["app/late"], "{eval:?}");

        let before = format!("{DO_CLAIMS}\n{DO_PARTS}");
        let alone = expanded(&format!("{before}\n{INDUCE}"), RETAG, eval).await??;
        let all = expanded(
            &format!("{before}\n{SET_RESPELLED}\n{INDUCE}\n{INDUCE_NO_NAME}\n{INDUCE_RESPELLED}"),
            RETAG,
            eval,
        )
        .await??;
        assert_eq!(all.forms, alone.forms, "{eval:?}");
        assert_eq!(all.forms.len(), 1, "{eval:?}");
    }
    Ok(())
}

/// A form that went through a rule with no name says the relation the
/// rule concludes and the first characters of its entity, the same
/// however the rule is spelled and whichever way it is evaluated.
#[dialog_common::test]
async fn a_rule_with_no_name_is_said_by_its_relation_and_its_entity() -> Result<()> {
    let entity = told(SMALLEST_NO_NAME, Eval::Engine)?;
    let said = format!("syntax/expansion#{}", segment(&entity)?);
    for eval in WAYS {
        for spelling in [SMALLEST_NO_NAME, SMALLEST_NO_NAME_OTHER_VARIABLES] {
            let expanded = expanded(spelling, "(app/overdue ?x)", eval).await??;
            assert_eq!(expanded.through, std::slice::from_ref(&said), "{eval:?}");
        }
    }
    Ok(())
}

/// Two rules that disagree are named by their entities: each by its
/// name and the first characters of its entity, a rule with no name by
/// the relation it concludes, and a rule written twice once. Both ways
/// of evaluating refuse the form with the same words.
#[dialog_common::test]
async fn a_conflict_names_each_rule_by_its_entity() -> Result<()> {
    let smallest = segment(&told(SMALLEST, Eval::Engine)?)?;
    let another = segment(&told(ANOTHER, Eval::Engine)?)?;
    assert_ne!(smallest, another);
    // The two rules have one name, and are two rules all the same.
    let cases = [
        (
            format!("{SMALLEST}\n{ANOTHER}"),
            vec![
                format!("`app/overdue#{another}`"),
                format!("`app/overdue#{smallest}`"),
            ],
        ),
        // The first is written three times, under two names and none.
        (
            format!("{SMALLEST_NO_NAME}\n{ANOTHER}\n{SMALLEST_OTHER_NAME}\n{SMALLEST}"),
            vec![
                format!("`app/late#{smallest}`"),
                format!("`app/overdue#{another}`"),
            ],
        ),
        // A rule with no name is named by the relation it concludes.
        (
            format!("{SMALLEST_NO_NAME_OTHER_VARIABLES}\n{ANOTHER}\n{SMALLEST_NO_NAME}"),
            vec![
                format!("`app/overdue#{another}`"),
                format!("`syntax/expansion#{smallest}`"),
            ],
        ),
    ];
    for (rules, mut expected) in cases {
        expected.sort();
        let mut messages = Vec::new();
        for eval in WAYS {
            let error = match expanded(&rules, "(app/overdue ?x)", eval).await? {
                Err(error) => error,
                Ok(expanded) => bail!("{eval:?}: not refused: {:?}", expanded.forms),
            };
            let Error::Several(form, named, why) = &error else {
                bail!("{eval:?}: {error:?}");
            };
            assert_eq!(form, "(app/overdue ?x)");
            assert_eq!(named, &expected, "{eval:?}");
            assert!(why.contains("different expansions"), "{why}");
            messages.push(error.to_string());
        }
        assert_eq!(messages[0], messages[1], "the same words both ways");
    }
    Ok(())
}

/// Every order of `parts`, each order the parts joined by a space.
fn orders(parts: &[&str]) -> Vec<String> {
    fn go(left: &mut Vec<usize>, taken: &mut Vec<usize>, out: &mut Vec<Vec<usize>>) {
        if left.is_empty() {
            out.push(taken.clone());
            return;
        }
        for at in 0..left.len() {
            let part = left.remove(at);
            taken.push(part);
            go(left, taken, out);
            taken.pop();
            left.insert(at, part);
        }
    }
    let mut out = Vec::new();
    go(&mut (0..parts.len()).collect(), &mut Vec::new(), &mut out);
    out.into_iter()
        .map(|order| {
            order
                .into_iter()
                .map(|at| parts[at])
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect()
}

/// A set pattern parts a set whatever order its parts are written in,
/// so a rule whose set pattern is written in every order of its parts is
/// one rule under one entity, in both ways of evaluating: a member
/// written out, two runs of a pattern and a run of every other member, in each of their twenty-four orders, and in each with other
/// names for its variables. A rule one of whose parts names another
/// kind of member is another rule.
#[dialog_common::test]
fn a_set_pattern_is_one_entity_in_every_order_of_its_parts() -> Result<()> {
    let rule = |name: &str, set: &str| {
        format!(
            "(deduce (?f :syntax/expansion `(app/parted #{{... ?a}} #{{... ?r}} #{{... ?other}})) \
             :name {name}\n  (?f :syntax/form `(app/part #{{{set}}})))"
        )
    };
    let respelled = |set: &str| {
        format!(
            "(deduce (?form :syntax/expansion `(app/parted #{{... ?asserted}} #{{... ?retracted}} \
             #{{... ?others}}))\n  (?form :syntax/form `(app/part #{{{set}}})))"
        )
    };
    let mut spellings: Vec<String> = orders(&[
        ":first",
        "... (assert ?a)",
        "... (retract ?r)",
        "... ?other",
    ])
    .iter()
    .map(|set| rule(":app/part", set))
    .collect();
    assert_eq!(spellings.len(), 24);
    spellings.extend(
        orders(&[
            ":first",
            "... (assert ?asserted)",
            "... (retract ?retracted)",
            "... ?others",
        ])
        .iter()
        .map(|set| respelled(set)),
    );
    let spellings: Vec<&str> = spellings.iter().map(String::as_str).collect();
    let other = rule(
        ":app/part",
        ":first ... (assert ?a) ... (derive ?r) ... ?other",
    );
    one_entity("", &spellings, &other)?;
    Ok(())
}

/// The rule of every order takes a form the same: the members of a set
/// in the parts they fit, whichever part is written first and in
/// whatever order the form writes its members.
#[dialog_common::test]
async fn a_set_pattern_takes_a_form_the_same_in_every_order_of_its_parts() -> Result<()> {
    for eval in WAYS {
        for set in orders(&[
            ":first",
            "... (assert ?a)",
            "... (retract ?r)",
            "... ?other",
        ]) {
            let rule = format!(
                "(deduce (?f :syntax/expansion `(app/parted #{{... ?a}} #{{... ?r}} #{{... ?other}})) \
                 :name :app/part\n  (?f :syntax/form `(app/part #{{{set}}})))"
            );
            for form in [
                "(app/part #{(retract 4) :six (assert 3) :first (assert 1) 5 (retract 2)})",
                "(app/part #{(assert 3) (retract 2) 5 (retract 4) :first :six (assert 1)})",
            ] {
                let taken = expanded(&rule, form, eval)
                    .await?
                    .map_err(|error| anyhow::anyhow!("{eval:?}: {set}: {error}"))?;
                let expected = tree("(app/parted #{1 3} #{2 4} #{5 :six})")?.entity()?;
                let forms: Vec<Entity> = taken
                    .forms
                    .iter()
                    .map(Syntax::entity)
                    .collect::<Result<_, _>>()?;
                assert_eq!(
                    forms,
                    std::slice::from_ref(&expected),
                    "{eval:?}: {set}: {form}"
                );
            }
        }
    }
    Ok(())
}
