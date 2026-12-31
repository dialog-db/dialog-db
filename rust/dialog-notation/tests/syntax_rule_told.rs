//! A rule about syntax is told from another by its entity and never by
//! its name (`dialog_notation::syntax_rules`, issue #1481).
//!
//! The entity is the one the rule is stored under, that of its canonical
//! definition, which is the same for every spelling of it and says nothing
//! of how the driver evaluates it. So one rule written under two names, under no name,
//! with other names for its variables and with its premises in another
//! order is one rule, both where the engine evaluates the rules whole
//! and where the inversion does; two rules with one entity that take one
//! form are one rule; and a warning names each rule by its
//! name and the first characters of its entity, or, for a rule with no
//! name, by the relation it concludes and those characters.

#![allow(deprecated)]

use anyhow::{Context, Result, bail};
use dialog_corpus::Entity;
use dialog_notation::compiler::check;
use dialog_notation::syntax_rules::{Eval, Expanded, Rules, stored};
use dialog_notation::{Analyzer, Error, Step, Syntax, read};
use dialog_peer::helpers::test_session_with_peer;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// Both ways the driver evaluates rules.
const WAYS: [Eval; 2] = [Eval::Inverted, Eval::Engine];

/// The smallest rule: one pattern and one expansion.
const SMALLEST: &str = r#"(rule (deduce (?f :syntax-expansion* `(?t :todo/overdue true))) @name :app/overdue
  (?f :syntax-form `(app/overdue ?t)))"#;

/// The smallest rule under another name.
const SMALLEST_OTHER_NAME: &str = r#"(rule (deduce (?f :syntax-expansion* `(?t :todo/overdue true))) @name :app/late
  (?f :syntax-form `(app/overdue ?t)))"#;

/// The smallest rule under no name.
const SMALLEST_NO_NAME: &str = r#"(rule (deduce (?f :syntax-expansion* `(?t :todo/overdue true)))
  (?f :syntax-form `(app/overdue ?t)))"#;

/// The smallest rule with other names for its variables.
const SMALLEST_OTHER_VARIABLES: &str = r#"(rule (deduce (?form :syntax-expansion* `(?todo :todo/overdue true))) @name :app/overdue
  (?form :syntax-form `(app/overdue ?todo)))"#;

/// The smallest rule with no name and other names for its variables.
const SMALLEST_NO_NAME_OTHER_VARIABLES: &str = r#"(rule (deduce (?form :syntax-expansion* `(?todo :todo/overdue true)))
  (?form :syntax-form `(app/overdue ?todo)))"#;

/// Another rule for the same form: it concludes another expansion.
const ANOTHER: &str = r#"(rule (deduce (?f :syntax-expansion* `(?t :todo/late true))) @name :app/overdue
  (?f :syntax-form `(app/overdue ?t)))"#;

/// The smallest rule with two premises: one that leaves a shape out.
const NARROWED: &str = r#"(rule (deduce (?f :syntax-expansion* `(?t :todo/overdue true))) @name :app/overdue
  (?f :syntax-form `(app/overdue ?t))
  (unless (?f :syntax-form `(app/overdue :never))))"#;

/// The same with its premises in the opposite order, other names for
/// its variables, and another name.
const NARROWED_RESPELLED: &str = r#"(rule (deduce (?form :syntax-expansion* `(?todo :todo/overdue true))) @name :app/late
  (unless (?form :syntax-form `(app/overdue :never)))
  (?form :syntax-form `(app/overdue ?todo)))"#;

/// The claims of the relations the rules with a set and a rest reach
/// their result through.
const DO_CLAIMS: &str = r#"
(concept :app-do/assert :the app.do.form/assert :as any)
(concept :app-do/retract :the app.do.form/retract :as any)
"#;

/// What a rule with a set and a rest reads: each fact an effect asserts
/// and each one it retracts, a row for each member of the set.
const DO_PARTS: &str = r#"
(rule (deduce (?f :app-do/assert* ?fact)) @name :app.do/assert
  (?f :syntax-form `(app/do {:effect #{... ?effects} ... ?keys}))
  (?effects collection-member ?effect)
  (?effect = `(assert ?fact)))
(rule (deduce (?f :app-do/retract* ?fact)) @name :app.do/retract
  (?f :syntax-form `(app/do {:effect #{... ?effects} ... ?keys}))
  (?effects collection-member ?effect)
  (?effect = `(retract ?fact)))
"#;

/// A rule with a set and a rest: every member of a set, one at a time,
/// and the rest of the keys of a record.
const SET: &str = r#"(rule (deduce (?f :app-do/assert* ?fact)) @name :app.do/assert
  (?f :syntax-form `(app/do {:effect #{... ?effects} ... ?keys}))
  (?effects collection-member ?effect)
  (?effect = `(assert ?fact)))"#;

/// The same under another name, with other names for its variables.
const SET_RESPELLED: &str = r#"(rule (deduce (?form :app-do/assert* ?asserted)) @name :app.do/asserted
  (?form :syntax-form `(app/do {:effect #{... ?all} ... ?more}))
  (?all collection-member ?one)
  (?one = `(assert ?asserted)))"#;

/// The same under no name.
const SET_NO_NAME: &str = r#"(rule (deduce (?f :app-do/assert* ?fact))
  (?f :syntax-form `(app/do {:effect #{... ?effects} ... ?keys}))
  (?effects collection-member ?effect)
  (?effect = `(assert ?fact)))"#;

/// A rule with a set and a rest and three premises: the rest of a set
/// written into the set it concludes, the rest of the keys of a record,
/// and two sets gathered from what other rules conclude.
const INDUCE: &str = r#"(rule (deduce (?f :syntax-induction* `(induce {:when #{... ?premises} :assert ?asserts :retract ?retracts})))
  @name :app.do/induce
  (?f :syntax-form `(app/do {:when #{... ?premises} ... ?keys}))
  (?f :app-do/assert* ?each) (?asserts = (distinct ?each))
  (?f :app-do/retract* ?each2) (?retracts = (distinct ?each2)))"#;

/// The same under another name, with other names for its variables and
/// its premises in the opposite order.
const INDUCE_RESPELLED: &str = r#"(rule (deduce (?form :syntax-induction* `(induce {:when #{... ?when} :assert ?a :retract ?r})))
  @name :app.do/pull
  (?form :app-do/retract* ?each) (?r = (distinct ?each))
  (?form :app-do/assert* ?each2) (?a = (distinct ?each2))
  (?form :syntax-form `(app/do {:when #{... ?when} ... ?rest})))"#;

/// The same under no name, its premises in a third order.
const INDUCE_NO_NAME: &str = r#"(rule (deduce (?f :syntax-induction* `(induce {:when #{... ?premises} :assert ?asserts :retract ?retracts})))
  (?f :app-do/assert* ?each) (?asserts = (distinct ?each))
  (?f :syntax-form `(app/do {:when #{... ?premises} ... ?keys}))
  (?f :app-do/retract* ?each2) (?retracts = (distinct ?each2)))"#;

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
    let (_, hash) = entity.rsplit_once(':').context("a rule's entity")?;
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
/// with other names for its variables, and the entity is the one it is
/// stored under. A rule that concludes something else is another.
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
        let stored = stored(&tree(spelling)?, &[])?;
        assert_eq!(stored.entity(), &entity, "{spelling}");
    }
    Ok(())
}

/// A rule with no stored form, for a comparison with a tree after `'`.
const QUOTED: &str = "(rule (deduce (?f :syntax-expansion* `(app/quoted ?x)))
  (?f :syntax-form `(app/quote ?x)) (?x = '(a 1)))";

/// A rule that tests what kind of node a part is.
const LISTED: &str = "(rule (deduce (?f :syntax-expansion* `(app/listed ?x)))
  (?f :syntax-form `(app/list ?x)) (list ?x))";

/// The entity of a rule is a part of what replicas sync: an approval names
/// two rules by theirs. A change of these is a change of what is stored, and
/// undoes every approval written before it.
#[dialog_common::test]
fn the_entity_of_a_rule_does_not_change() -> Result<()> {
    let known = [
        (
            SMALLEST,
            "deduce:1:4ZnBEAkAUQdzyhsgEQ1Zp9b9d6BfkhfMVKgy5YwrRgHg",
        ),
        (
            NARROWED,
            "deduce:1:DTSAP1ZAwaYW1WyyFaqVAjUArekbdzb7PGoZd9QJrwmi",
        ),
        (
            LISTED,
            "deduce:1:EXACSyE1cHLQxp5ysZkCrSTGWttdT6S3wLuNCN5WLofL",
        ),
        (QUOTED, "rule:eWGdTzuufUyoG5hZPfMusEh2pVPQe46P3LatTTrnRZa"),
    ];
    for (rule, entity) in known {
        assert_eq!(told(rule, Eval::Inverted)?.to_string(), entity, "{rule}");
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
    let retract = r#"(rule (deduce (?f :app-do/retract* ?fact)) @name :app.do/assert
  (?f :syntax-form `(app/do {:effect #{... ?effects} ... ?keys}))
  (?effects collection-member ?effect)
  (?effect = `(retract ?fact)))"#;
    let set = one_entity(DO_CLAIMS, &[SET, SET_RESPELLED, SET_NO_NAME], retract)?;
    assert!(set.to_string().starts_with("deduce:1:"), "{set}");

    let before = format!("{DO_CLAIMS}\n{DO_PARTS}");
    let without = r#"(rule (deduce (?f :syntax-induction* `(induce {:when #{... ?premises} :assert ?asserts})))
  @name :app.do/induce
  (?f :syntax-form `(app/do {:when #{... ?premises} ... ?keys}))
  (?f :app-do/assert* ?each) (?asserts = (distinct ?each)))"#;
    let induce = one_entity(
        &before,
        &[INDUCE, INDUCE_RESPELLED, INDUCE_NO_NAME],
        without,
    )?;
    assert!(induce.to_string().starts_with("deduce:1:"), "{induce}");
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
        assert_eq!(
            Rules::read_by(&together, eval)?.names(&all.through),
            ["app/late"],
            "{eval:?}"
        );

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
    let said = format!("syntax-expansion*#{}", segment(&entity)?);
    for eval in WAYS {
        for spelling in [SMALLEST_NO_NAME, SMALLEST_NO_NAME_OTHER_VARIABLES] {
            let expanded = expanded(spelling, "(app/overdue ?x)", eval).await??;
            assert_eq!(
                Rules::read_by(spelling, eval)?.names(&expanded.through),
                std::slice::from_ref(&said),
                "{eval:?}"
            );
        }
    }
    Ok(())
}

/// The warning of two rules that conclude different things of a form
/// names them by their entities: each by its name and the first
/// characters of its entity, a rule with no name by the relation it
/// concludes, and a rule written twice once. Both ways of evaluating warn
/// with the same words.
#[dialog_common::test]
async fn a_warning_names_each_rule_by_its_entity() -> Result<()> {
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
                format!("`syntax-expansion*#{smallest}`"),
            ],
        ),
    ];
    for (rules, mut expected) in cases {
        expected.sort();
        let mut messages = Vec::new();
        for eval in WAYS {
            let expanded = expanded(&rules, "(app/overdue ?x)", eval).await??;
            let made: Vec<String> = expanded.forms.iter().map(ToString::to_string).collect();
            assert_eq!(
                made,
                ["(?x :todo/late true)", "(?x :todo/overdue true)"],
                "{eval:?}"
            );
            let [warning] = expanded.warnings.as_slice() else {
                bail!("{eval:?}: one warning: {:?}", expanded.warnings);
            };
            assert!(warning.starts_with("(app/overdue ?x)"), "{warning}");
            assert!(
                warning.contains(&format!("the rules {} and {}", expected[0], expected[1])),
                "{eval:?}: {warning}"
            );
            messages.push(warning.clone());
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
            "(rule (deduce (?f :syntax-expansion* `(app/parted #{{... ?a}} #{{... ?r}} #{{... ?other}}))) \
             @name {name}\n  (?f :syntax-form `(app/part #{{{set}}})))"
        )
    };
    let respelled = |set: &str| {
        format!(
            "(rule (deduce (?form :syntax-expansion* `(app/parted #{{... ?asserted}} #{{... ?retracted}} \
             #{{... ?others}})))\n  (?form :syntax-form `(app/part #{{{set}}})))"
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
                "(rule (deduce (?f :syntax-expansion* `(app/parted #{{... ?a}} #{{... ?r}} #{{... ?other}}))) \
                 @name :app/part\n  (?f :syntax-form `(app/part #{{{set}}})))"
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

/// A rule the engine alone cannot say yet: a part of a set that
/// is a map one of whose keys a member may leave out
/// (`design/macros/engine-gaps.md`).
const PARTED: &str =
    "(rule (deduce (?f :syntax-expansion* `(app/parted #{... ?t} #{... ?x}))) @name :app/parted
  (?f :syntax-form `(app/part #{... {:the ?t :b (option _)} ... (assert ?x)})))";

/// The same rule with other names for its variables and another name.
const PARTED_RENAMED: &str =
    "(rule (deduce (?g :syntax-expansion* `(app/parted #{... ?u} #{... ?y}))) @name :app/other
  (?g :syntax-form `(app/part #{... {:the ?u :b (option _)} ... (assert ?y)})))";

/// The same with a shape left out: another rule.
const PARTED_NARROWED: &str =
    "(rule (deduce (?f :syntax-expansion* `(app/parted #{... ?t} #{... ?x}))) @name :app/parted
  (?f :syntax-form `(app/part #{... {:the ?t :b (option _)} ... (assert ?x)}))
  (unless (?f :syntax-form `(app/part :never))))";

/// That one with its premises in the other order, other names for its
/// variables and no name.
const PARTED_NARROWED_RESPELLED: &str =
    "(rule (deduce (?g :syntax-expansion* `(app/parted #{... ?u} #{... ?y})))
  (unless (?g :syntax-form `(app/part :never)))
  (?g :syntax-form `(app/part #{... {:the ?u :b (option _)} ... (assert ?y)})))";

/// A rule only one way of evaluating can run is told by one entity all
/// the same, whatever its variables are called and whatever order its
/// premises are written in, and the rows of a form's origin name it by
/// that entity (the review of the origin relation, F4). The entity is
/// of the rule as it was written, so neither lowering is in it.
#[dialog_common::test]
async fn a_rule_one_way_alone_can_run_is_one_entity_however_it_is_written() -> Result<()> {
    for text in [PARTED, PARTED_NARROWED] {
        assert!(
            Rules::read_by(text, Eval::Engine).is_err(),
            "the engine alone says {text}: it is told by the rule compiled there"
        );
    }
    let parted = told(PARTED, Eval::Inverted)?;
    assert!(parted.to_string().starts_with("deduce:1:"), "{parted}");
    assert_eq!(told(PARTED_RENAMED, Eval::Inverted)?, parted);
    let narrowed = told(PARTED_NARROWED, Eval::Inverted)?;
    assert_ne!(narrowed, parted);
    assert_eq!(told(PARTED_NARROWED_RESPELLED, Eval::Inverted)?, narrowed);

    // The rows of a form name the rule by that entity, in either
    // spelling, and the two spellings written together give one row.
    let (operator, _profile) = test_session_with_peer().await;
    let form = tree("(app/part #{{:the 1} (assert 2)})")?;
    let mut rows = Vec::new();
    for text in [
        PARTED.to_string(),
        PARTED_RENAMED.to_string(),
        format!("{PARTED}\n{PARTED_RENAMED}"),
    ] {
        let rules = Rules::read_by(&text, Eval::Inverted)?;
        let origin = rules.origin(&[&form], &operator).await?;
        let [row] = origin.as_slice() else {
            bail!("one row: {origin:?}");
        };
        assert_eq!(row.rule, parted, "{text}");
        rows.push((row.form.to_string(), row.concluded.to_string()));
    }
    assert_eq!(rows[0], rows[1]);
    assert_eq!(rows[0], rows[2]);
    Ok(())
}

/// A rule told by how it was written is told by what its relations are
/// kept under, as a stored rule is: one name claimed at two
/// attributes makes two rules, and two names claimed at one make one. The
/// members of its set are in no order.
#[dialog_common::test]
fn a_rule_told_as_written_is_told_by_its_attributes() -> Result<()> {
    let rule = |name: &str, the: &str, set: &str| {
        format!(
            "(concept :{name} :the {the} :as any)
(rule (deduce (?f :syntax-expansion* `(app/parted #{{... ?t}} #{{... ?x}})))
  (?f :syntax-form `(app/part {set}))
  (?f :{name}* (distinct ?z)) (?z = '(a 1)))"
        )
    };
    let set = "#{... {:the ?t :b (option _)} ... (assert ?x)}";
    let text = rule("app/m", "demo.app/one", set);
    let told = |text: &str| -> Result<Entity> {
        let rules = Rules::read_by(text, Eval::Inverted)?;
        Ok(rules.told().first().context("a rule")?.clone())
    };
    let one = told(&text)?;
    assert!(one.to_string().starts_with("rule:"), "it is stored: {one}");
    assert_ne!(told(&rule("app/m", "demo.app/two", set))?, one);
    assert_eq!(told(&rule("app/n", "demo.app/one", set))?, one);
    let turned = "#{... (assert ?x) ... {:b (option _) :the ?t}}";
    assert_eq!(told(&rule("app/m", "demo.app/one", turned))?, one);
    Ok(())
}

/// A rule about syntax written as an `assert` with premises is the `deduce` it stands
/// for: one entity, one expansion, and the check of a text finds it. One
/// that says nothing of syntax stays a form of the text.
#[dialog_common::test]
async fn a_rule_about_syntax_may_be_written_with_deduce() -> Result<()> {
    let body = "(deduce (?f :syntax-expansion* `(assert (?t :todo/overdue true))))
  (?f :syntax-form `(app/overdue ?t))";
    let concept = format!("(rule {body})");
    for eval in [Eval::Inverted, Eval::Engine] {
        assert_eq!(
            told(&concept, eval)?,
            told(
                "(deduce {:when   #{(?f :syntax-form `(app/overdue ?t))}
                          :assert #{(?f :syntax-expansion* `(assert (?t :todo/overdue true)))}})",
                eval
            )?
        );
        let made = expanded(&concept, "(app/overdue todo:1)", eval).await??;
        let made: Vec<String> = made.forms.iter().map(ToString::to_string).collect();
        assert_eq!(made, ["(assert (todo:1 :todo/overdue true))"], "{eval:?}");
    }
    let (operator, _profile) = test_session_with_peer().await;
    let text = format!(
        "(concept :todo/overdue :the demo.todo/overdue :as boolean)
{concept}
(concept :demo-todo/late :the demo.todo/late :as {{:overdue any}})
(rule (deduce (?t :demo-todo/late {{:overdue ?o}})) (?t :todo/overdue ?o))
(app/overdue todo:1)"
    );
    let checked =
        dialog_notation::syntax_rules::check_written(&Analyzer::new()?, &text, &operator).await?;
    assert!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    assert_eq!(checked.origin().len(), 1);
    assert!(
        checked
            .steps()
            .iter()
            .any(|step| matches!(step, Step::Deduce(_))),
        "the other concept is compiled"
    );
    Ok(())
}

/// A `concept` is called by the relation it defines, so one that gives a
/// name of its own is refused with what to write.
#[dialog_common::test]
fn a_concept_about_syntax_gives_no_name() -> Result<()> {
    let text =
        "(rule (deduce (?f :syntax-warning* \"W\")) :name :app/w (?f :syntax-form `(a/b ?t)))";
    for eval in [Eval::Inverted, Eval::Engine] {
        let read = Rules::read_by(text, eval);
        assert!(
            matches!(&read, Err(Error::Refused(why)) if why.contains("is written `deduce`")),
            "{:?}",
            read.as_ref().map(|_| "read").map_err(ToString::to_string)
        );
    }
    Ok(())
}

/// A rule over data that holds a backtick is no rule about syntax: the
/// check of a text that has some gives it to the compiler, which says what
/// it says of it alone, and it is not passed over.
#[dialog_common::test]
async fn a_rule_over_data_that_holds_a_backtick_is_not_passed_over() -> Result<()> {
    let (operator, _profile) = test_session_with_peer().await;
    let data = "(concept :todo/form :the demo.todo/form :as any)
(concept :todo/done :the demo.todo/done :as any)
(rule (deduce (?t :todo/form* `(a ?d))) (?t :todo/done ?d))";
    let alone = check(&Analyzer::new()?, data);
    let rule = "(rule (deduce (?f :syntax-warning* \"W\")) (?f :syntax-form `(a/b ?t)))";
    let beside = dialog_notation::syntax_rules::check_written(
        &Analyzer::new()?,
        &format!("{data}\n{rule}"),
        &operator,
    )
    .await?;
    let refused = |checked: &dialog_notation::Checked| -> Vec<String> {
        checked
            .refusals()
            .map(|refusal| refusal.message.clone())
            .collect()
    };
    assert_eq!(refused(&beside), refused(&alone));
    assert_eq!(beside.steps().len(), alone.steps().len());
    assert!(!refused(&alone).is_empty() || !alone.steps().is_empty());
    Ok(())
}
