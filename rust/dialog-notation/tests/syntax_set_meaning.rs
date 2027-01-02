//! What a pattern with `...`, and a key of a map pattern, mean in a rule
//! about syntax, one case for each thing said of them, by both ways of
//! evaluating such a rule: the inversion and the engine alone. What the
//! same patterns mean in a rule over data is in `tests/set_pattern.rs`.

#![allow(deprecated)]

use anyhow::{Context, Result, bail};
use dialog_corpus::Entity;
use dialog_notation::syntax_rules::{Eval, Rules, check_written};
use dialog_notation::{Analyzer, CollectedError, Error, Syntax, read};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::SetPatternError;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// Both ways the driver evaluates rules.
const WAYS: [Eval; 2] = [Eval::Inverted, Eval::Engine];

/// A rule that expands `(app/in pattern)` to `(app/out template)`.
fn rule(pattern: &str, template: &str) -> String {
    format!(
        "(rule (deduce (?f :syntax-expansion* `(app/out {template})))\n  \
         (?f :syntax-form `(app/in {pattern})))"
    )
}

/// The trees `text` writes.
fn trees(text: &str) -> Result<Vec<Syntax>> {
    Ok(read(text)?
        .iter()
        .map(Syntax::try_from)
        .collect::<Result<_, _>>()?)
}

/// Check what `rules` make of `(app/in given)`, by both ways, for each
/// given: the form `(app/out …)`, or `None` where no rule takes it. Two
/// forms are the same where they are kept as one value, so a set is the
/// same in whatever order its members are written and a list is not.
async fn comes_to(rules: &str, cases: &[(&str, Option<&str>)]) -> Result<()> {
    comes_to_by(&WAYS, rules, cases).await
}

/// [`comes_to`] by each of `ways`.
async fn comes_to_by(ways: &[Eval], rules: &str, cases: &[(&str, Option<&str>)]) -> Result<()> {
    for eval in ways.iter().copied() {
        let read = Rules::read_by(rules, eval)
            .map_err(|error| anyhow::anyhow!("{rules} by {eval:?}: {error}"))?;
        let (operator, _profile) = test_session_with_peer().await;
        let mut forms = Vec::new();
        for (given, _) in cases {
            forms.extend(trees(&format!("(app/in {given})"))?);
        }
        let expanded = read.expand(&forms, &operator).await?;
        for ((given, expected), expanded) in cases.iter().zip(expanded) {
            let came = match expanded {
                Ok(expanded) => expanded.forms,
                Err(Error::Unknown(_) | Error::Lacking(..) | Error::Beyond(..)) => Vec::new(),
                Err(error) => bail!("{rules} by {eval:?}, {given}: {error}"),
            };
            let entities = |forms: &[Syntax]| -> Result<Vec<Entity>> {
                Ok(forms.iter().map(Syntax::entity).collect::<Result<_, _>>()?)
            };
            let expected = match expected {
                Some(expected) => trees(&format!("(app/out {expected})"))?,
                None => Vec::new(),
            };
            let shown: Vec<String> = came.iter().map(ToString::to_string).collect();
            assert_eq!(
                entities(&came)?,
                entities(&expected)?,
                "{rules} by {eval:?}: {given} came to {shown:?}"
            );
        }
    }
    Ok(())
}

/// Why `rules` are refused where they are read, the same by both ways.
fn refused(rules: &str) -> Result<Error> {
    let mut why = Vec::new();
    for eval in WAYS {
        match Rules::read_by(rules, eval) {
            Err(error) => why.push(error),
            Ok(_) => bail!("{rules} by {eval:?} is not refused"),
        }
    }
    assert_eq!(why[0].to_string(), why[1].to_string(), "{rules}");
    why.pop().context("an error")
}

/// A part of a set pattern without `...` is a member written out, a
/// word or a whole form.
#[dialog_common::test]
async fn a_part_without_dots_is_a_member_written_out() -> Result<()> {
    comes_to(
        &rule(
            "#{:stuff ... (foo ?foo) ... (bar ?bar)}",
            "#{... ?foo} #{... ?bar}",
        ),
        &[
            ("#{(foo 1) :stuff (bar 2) (foo 3)}", Some("#{3 1} #{2}")),
            ("#{:stuff}", Some("#{} #{}")),
            // The member written out is missing, or another is beside.
            ("#{(foo 1) (bar 2)}", None),
            ("#{:stuff (foo 1) 5}", None),
        ],
    )
    .await?;
    comes_to(
        &rule("#{(kind 1) ...}", ":taken"),
        &[
            ("#{(kind 1) (kind 2)}", Some(":taken")),
            ("#{(kind 2)}", None),
        ],
    )
    .await
}

/// A part without `...` that holds a variable or a blank is refused
/// where the rule is read, and told what to write.
#[dialog_common::test]
fn a_part_without_dots_that_holds_a_variable_is_refused() -> Result<()> {
    for pattern in ["#{?x}", "#{?x ...}", "#{(assert ?a) ...}", "#{(assert _)}"] {
        let why = refused(&rule(pattern, ":taken"))?;
        assert!(
            matches!(
                &why,
                Error::SetPattern(_, SetPatternError::VariablePart { .. })
            ),
            "{pattern}: {why:?}"
        );
        let said = why.to_string();
        assert!(said.contains("Write `... "), "{said}");
        assert!(said.contains("collection-member"), "{said}");
    }
    Ok(())
}

/// `... PATTERN` takes every member left that fits, none or more; a
/// member that fits two parts is the more specific one's, however the
/// parts are ordered; and `...` alone lets the others be.
#[dialog_common::test]
async fn a_part_with_dots_takes_every_member_that_fits() -> Result<()> {
    for pattern in [
        "#{... (assert ?a) ... (?op ?x)}",
        "#{... (?op ?x) ... (assert ?a)}",
    ] {
        comes_to(
            &rule(pattern, "#{... ?a} #{... ?x}"),
            &[
                ("#{(assert 1) (retract 2) (assert 3)}", Some("#{1 3} #{2}")),
                ("#{}", Some("#{} #{}")),
                ("#{(assert 1) 5}", None),
            ],
        )
        .await?;
    }
    comes_to(
        &rule("#{... (assert ?a) ...}", "#{... ?a}"),
        &[("#{(assert 1) 5 (retract 2)}", Some("#{1}"))],
    )
    .await
}

/// `... ?rest` holds what no part took as one set, an ordinary value: it
/// is written as it is, spread into a set, and read by a premise.
#[dialog_common::test]
async fn a_rest_of_a_set_is_one_set() -> Result<()> {
    let given = "#{:foo 1 :bar 2}";
    for template in ["?rest", "#{... ?rest}"] {
        comes_to(
            &rule("#{:foo :bar ... ?rest}", template),
            &[(given, Some("#{1 2}")), ("#{:foo :bar}", Some("#{}"))],
        )
        .await?;
    }
    comes_to(
        &rule("#{:foo :bar ... ?rest}", "#{:all ... ?rest [?rest]}"),
        &[(given, Some("#{:all 1 2 [#{1 2}]}"))],
    )
    .await
}

/// The rest of a set spread into a list or among the parts of a call is
/// in the set's own order, whatever order the set is written in: the
/// members are values, and the order is of what they are.
#[dialog_common::test]
async fn a_rest_of_a_set_spreads_in_the_sets_own_order() -> Result<()> {
    comes_to(
        &rule("#{... (assert ?a) ... ?rest}", "[... ?rest] ... ?rest"),
        &[
            ("#{3 (assert 0) 1 2}", Some("[1 2 3] 1 2 3")),
            ("#{2 1 3 (assert 0)}", Some("[1 2 3] 1 2 3")),
            ("#{(assert 0)}", Some("[]")),
        ],
    )
    .await
}

/// A row for each member is asked for by `collection-member` over the
/// rest, and the member is taken apart by an equality.
#[dialog_common::test]
async fn a_row_for_each_member_is_asked_for() -> Result<()> {
    comes_to(
        "(concept :t/asserted :the app.t/asserted :as any)
         (rule (deduce (?f :t/asserted* ?a))
           (?f :syntax-form `(app/in #{... ?effects}))
           (?effects collection-member ?effect)
           (?effect = `(assert ?a)))
         (rule (deduce (?f :syntax-expansion* `(app/out #{... ?all})))
           (?f :syntax-form `(app/in ?any))
           (?f :t/asserted* ?each) (?all = (distinct ?each)))",
        &[
            ("#{(assert 1) (retract 2) (assert 3)}", Some("#{1 3}")),
            ("#{(retract 2)}", Some("#{}")),
            ("#{}", Some("#{}")),
        ],
    )
    .await
}

/// The variables of one part stay paired: spread together, one item for
/// each member the part took, into a set.
#[dialog_common::test]
async fn the_variables_of_a_part_stay_paired() -> Result<()> {
    comes_to(
        &rule("#{... (?op ?x)}", "#{... [?x ?op]}"),
        &[(
            "#{(assert 1) (retract 2) (assert 3)}",
            Some("#{[1 assert] [2 retract] [3 assert]}"),
        )],
    )
    .await
}

/// What a part of a list took is in the list's order wherever it is
/// spread, and the rest of a list is one list.
#[dialog_common::test]
async fn what_a_part_of_a_list_took_keeps_its_order() -> Result<()> {
    comes_to(
        &rule("[... (assert ?a)]", "[... ?a] #{... ?a}"),
        &[("[(assert 3) (assert 1)]", Some("[3 1] #{1 3}"))],
    )
    .await?;
    comes_to(
        &rule("[?first ... ?rest]", "?rest [... ?rest ?first]"),
        &[("[3 2 1]", Some("[2 1] [2 1 3]"))],
    )
    .await
}

/// A variable a part collected is written under `...` in what the rule
/// concludes and nowhere else.
#[dialog_common::test]
fn a_collected_variable_is_used_only_under_dots() -> Result<()> {
    // By a premise.
    for premise in [
        "(?a collection-member ?m)",
        "(?a = [?first ... _])",
        "(unless (?a = 1))",
    ] {
        let why = refused(&format!(
            "(rule (deduce (?f :syntax-expansion* `(app/out #{{... ?a}})))\n  \
             (?f :syntax-form `(app/in #{{... (assert ?a)}}))\n  {premise})"
        ))?;
        assert!(
            matches!(
                &why,
                Error::Collected(CollectedError::Premise { name, .. }) if &**name == "a"
            ),
            "{premise}: {why:?}"
        );
    }
    // By another part of the pattern.
    let why = refused(&rule("#{... (assert ?a) ... (retract ?a)}", "#{... ?a}"))?;
    assert!(
        matches!(&why, Error::Collected(CollectedError::Premise { .. })),
        "{why:?}"
    );
    // Bare in what it concludes, of a set and of a list.
    for pattern in ["#{... (assert ?a)}", "[... (assert ?a)]"] {
        for template in ["?a", "[?a]", "#{?a}"] {
            let why = refused(&rule(pattern, template))?;
            assert!(
                matches!(
                    &why,
                    Error::Collected(CollectedError::Bare { name, .. }) if &**name == "a"
                ),
                "{pattern} {template}: {why:?}"
            );
        }
    }
    // In an order a set does not have.
    for template in ["[... ?a]", "... ?a", "[... (seen ?a)]"] {
        let why = refused(&rule("#{... (assert ?a)}", template))?;
        assert!(
            matches!(
                &why,
                Error::Collected(CollectedError::Ordered { name, .. }) if &**name == "a"
            ),
            "{template}: {why:?}"
        );
    }
    // Beside what another part took.
    let why = refused(&rule(
        "#{... (assert ?a) ... (retract ?r)}",
        "#{... [?a ?r]}",
    ))?;
    assert!(
        matches!(&why, Error::Collected(CollectedError::TwoParts { .. })),
        "{why:?}"
    );
    Ok(())
}

/// No spelling reads which member of a set is first: a list pattern does
/// not apply to the rest of a set, and does to the rest of a list.
#[dialog_common::test]
async fn a_list_pattern_does_not_apply_to_a_set() -> Result<()> {
    let first = |pattern: &str| {
        format!(
            "(rule (deduce (?f :syntax-expansion* `(app/out ?first)))\n  \
             (?f :syntax-form `(app/in {pattern}))\n  (?rest = [?first ... _]))"
        )
    };
    // The engine alone does not read the rest of a set as one value in a
    // premise yet, and says so (`design/macros/engine-gaps.md`, 16).
    let of_a_set = first("#{... ?rest}");
    comes_to_by(
        &[Eval::Inverted],
        &of_a_set,
        &[("#{1 2}", None), ("#{1}", None)],
    )
    .await?;
    let why = Rules::read_by(&of_a_set, Eval::Engine).map(|_| ());
    assert!(
        matches!(&why, Err(Error::Refused(why)) if why.contains("not yet supported on the engine")),
        "{why:?}"
    );
    comes_to(&first("[... ?rest]"), &[("[2 1]", Some("2"))]).await
}

/// A key written in a map pattern has to be there, whatever the pattern
/// under it; one that may be left out is written `(option …)`, and what
/// it would have taken is then nothing: an empty set, and nothing under
/// `...`.
#[dialog_common::test]
async fn a_key_may_be_left_out_where_the_pattern_says_so() -> Result<()> {
    for (required, template, held, taken) in [
        ("?x", ":taken", "5", ":taken"),
        ("#{... ?w}", "#{... ?w}", "#{1 2}", "#{1 2}"),
        ("#{... (assert ?a)}", "#{... ?a}", "#{(assert 1)}", "#{1}"),
        (
            "#{... (assert ?a) ... (retract ?r)}",
            "#{... ?a} #{... ?r}",
            "#{(assert 1) (retract 2)}",
            "#{1} #{2}",
        ),
    ] {
        let given = format!("{{:k {held} :b 1}}");
        comes_to(
            &rule(&format!("{{:k {required} ... _}}"), template),
            &[(&given, Some(taken)), ("{:b 1}", None)],
        )
        .await?;
        let nothing = match template {
            ":taken" => taken,
            "#{... ?a} #{... ?r}" => "#{} #{}",
            _ => "#{}",
        };
        comes_to(
            &rule(&format!("{{:k (option {required}) ... _}}"), template),
            &[(&given, Some(taken)), ("{:b 1}", Some(nothing))],
        )
        .await?;
    }
    // The same inside a form inside the form.
    comes_to(
        &rule("(inner {:k #{... ?w} ... _})", "#{... ?w}"),
        &[
            ("(inner {:k #{1}})", Some("#{1}")),
            ("(inner {:b 1})", None),
        ],
    )
    .await?;
    // A key that is there has to fit.
    comes_to(
        &rule("{:k (option #{... (assert ?a)}) ... _}", "#{... ?a}"),
        &[("{:k #{5}}", None), ("{:k 5}", None)],
    )
    .await
}

/// Two open parts that ask for different keys are apart where the maps
/// are closed, so each member is in one of them.
#[dialog_common::test]
async fn parts_that_require_different_keys_are_apart() -> Result<()> {
    comes_to(
        &rule("#{... {:a ?x} ... {:b ?y}}", "#{... ?x} #{... ?y}"),
        &[
            ("#{{:a 1} {:b 2} {:a 3}}", Some("#{1 3} #{2}")),
            ("#{{:a 1 :b 2}}", None),
        ],
    )
    .await
}

/// A part names no variable under a key its members may leave out, a
/// set's part or a list's: a member without the key would give nothing
/// to line up. A blank there lets the key be.
#[dialog_common::test]
async fn a_part_names_no_variable_a_member_may_leave_out() -> Result<()> {
    for (pattern, template) in [
        ("#{... {:a ?x :b (option ?y)}}", "#{... ?x}"),
        ("[... {:a ?x :b (option ?y)}]", "[... ?x]"),
        ("#{... (item {:a ?x :b (option ?y)})}", "#{... ?x}"),
    ] {
        let why = refused(&rule(pattern, template))?;
        assert!(
            matches!(
                &why,
                Error::Collected(CollectedError::Unaligned { name, .. }) if &**name == "y"
            ),
            "{pattern}: {why:?}"
        );
    }
    // The engine alone reads no key a member may leave out yet, and says
    // so (`design/macros/engine-gaps.md`).
    let blank = rule("#{... {:a ?x :b (option _)}}", "#{... ?x}");
    comes_to_by(
        &[Eval::Inverted],
        &blank,
        &[
            ("#{{:a 1 :b 2} {:a 3}}", Some("#{1 3}")),
            ("#{{:b 2}}", None),
        ],
    )
    .await?;
    let why = Rules::read_by(&blank, Eval::Engine).map(|_| ());
    assert!(
        matches!(&why, Err(Error::Refused(why)) if why.contains("not yet supported on the engine")),
        "{why:?}"
    );
    Ok(())
}

/// A variable under `(option …)` is one form or nothing. A conclusion
/// that writes one nothing else binds, where no key can be left out, is
/// refused; a premise that reads it
/// does not hold where it is nothing; and nothing is no form, so the
/// variable written in another place does not fit there. A premise under
/// `unless` that reads it does not hold either, so the `unless` does.
#[dialog_common::test]
async fn a_variable_a_form_may_leave_out_is_one_form_or_nothing() -> Result<()> {
    let premised = |premise: &str, template: &str| {
        format!(
            "(rule (deduce (?f :syntax-expansion* `(app/out {template})))\n  \
             (?f :syntax-form `(app/in {{:a (option ?x) ... _}}))\n  {premise})"
        )
    };
    for rules in [
        rule("{:a (option ?x) ... _}", "?x"),
        rule("{:a (option (seen ?x)) ... _}", "[?x]"),
        premised("(unless (?x = `1))", "?x"),
    ] {
        let why = refused(&rules)?;
        assert!(
            matches!(
                &why,
                Error::Collected(CollectedError::NothingLeftOut { name, .. }) if &**name == "x"
            ),
            "{rules}: {why:?}"
        );
    }
    for template in [":taken", "?x"] {
        let one = template.replace("?x", "1");
        comes_to(
            &premised("(?x = `1)", template),
            &[("{:a 1}", Some(&one)), ("{:a 2}", None), ("{:b 1}", None)],
        )
        .await?;
    }
    comes_to(
        "(concept :app/skips :the app.form/skips :as any)\n\
         (rule (deduce (?f :app/skips* ?s)) (?f :syntax-form `(app/in {:skip ?s ... _})))\n\
         (rule (deduce (?f :syntax-expansion* `(app/out :taken)))\n  \
         (?f :syntax-form `(app/in {:a (option ?x) ... _}))\n  \
         (unless (?f :app/skips* ?x)))",
        &[
            ("{:a 1 :skip 1}", None),
            ("{:a 1 :skip 2}", Some(":taken")),
            ("{:skip 2}", Some(":taken")),
            ("{:a 1}", Some(":taken")),
            ("{:b 1}", Some(":taken")),
        ],
    )
    .await?;
    comes_to(
        &rule("{:a (option ?x) :b ?x}", "?x"),
        &[
            ("{:a 1 :b 1}", Some("1")),
            ("{:a 2 :b 1}", None),
            ("{:b 1}", None),
        ],
    )
    .await?;
    comes_to(
        &rule("{:a (option ?x) :b (option ?x) ... _}", ":taken"),
        &[
            ("{:a 1 :b 1}", Some(":taken")),
            ("{:a 1 :b 2}", None),
            ("{:a 1}", None),
            ("{:b 1}", None),
            ("{:c 1}", Some(":taken")),
        ],
    )
    .await
}

/// The last part of a call or of a list, written `(option …)`, may be left
/// out as a key may, at any depth: a form ends before it, or gives it, and
/// one part more fits no such pattern.
#[dialog_common::test]
async fn a_last_part_may_be_left_out() -> Result<()> {
    let log = "(app/log ?a {:b (option ?b)})";
    let (with, without) = (Some("(app/log 1 {:b 2})"), Some("(app/log 1 {})"));
    for (pattern, two, one, three) in [
        ("?a (option ?b)", "1 2", "1", "1 2 3"),
        ("[?a (option ?b)]", "[1 2]", "[1]", "[1 2 3]"),
        ("(n ?a (option ?b))", "(n 1 2)", "(n 1)", "(n 1 2 3)"),
        (
            "[:x [?a (option ?b)]]",
            "[:x [1 2]]",
            "[:x [1]]",
            "[:x [1 2 3]]",
        ),
        (
            "{:k [?a (option ?b)]}",
            "{:k [1 2]}",
            "{:k [1]}",
            "{:k [1 2 3]}",
        ),
        (
            "{:a ?a :b (option ?b)}",
            "{:a 1 :b 2}",
            "{:a 1}",
            "{:a 1 :b 2 :c 3}",
        ),
    ] {
        comes_to(
            &rule(pattern, log),
            &[(two, with), (one, without), (three, None)],
        )
        .await?;
    }
    // A part that is a pattern itself is there and fits, or is not there.
    for (pattern, template, cases) in [
        (
            "?a (option [?b ?c])",
            "?a",
            vec![("1 [2 3]", Some("1")), ("1", Some("1")), ("1 2", None)],
        ),
        (
            "?a (option [... ?b])",
            "?a [... ?b]",
            vec![
                ("1 [2 3]", Some("1 [2 3]")),
                ("1", Some("1 []")),
                ("1 2", None),
            ],
        ),
        (
            "[?a (option #{... ?b})]",
            "?a #{... ?b}",
            vec![
                ("[1 #{2 3}]", Some("1 #{2 3}")),
                ("[1]", Some("1 #{}")),
                ("[1 2]", None),
            ],
        ),
        (
            "?a (option :up)",
            "?a",
            vec![("1 :up", Some("1")), ("1", Some("1")), ("1 :down", None)],
        ),
        (
            "(option _)",
            ":taken",
            vec![("1", Some(":taken")), ("", Some(":taken")), ("1 2", None)],
        ),
        (
            "[(option _)]",
            ":taken",
            vec![
                ("[1]", Some(":taken")),
                ("[]", Some(":taken")),
                ("[1 2]", None),
            ],
        ),
        // One the pattern names again is there.
        (
            "?a (option ?a)",
            "?a",
            vec![("1 1", Some("1")), ("1", None), ("1 2", None)],
        ),
    ] {
        comes_to(&rule(pattern, template), &cases).await?;
    }
    // One a premise reads is there, and one read under `unless` may be not.
    let premised = |premise: &str| {
        format!(
            "(rule (deduce (?f :syntax-expansion* `(app/out ?a)))\n  \
             (?f :syntax-form `(app/in ?a (option ?b)))\n  {premise})"
        )
    };
    comes_to(
        &premised("(?b = `2)"),
        &[("1 2", Some("1")), ("1 3", None), ("1", None)],
    )
    .await?;
    comes_to(
        &premised("(unless (?b = `2))"),
        &[("1 2", None), ("1 3", Some("1")), ("1", Some("1"))],
    )
    .await?;
    comes_to(
        "(rule (deduce (?f :syntax-expansion* `(app/out ... ?all)))\n  \
         (?f :syntax-form `(app/in ... ?all))\n  \
         (unless (?f :syntax-form `(app/in _ (option _)))))",
        &[("1", None), ("1 2", None), ("1 2 3", Some("1 2 3"))],
    )
    .await
}

/// What a last part gave is written by the mark alone, where a key can be
/// left out for it, as what a key gave is.
#[dialog_common::test]
fn a_last_part_that_may_be_nothing_is_marked_so() -> Result<()> {
    for pattern in ["?a (option ?b)", "[?a (option ?b)]"] {
        for template in ["?a ?b", "?a (option ?b)", "[?a (option ?b)]"] {
            let why = refused(&rule(pattern, template))?;
            assert!(
                matches!(
                    &why,
                    Error::Collected(CollectedError::NothingLeftOut { name, .. })
                        if &**name == "b"
                ),
                "{pattern}: {why:?}"
            );
        }
        let why = refused(&rule(pattern, "{:a ?a :b ?b}"))?;
        assert!(
            matches!(
                &why,
                Error::Collected(CollectedError::MayBeNothing { name, .. }) if &**name == "b"
            ),
            "{pattern}: {why:?}"
        );
    }
    Ok(())
}

/// The mark on any other part is refused where the rule is written: what
/// stands behind a part left out would move into its place, `...` takes what
/// it would leave, and a set has no last part.
#[dialog_common::test]
fn a_mark_on_a_part_that_is_not_the_last_is_refused() -> Result<()> {
    for (pattern, marked) in [
        ("(option ?a) ?b", "(option ?a)"),
        ("?a (option ?b) (option ?c)", "(option ?b)"),
        ("?a (option ?b) {:k ?k}", "(option ?b)"),
        ("(option ?a) ... ?b", "(option ?a)"),
        ("... ?a (option ?b)", "(option ?b)"),
        ("... (option ?a)", "(option ?a)"),
        ("[(option ?a) ?b]", "(option ?a)"),
        ("{:k [... ?a (option ?b)]}", "(option ?b)"),
        ("#{... (option ?a)}", "(option ?a)"),
        ("(option (option ?a))", "(option ?a)"),
    ] {
        let why = refused(&rule(pattern, ":taken"))?;
        assert!(
            matches!(
                &why,
                Error::Collected(CollectedError::NotLast { option, .. }) if &**option == marked
            ),
            "{pattern}: {why:?}"
        );
        // It says how such a form itself is matched.
        assert!(why.to_string().contains(&format!("'{marked}")), "{why}");
    }
    Ok(())
}

/// `'(option ?x)` in a pattern is the form `(option …)`, wherever it stands.
#[dialog_common::test]
async fn a_quoted_mark_is_the_form() -> Result<()> {
    for (pattern, given, other) in [
        ("'(option ?x)", "(option 1)", "1"),
        ("'(option ?x) :b", "(option 1) :b", ":b"),
        ("['(option ?x)]", "[(option 1)]", "[]"),
        ("{:a '(option ?x)}", "{:a (option 1)}", "{}"),
        ("... '(option ?x)", "(option 1)", "1"),
    ] {
        let template = match pattern.starts_with("...") {
            true => "... ?x",
            false => "?x",
        };
        comes_to(
            &rule(pattern, template),
            &[(given, Some("1")), (other, None)],
        )
        .await?;
    }
    comes_to(
        &rule("[1 '(option 2)]", ":taken"),
        &[
            ("[1 (option 2)]", Some(":taken")),
            ("[1 2]", None),
            ("[1]", None),
        ],
    )
    .await
}

/// A rule that expands a person, whose nick a form may leave out, to
/// `template`.
fn person(template: &str) -> String {
    format!(
        "(rule (deduce (?f :syntax-expansion* `{template}))\n  \
         (?f :syntax-form `(app/person {{:who ?p :name ?name :nick (option ?nick)}})))"
    )
}

/// A key a rule asserts by `(option ?nick)` holds the nick where the form
/// gives one and is left out where it gives none: a relation of a fact, a
/// fact of a set, a member of a record and a conclusion of a rule.
#[dialog_common::test]
async fn a_marked_key_is_left_out_where_the_form_gives_nothing() -> Result<()> {
    for (template, with, without) in [
        (
            "(assert (?p :app/name ?name :app/nick (option ?nick)))",
            "(assert #{(person:ada :app/name \"Ada\") (person:ada :app/nick \"A\")})",
            "(assert #{(person:ada :app/name \"Ada\")})",
        ),
        (
            "(assert #{(?p :app/name ?name) (?p :app/nick (option ?nick) :in :session)})",
            "(assert #{(person:ada :app/name \"Ada\") (person:ada :app/nick \"A\" :in :session)})",
            "(assert #{(person:ada :app/name \"Ada\")})",
        ),
        (
            "(assert (?p :app/card {:name ?name :nick (option ?nick)}))",
            "(assert (person:ada :app/card {:name \"Ada\" :nick \"A\"}))",
            "(assert (person:ada :app/card {:name \"Ada\"}))",
        ),
        (
            "(induce {:when #{(?p :app/name _)} \
             :assert #{(?p :app/name ?name) (?p :app/nick (option ?nick))}})",
            "(induce {:when #{(person:ada :app/name _)} \
             :assert #{(person:ada :app/name \"Ada\") (person:ada :app/nick \"A\")}})",
            "(induce {:when #{(person:ada :app/name _)} \
             :assert #{(person:ada :app/name \"Ada\")}})",
        ),
    ] {
        let rules = person(template);
        for eval in WAYS {
            let read = Rules::read_by(&rules, eval)?;
            let (operator, _profile) = test_session_with_peer().await;
            let forms = trees(
                "(app/person {:who person:ada :name \"Ada\" :nick \"A\"})\n\
                 (app/person {:who person:ada :name \"Ada\"})",
            )?;
            let expanded = read.expand(&forms, &operator).await?;
            for (came, expected) in expanded.into_iter().zip([with, without]) {
                let said = |forms: &[Syntax]| -> Result<Vec<Entity>> {
                    Ok(forms.iter().map(Syntax::entity).collect::<Result<_, _>>()?)
                };
                let came = came?.forms;
                assert_eq!(
                    said(&came)?,
                    said(&trees(expected)?)?,
                    "{template} by {eval:?} came to {came:?}, not {expected}"
                );
            }
        }
    }
    Ok(())
}

/// A key asserted by a plain `?nick` that a form may leave out is refused,
/// naming the key and the mark to write.
#[dialog_common::test]
fn a_key_that_may_be_nothing_is_marked_so() -> Result<()> {
    for (template, key) in [
        ("(assert (?p :app/name ?name :app/nick ?nick))", "app/nick"),
        ("(assert (?p :app/card {:name ?name :nick ?nick}))", "nick"),
    ] {
        let why = refused(&person(template))?;
        assert!(
            matches!(
                &why,
                Error::Collected(CollectedError::MayBeNothing { name, key: said, .. })
                    if &**name == "nick" && &**said == key
            ),
            "{template}: {why:?}"
        );
        let write = format!("Write `:{key} (option ?nick)`");
        assert!(why.to_string().contains(&write), "{why}");
    }
    Ok(())
}

/// The mark stands only as the value of a key, in what is asserted or in
/// the named parts of an author's form: a part of a form with no key, a member of a list, what a premise reads and what is taken
/// back have no key that can be left out.
#[dialog_common::test]
fn a_mark_with_no_key_to_leave_out_is_refused() -> Result<()> {
    for template in [
        "(app/greet ?p (option ?nick))",
        "(app/greet {:who (?p :app/nick (option ?nick))})",
        "(query (deduce (?p :app/shown {:nick (option ?nick)})) (?p :app/name _))",
        "(assert (?p :app/name ?name :app/nicks [(option ?nick)]))",
        "(rule (deduce (?p :app/name ?name)) (option ?nick))",
        "(retract (?p :app/name ?name :app/nick (option ?nick)))",
        "(induce {:when #{(?p :app/nick (option ?nick))} :assert #{(?p :app/name ?name)}})",
    ] {
        let why = refused(&person(template))?;
        assert!(
            matches!(
                &why,
                Error::Collected(CollectedError::NothingLeftOut { name, .. })
                    if &**name == "nick"
            ),
            "{template}: {why:?}"
        );
    }
    Ok(())
}

/// A macro hands what it may not have been given on to another by the same
/// mark: the key is left out where there is nothing. Where the other needs
/// the key, no rule of it fits, and the use is refused.
#[dialog_common::test]
async fn what_may_be_missing_is_handed_on_to_another_form() -> Result<()> {
    comes_to(
        &rule("{:a ?x :b (option ?y)}", "(app/log ?x {:note (option ?y)})"),
        &[
            ("{:a 1 :b 2}", Some("(app/log 1 {:note 2})")),
            ("{:a 1}", Some("(app/log 1 {})")),
        ],
    )
    .await?;
    comes_to(
        &rule(
            "{:a ?x :b (option ?y)}",
            "(app/log {:of ?x :note (option ?y)})",
        ),
        &[
            ("{:a 1 :b 2}", Some("(app/log {:of 1 :note 2})")),
            ("{:a 1}", Some("(app/log {:of 1})")),
        ],
    )
    .await?;
    let claims = "(concept :app/name :the demo.app/name :as text)\n\
                  (concept :app/note :the demo.app/note :as (option text))\n";
    let hand = "(rule (deduce (?f :syntax-expansion* `(app/log ?p {:name ?n :note (option ?note)})))\n  \
                  (?f :syntax-form `(app/person ?p {:name ?n :note (option ?note)})))\n";
    let takes = |note: &str, writes: &str| {
        format!(
            "(rule (deduce (?f :syntax-expansion* `(assert (?p :app/name ?n :app/note {writes}))))\n  \
               (?f :syntax-form `(app/log ?p {{:name ?n :note {note}}})))\n"
        )
    };
    let with = "(app/person person:ada {:name \"Ada\" :note \"first\"})";
    let without = "(app/person person:bob {:name \"Bob\"})";
    let optional = takes("(option ?note)", "(option ?note)");
    let (refused, analyzed) =
        checked(&format!("{claims}{hand}{optional}{with}\n{without}")).await?;
    assert!(refused.is_empty(), "{refused:?}");
    let said = analyzed.join("\n");
    assert_eq!(said.matches(":the :demo.app/note").count(), 1, "{said}");
    assert!(said.contains(":of person:ada :is \"first\""), "{said}");
    assert!(said.contains(":of person:bob :is \"Bob\""), "{said}");
    let needed = takes("?note", "?note");
    let (refused, _) = checked(&format!("{claims}{hand}{needed}{with}")).await?;
    assert!(refused.is_empty(), "{refused:?}");
    let (refused, _) = checked(&format!("{claims}{hand}{needed}{without}")).await?;
    assert!(
        matches!(
            refused.as_slice(),
            [Error::Lacking(form, keys)] if form.contains("app/log") && keys == "`:note`"
        ),
        "{refused:?}"
    );
    // Through a third, which hands it on again.
    let again = "(rule (deduce (?f :syntax-expansion* `(app/person ?p {:name ?n :note (option ?note)})))\n  \
                   (?f :syntax-form `(app/member ?p {:name ?n :note (option ?note)})))\n";
    let uses = format!("{with}\n{without}").replace("app/person", "app/member");
    let (refused, analyzed) = checked(&format!("{claims}{again}{hand}{optional}{uses}")).await?;
    assert!(refused.is_empty(), "{refused:?}");
    let said = analyzed.join("\n");
    assert_eq!(said.matches(":the :demo.app/note").count(), 1, "{said}");
    Ok(())
}

/// A rule that may leave out all it asserts is refused: a form would come
/// to an assertion of nothing.
#[dialog_common::test]
fn an_assertion_that_may_be_of_nothing_is_refused() -> Result<()> {
    for template in [
        "(assert (?p :app/nick (option ?nick)))",
        "(assert #{(?p :app/nick (option ?nick)) (?p :app/alias (option ?nick))})",
        "(induce {:when #{(?p :app/name ?name)} :assert #{(?p :app/nick (option ?nick))}})",
    ] {
        let why = refused(&person(template))?;
        assert!(
            matches!(
                &why,
                Error::Collected(CollectedError::NothingAsserted { .. })
            ),
            "{template}: {why:?}"
        );
    }
    Ok(())
}

/// `(option ?x)` of any other variable is not the mark: one the pattern
/// always binds, and one that is the expansion's own, stand as written.
#[dialog_common::test]
async fn an_option_of_a_variable_that_is_always_there_is_as_written() -> Result<()> {
    comes_to(
        &rule("{:a ?x :b (option ?y)}", "{:when (option ?x)}"),
        &[
            ("{:a 1 :b 2}", Some("{:when (option 1)}")),
            ("{:a 1}", Some("{:when (option 1)}")),
        ],
    )
    .await?;
    let (operator, _profile) = test_session_with_peer().await;
    let own = "(rule (deduce (?f :syntax-expansion* `(app/out (?p :app/nick (option ?n)) ?n)))\n  \
               (?f :syntax-form `(app/in ?p)))";
    for eval in WAYS {
        let read = Rules::read_by(own, eval)?;
        let expanded = read
            .expand(&trees("(app/in person:ada)")?, &operator)
            .await?;
        let [Ok(came)] = expanded.as_slice() else {
            bail!("{eval:?}: {expanded:?}");
        };
        let shown = came.forms[0].to_string();
        assert!(shown.contains("(option ?n"), "{eval:?}: {shown}");
    }
    Ok(())
}

/// What is refused of `text`, and what it says where nothing is.
async fn checked(text: &str) -> Result<(Vec<Error>, Vec<String>)> {
    let (operator, _profile) = test_session_with_peer().await;
    let checked = check_written(&Analyzer::new()?, text, &operator).await?;
    let refused = checked.refusals().filter_map(|said| said.refusal.clone());
    let analyzed = checked.analyzed().iter().map(ToString::to_string);
    Ok((refused.collect(), analyzed.collect()))
}

/// A claim says that a subject may have no value by `(option …)` around its
/// type, as one says it of a member of a record. A rule may leave out what
/// is claimed so, and not what is claimed to be always there.
#[dialog_common::test]
async fn a_key_is_left_out_only_where_its_claim_is_optional() -> Result<()> {
    let name = "(concept :app/name :the demo.app/name :as text)";
    let forms = "(app/person {:who person:ada :name \"Ada\"})\n\
                 (app/person {:who person:bob :name \"Bob\" :nick \"B\"})";
    let fact = person("(assert (?p :app/name ?name :app/nick (option ?nick)))");
    let record = person("(assert (?p :app/card {:name ?name :nick (option ?nick)}))");
    for (rules, optional, required, key) in [
        (
            &fact,
            "(concept :app/nick :the demo.app/nick :as (option text))",
            "(concept :app/nick :the demo.app/nick :as text)",
            "app/nick",
        ),
        (
            &record,
            "(concept :app/card :the demo.app/card :as {:name text :nick (option text)})",
            "(concept :app/card :the demo.app/card :as {:name text :nick text})",
            "nick",
        ),
    ] {
        let (refused, analyzed) = checked(&format!("{name}\n{optional}\n{rules}\n{forms}")).await?;
        assert!(refused.is_empty(), "{optional}: {refused:?}");
        let [ada, bob] = analyzed.as_slice() else {
            bail!("{optional}: {analyzed:?}");
        };
        assert!(!ada.contains("nick"), "{ada}");
        assert!(bob.contains("nick") && bob.contains("\"B\""), "{bob}");

        let (refused, analyzed) = checked(&format!("{name}\n{required}\n{rules}\n{forms}")).await?;
        assert!(
            matches!(
                refused.as_slice(),
                [Error::Collected(CollectedError::Required { name, key: said, .. })]
                    if &**name == "nick" && &**said == key
            ),
            "{required}: {refused:?}"
        );
        assert!(analyzed.is_empty(), "{required}: {analyzed:?}");
    }
    Ok(())
}

/// `(option …)` stands around the whole type a claim gives, once, and what
/// reads the relation is typed as one claimed without it.
#[dialog_common::test]
async fn a_claim_of_an_optional_type_is_typed_as_one_of_the_type() -> Result<()> {
    let text = |kind: &str, term: &str| {
        format!(
            "(concept :app/name :the demo.app/name :as text)\n\
             (concept :app/nick :the demo.app/nick :as {kind})\n\
             (?p :app/name ?m :app/nick {term})"
        )
    };
    for term in ["(option ?n)", "\"A\""] {
        let (refused, optional) = checked(&text("(option text)", term)).await?;
        let (_, required) = checked(&text("text", term)).await?;
        assert!(refused.is_empty(), "{term}: {refused:?}");
        assert!(!optional.is_empty(), "{term} is read");
        assert_eq!(optional, required, "{term}");
    }
    for kind in ["(option (option text))", "{text (option text)}"] {
        let (refused, _) = checked(&text(kind, "(option ?n)")).await?;
        assert!(
            matches!(
                refused.first(),
                Some(Error::Refused(_) | Error::Unsupported(_))
            ),
            "{kind}: {refused:?}"
        );
    }
    // A value of another type is refused of either.
    let (refused, _) = checked(&text("(option text)", "1")).await?;
    let (required, _) = checked(&text("text", "1")).await?;
    assert_eq!(refused.len(), required.len());
    assert!(!refused.is_empty());
    Ok(())
}

/// What a rule about syntax expands to reads an optional claim as what is
/// written by hand does: a plain variable is refused at the form, and one
/// marked in the template comes through marked.
#[dialog_common::test]
async fn an_expansion_reads_an_optional_claim_by_its_mark() -> Result<()> {
    let text = |premises: &str| {
        format!(
            "(concept :app/name :the demo.app/name :as text)\n\
             (concept :app/nick :the demo.app/nick :as (option text))\n\
             (concept :app/card :the demo.app/card :as {{:name text :nick (option text)}})\n\
             (concept :app/shown :the demo.app/shown :as text)\n\
             (rule (deduce (?f :syntax-expansion* `(rule (deduce (?p :app/shown ?n)) {premises})))\n  \
             (?f :syntax-form `(app/show ?p ?n)))\n\
             (app/show ?who ?nick)"
        )
    };
    for plain in [
        "(?p :app/name _) (?p :app/nick ?n)",
        "(?p :app/card {:nick ?n})",
    ] {
        let (refused, analyzed) = checked(&text(plain)).await?;
        assert!(
            matches!(refused.as_slice(), [Error::ReadUnmarked(_)]),
            "{plain}: {refused:?}"
        );
        assert!(analyzed.is_empty(), "{plain}: {analyzed:?}");
    }
    let (refused, _) = checked(&text("(?p :app/nick (option ?n)) (text ?n)")).await?;
    assert!(
        matches!(refused.as_slice(), [Error::OnlyOptional(..)]),
        "{refused:?}"
    );
    for marked in [
        "(?p :app/name _) (?p :app/nick (option ?n)) (text ?n)",
        "(?p :app/card {:nick (option ?n)}) (text ?n)",
    ] {
        let (refused, analyzed) = checked(&text(marked)).await?;
        assert!(refused.is_empty(), "{marked}: {refused:?}");
        assert_eq!(analyzed.len(), 1, "{marked}: {analyzed:?}");
    }
    Ok(())
}

/// A mark says that the key may be missing whatever the form gives: into a
/// claim that says it is always there it is refused of a variable the form
/// always gives too, and into one that says it may be it is what was given.
/// A relation of many values may have none.
#[dialog_common::test]
async fn a_mark_fits_a_claim_by_what_the_claim_says() -> Result<()> {
    let text = |kind: &str, fact: &str| {
        format!(
            "(concept :app/name :the demo.app/name :as (option text))\n\
             (concept :app/full :the demo.app/full :as text)\n\
             (concept :app/tag :the demo.app/tag :as text)\n\
             (concept :app/card :the demo.app/card :as {{:name {kind} :nick (option text)}})\n\
             (rule (deduce (?f :syntax-expansion* `(assert {fact})))\n  \
             (?f :syntax-form `(app/person {{:who ?p :name ?name :nick (option ?nick)}})))\n\
             (app/person {{:who person:ada :name \"Ada\"}})"
        )
    };
    for (kind, fact) in [
        ("text", "(?p :app/full (option ?name))"),
        ("text", "(?p :app/card {:name (option ?name)})"),
    ] {
        let (refused, analyzed) = checked(&text(kind, fact)).await?;
        assert!(
            matches!(
                refused.as_slice(),
                [Error::Collected(CollectedError::Required { name, .. })] if &**name == "name"
            ),
            "{fact}: {refused:?}"
        );
        assert!(analyzed.is_empty(), "{fact}: {analyzed:?}");
    }
    for (fact, plain) in [
        ("(?p :app/name (option ?name))", "(?p :app/name ?name)"),
        (
            "(?p :app/card {:name (option ?name)})",
            "(?p :app/card {:name ?name})",
        ),
        (
            "(?p :app/name ?name :app/tag* (option ?nick))",
            "(?p :app/name ?name)",
        ),
    ] {
        let (refused, marked) = checked(&text("(option text)", fact)).await?;
        assert!(refused.is_empty(), "{fact}: {refused:?}");
        let (_, expected) = checked(&text("(option text)", plain)).await?;
        assert!(!expected.is_empty(), "{plain}");
        assert_eq!(marked, expected, "{fact}");
    }
    Ok(())
}

/// Of a set of assertions, one of only what may be missing is left out
/// beside another, and refused where it is all there is.
#[dialog_common::test]
async fn an_assertion_is_left_out_beside_another() -> Result<()> {
    let pattern = "{:who ?p :name ?name :nick (option ?nick)}";
    let name = "(assert (?p :app/name ?name))";
    let nick = "(assert (?p :app/nick (option ?nick)))";
    comes_to(
        &rule(pattern, &format!("#{{{name} {nick}}}")),
        &[
            (
                "{:who person:ada :name \"Ada\"}",
                Some("#{(assert (person:ada :app/name \"Ada\"))}"),
            ),
            (
                "{:who person:bob :name \"Bob\" :nick \"B\"}",
                Some(
                    "#{(assert (person:bob :app/name \"Bob\")) (assert (person:bob :app/nick \"B\"))}",
                ),
            ),
        ],
    )
    .await?;
    for template in [nick.to_string(), format!("#{{{nick}}}")] {
        let why = refused(&rule(pattern, &template))?;
        assert!(
            matches!(
                &why,
                Error::Collected(CollectedError::NothingAsserted { .. })
            ),
            "{template}: {why:?}"
        );
    }
    Ok(())
}

/// A form that holds the list `(option x)` under a key is matched by
/// writing it quoted: unquoted it is the mark.
#[dialog_common::test]
async fn a_quoted_option_under_a_key_is_the_list() -> Result<()> {
    comes_to(
        &rule("{:a '(option x) ... _}", ":taken"),
        &[
            ("{:a (option x)}", Some(":taken")),
            ("{:a x}", None),
            ("{:b 1}", None),
        ],
    )
    .await?;
    comes_to(
        &rule("(inner {:a '(option ?x) ... _})", "?x"),
        &[
            ("(inner {:a (option 5)})", Some("5")),
            ("(inner {:a 5})", None),
        ],
    )
    .await
}

/// A member of a set is taken apart by any pattern, one with `...` of its
/// own among them.
#[dialog_common::test]
async fn a_member_read_by_a_premise_is_taken_apart_with_dots() -> Result<()> {
    for (pattern, template, given, expected) in [
        ("(assert ... ?a)", "[... ?a]", "#{(assert 1 2)}", "[1 2]"),
        ("[... ?a]", "[... ?a]", "#{[2 1]}", "[2 1]"),
        (
            "(assert #{... (x ?a)})",
            "#{... ?a}",
            "#{(assert #{(x 1) (x 2)}) (retract 3)}",
            "#{1 2}",
        ),
    ] {
        let rules = format!(
            "(rule (deduce (?f :syntax-expansion* `(app/out {template})))\n  \
             (?f :syntax-form `(app/in #{{... ?s}}))\n  \
             (?s collection-member ?m)\n  (?m = `{pattern}))"
        );
        comes_to(&rules, &[(given, Some(expected)), ("#{5}", None)]).await?;
    }
    Ok(())
}

/// A rule about syntax puts a form in one part, in the pattern of a form
/// and in what a premise takes apart: two records that say they take
/// other entries, and that one form can fit, are refused by both ways,
/// where a rule over data puts the member in both.
#[dialog_common::test]
fn a_form_is_never_in_two_parts() -> Result<()> {
    let records = "#{... {:a 1 ... _} ... {:b 2 ... _}}";
    for text in [
        rule(records, "1"),
        format!(
            "(rule (deduce (?f :syntax-expansion* `(app/out 1)))
               (?f :syntax-form `(app/in ?all))
               (?all = `{records}))"
        ),
    ] {
        for eval in WAYS {
            let refused = Rules::read_by(&text, eval).map(|_| ());
            assert!(
                matches!(
                    &refused,
                    Err(Error::SetPattern(
                        _,
                        SetPatternError::EqualSpecificity { .. }
                    ))
                ),
                "{text} by {eval:?}: {refused:?}"
            );
        }
    }
    Ok(())
}
