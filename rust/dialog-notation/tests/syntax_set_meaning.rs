//! What a pattern with `...`, and a key of a map pattern, mean in a rule
//! about syntax, one case for each thing said of them, by both ways of
//! evaluating such a rule: the inversion and the engine alone. What the
//! same patterns mean in a rule over data is in `tests/set_pattern.rs`.

#![allow(deprecated)]

use anyhow::{Context, Result, bail};
use dialog_corpus::Entity;
use dialog_notation::syntax_rules::{Eval, Rules};
use dialog_notation::{CollectedError, Error, Syntax, read};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::SetPatternError;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// Both ways the driver evaluates rules.
const WAYS: [Eval; 2] = [Eval::Inverted, Eval::Engine];

/// A rule that expands `(app/in pattern)` to `(app/out template)`.
fn rule(pattern: &str, template: &str) -> String {
    format!(
        "(deduce (?f :syntax/expansion* `(app/out {template}))\n  \
         (?f :syntax/form `(app/in {pattern})))"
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
                Err(Error::Unknown(_)) => Vec::new(),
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
        assert!(said.contains("collection/member"), "{said}");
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

/// A row for each member is asked for by `collection/member` over the
/// rest, and the member is taken apart by an equality.
#[dialog_common::test]
async fn a_row_for_each_member_is_asked_for() -> Result<()> {
    comes_to(
        "(claim (:t/asserted* any) :app.t/asserted)
         (deduce (?f :t/asserted* ?a)
           (?f :syntax/form `(app/in #{... ?effects}))
           (?effects collection/member ?effect)
           (?effect = `(assert ?a)))
         (deduce (?f :syntax/expansion* `(app/out #{... ?all}))
           (?f :syntax/form `(app/in ?any))
           (?f :t/asserted* (distinct ?all)))",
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
        "(?a collection/member ?m)",
        "(?a = [?first ... _])",
        "(unless (?a = 1))",
    ] {
        let why = refused(&format!(
            "(deduce (?f :syntax/expansion* `(app/out #{{... ?a}}))\n  \
             (?f :syntax/form `(app/in #{{... (assert ?a)}}))\n  {premise})"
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
            "(deduce (?f :syntax/expansion* `(app/out ?first))\n  \
             (?f :syntax/form `(app/in {pattern}))\n  (?rest = [?first ... _]))"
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
        ("#{... (item a: ?x b: (option ?y))}", "#{... ?x}"),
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
/// that writes one nothing else binds is refused; a premise that reads it
/// does not hold where it is nothing; and nothing is no form, so the
/// variable written in another place does not fit there. A premise under
/// `unless` that reads it does not hold either, so the `unless` does.
#[dialog_common::test]
async fn a_variable_a_form_may_leave_out_is_one_form_or_nothing() -> Result<()> {
    let premised = |premise: &str, template: &str| {
        format!(
            "(deduce (?f :syntax/expansion* `(app/out {template}))\n  \
             (?f :syntax/form `(app/in {{:a (option ?x) ... _}}))\n  {premise})"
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
                Error::Collected(CollectedError::MayBeNothing { name, .. }) if &**name == "x"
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
        "(claim (:app/skips* any) :app.form/skips)\n\
         (deduce (?f :app/skips* ?s) (?f :syntax/form `(app/in {:skip ?s ... _})))\n\
         (deduce (?f :syntax/expansion* `(app/out :taken))\n  \
         (?f :syntax/form `(app/in {:a (option ?x) ... _}))\n  \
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
            "(deduce (?f :syntax/expansion* `(app/out {template}))\n  \
             (?f :syntax/form `(app/in #{{... ?s}}))\n  \
             (?s collection/member ?m)\n  (?m = `{pattern}))"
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
            "(deduce (?f :syntax/expansion* `(app/out 1))
               (?f :syntax/form `(app/in ?all))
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
