//! A set pattern in rules over data: a set
//! a fact holds is parted by the patterns of its members, the same in
//! whatever order the parts are written, and a set pattern whose parts
//! do not say which of them holds a member is refused where the rule is
//! checked.

use anyhow::{Result, bail};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, CollectedError, Error, apply};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_query::SetPatternError;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// Orders that hold their effects as one set, each effect a list of a
/// kind and a fact, and a note among the effects of one.
const ORDERS: &str = r#"
(concept :order/effects :the app.order/effects :as any)
(concept :order/asserted :the app.order/asserted :as any)
(concept :order/kinds :the app.order/kinds :as any)
(concept :order/only :the app.order/only :as any)
(concept :order/open :the app.order/open :as any)
(concept :order/others :the app.order/others :as any)
(concept :order/kept :the app.order/kept :as any)
(concept :order/left :the app.order/left :as any)
(assert (order:1 :order/effects #{["assert" 1] ["retract" 2] ["assert" 3]}))
(assert (order:2 :order/effects #{["retract" 2]}))
(assert (order:3 :order/effects #{["assert" 1] "a note"}))
(concept :order/tag :the app.order/tag :as any)
(concept :order/note :the app.order/note :as any)
(concept :order/tags :the app.order/tags :as any)
(concept :order/pair :the app.order/pair :as any)
(concept :order/all :the app.order/all :as any)
(assert (order:7 :order/tag "pinned"))
(assert (order:7 :order/note "pinned"))
(assert (order:8 :order/tag "other"))
(assert (order:8 :order/note "n"))
(rule (deduce (?o :order/tags #{"pinned" ?t}))
  (?o :order/tag ?t))
(rule (deduce (?o :order/pair #{?t ?n}))
  (?o :order/tag ?t)
  (?o :order/note ?n))
(rule (deduce (?o :order/all #{"seen" ... ?a}))
  (?o :order/effects #{... ["assert" ?a] ...}))
(rule (deduce (?o :order/asserted #{... ?a}))
  (?o :order/effects #{... ["assert" ?a] ... [?op ?x]}))
(rule (deduce (?o :order/kinds #{... ?op}))
  (?o :order/effects #{... [?op ?x] ... ["assert" ?a]}))
(rule (deduce (?o :order/open #{... ?a}))
  (?o :order/effects #{... ["assert" ?a] ...}))
(concept :order/each :the app.order/each :as any)
(concept :order/turned :the app.order/turned :as any)
(concept :order/noted :the app.order/noted :as any)
(concept :order/listed :the app.order/listed :as any)
(concept :order/first :the app.order/first :as any)
(concept :order/steps :the app.order/steps :as any)
(concept :order/record :the app.order/record :as any)
(concept :order/both :the app.order/both :as any)
(concept :order/with-a :the app.order/with-a :as any)
(assert (order:1 :order/steps [["assert" 3] ["assert" 1]]))
(assert (order:9 :order/record {:a 1}))
(assert (order:10 :order/record {:a 1 :b 2}))
(deduce {:when   #{(?o :order/effects #{... ?effects})
                   (?effects collection-member ?effect)
                   (?effect = ["assert" ?a])}
         :assert #{(?o :order/each* ?a)}})
(deduce {:when   #{(?o :order/effects #{... [?op ?x]})}
         :assert #{(?o :order/turned #{... [?x ?op]})}})
(deduce {:when   #{(?o :order/effects #{"a note" ... ["assert" ?a]})}
         :assert #{(?o :order/noted #{... ?a})}})
(deduce {:when   #{(?o :order/steps [... ["assert" ?a]])}
         :assert #{(?o :order/listed [... ?a])}})
(deduce {:when   #{(?o :order/effects #{... ?rest})
                   (?rest = [?first ... _])}
         :assert #{(?o :order/first* ?first)}})
(deduce {:when   #{(?o :order/record {:a ?a :b ?b})}
         :assert #{(?o :order/both ?b)}})
(deduce {:when   #{(?o :order/record {:a ?a :b (option ?b)})}
         :assert #{(?o :order/with-a ?a)}})
(rule (deduce (?o :order/others ?others))
  (?o :order/effects #{... ["assert" ?a] ... ?others}))
(rule (deduce (?o :order/kept #{... ["assert" ?a]}))
  (?o :order/effects #{... ["assert" ?a] ... ?left}))
(rule (deduce (?o :order/left #{... ?left}))
  (?o :order/effects #{... ["assert" _] ... ?left}))"#;

/// The rows `select` answers over [`ORDERS`], sorted.
async fn rows(select: &str) -> Result<Vec<String>> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut analyzer = Analyzer::new()?;
    let mut rows = Vec::new();
    for text in [ORDERS, select] {
        let checked = check(&analyzer, text);
        if let Some(refused) = checked.refusals().next() {
            bail!("{text}: {}", refused.message);
        }
        let applied = apply(&mut analyzer, &branch, &checked, &operator).await?;
        rows = Vec::new();
        for form in applied.answers.forms {
            rows.extend(form.answered?.iter().map(ToString::to_string));
        }
    }
    rows.sort();
    Ok(rows)
}

/// `assert` is taken by the part that names it, so the part that takes
/// any kind holds the others, whichever part is written first; a run
/// holds none as well as several; and a member that fits no part, the
/// note, leaves the set unread.
#[dialog_common::test]
async fn a_rule_parts_a_set_a_fact_holds_by_the_most_specific_part() -> Result<()> {
    assert_eq!(
        rows("(select (?o :order/asserted ?a))").await?,
        [
            "(order:1 :order/asserted #{1 3})",
            "(order:2 :order/asserted #{})",
        ]
    );
    assert_eq!(
        rows("(select (?o :order/kinds ?op))").await?,
        [
            r#"(order:1 :order/kinds #{"retract"})"#,
            r#"(order:2 :order/kinds #{"retract"})"#,
        ]
    );
    Ok(())
}

/// `...` lets the members no part names through, and `... ?others`
/// holds them as one set; a member written out has to be there.
#[dialog_common::test]
async fn a_run_lets_others_through_and_a_member_written_out_is_there() -> Result<()> {
    assert_eq!(
        rows("(select (?o :order/open ?a))").await?,
        [
            "(order:1 :order/open #{1 3})",
            "(order:2 :order/open #{})",
            "(order:3 :order/open #{1})",
        ]
    );
    assert_eq!(
        rows("(select (?o :order/others ?others))").await?,
        [
            r#"(order:1 :order/others #{["retract" 2]})"#,
            r#"(order:2 :order/others #{["retract" 2]})"#,
            r#"(order:3 :order/others #{"a note"})"#,
        ]
    );
    assert_eq!(
        rows("(select (?o :order/noted ?a))").await?,
        ["(order:3 :order/noted #{1})"]
    );
    Ok(())
}

/// A row for each member is asked for by `collection-member` over the
/// set a variable alone took, and an equality that takes the member
/// apart: a set pattern itself gives one row.
#[dialog_common::test]
async fn a_row_for_each_member_is_asked_by_a_formula_over_the_set() -> Result<()> {
    assert_eq!(
        rows("(select (?o :order/each* ?a))").await?,
        [
            "(order:1 :order/each* 1)",
            "(order:1 :order/each* 3)",
            "(order:3 :order/each* 1)",
        ]
    );
    Ok(())
}

/// The variables of one part stay side by side where they are written
/// back under `...`; what a list's part collects is written back in
/// the list's order; and a list pattern does not apply to the set a
/// variable alone took.
#[dialog_common::test]
async fn what_a_part_collects_is_written_back_under_dots() -> Result<()> {
    assert_eq!(
        rows("(select (?o :order/turned ?t))").await?,
        [
            r#"(order:1 :order/turned #{[1 "assert"] [3 "assert"] [2 "retract"]})"#,
            r#"(order:2 :order/turned #{[2 "retract"]})"#,
        ]
    );
    assert_eq!(
        rows("(select (?o :order/listed ?l))").await?,
        ["(order:1 :order/listed [3 1])"]
    );
    assert_eq!(
        rows("(select (?o :order/first* ?first))").await?,
        Vec::<String>::new()
    );
    Ok(())
}

/// A key written in a record pattern has to be there; `(option ?x)`
/// marks one that may be left out.
#[dialog_common::test]
async fn a_key_written_is_there_and_option_marks_one_that_may_not_be() -> Result<()> {
    assert_eq!(
        rows("(select (?o :order/both ?b))").await?,
        ["(order:10 :order/both 2)"]
    );
    assert_eq!(
        rows("(select (?o :order/with-a ?a))").await?,
        ["(order:10 :order/with-a 1)", "(order:9 :order/with-a 1)"]
    );
    Ok(())
}

/// A variable a record leaves out holds nothing: a premise that compares
/// it does not hold, and the `unless` of one does, as in a rule about
/// syntax (`tests/syntax_set_meaning.rs`).
#[dialog_common::test]
async fn a_premise_does_not_hold_of_what_a_record_leaves_out() -> Result<()> {
    for (premise, expected) in [
        ("(?b = 2)", vec!["(order:10 :order/open :yes)"]),
        ("(unless (?b = 2))", vec!["(order:9 :order/open :yes)"]),
        (
            "(unless (?b = 3))",
            vec!["(order:10 :order/open :yes)", "(order:9 :order/open :yes)"],
        ),
    ] {
        let rule = format!(
            "(rule (deduce (?o :order/open :yes))\n  \
             (?o :order/record {{:a 1 :b (option ?b)}})\n  {premise})\n\
             (select (?o :order/open :yes))"
        );
        assert_eq!(rows(&rule).await?, expected, "{premise}");
    }
    Ok(())
}

/// The members that fit a part of a set pattern, and the others, are each
/// a set again in what the rule concludes.
#[dialog_common::test]
async fn a_rule_concludes_each_part_of_a_set_it_parts() -> Result<()> {
    assert_eq!(
        rows("(select (?o :order/kept ?kept))").await?,
        [
            r#"(order:1 :order/kept #{["assert" 1] ["assert" 3]})"#,
            "(order:2 :order/kept #{})",
            r#"(order:3 :order/kept #{["assert" 1]})"#,
        ]
    );
    assert_eq!(
        rows("(select (?o :order/left ?left))").await?,
        [
            r#"(order:1 :order/left #{["retract" 2]})"#,
            r#"(order:2 :order/left #{["retract" 2]})"#,
            r#"(order:3 :order/left #{"a note"})"#,
        ]
    );
    Ok(())
}

/// In what a rule concludes `#{…}` is the set of what its members are
/// and no pattern: two members that come to one value are one member,
/// two variables are the set of the two, a run holds what a run of a
/// pattern took, and no member is checked against another. A select
/// that names the set it asks for is answered by it.
#[dialog_common::test]
async fn a_rule_concludes_the_set_of_what_its_members_are() -> Result<()> {
    assert_eq!(
        rows("(select (?o :order/tags ?tags))").await?,
        [
            r#"(order:7 :order/tags #{"pinned"})"#,
            r#"(order:8 :order/tags #{"other" "pinned"})"#,
        ]
    );
    assert_eq!(
        rows("(select (?o :order/pair ?pair))").await?,
        [
            r#"(order:7 :order/pair #{"pinned"})"#,
            r#"(order:8 :order/pair #{"n" "other"})"#,
        ]
    );
    assert_eq!(
        rows("(select (?o :order/all ?all))").await?,
        [
            r#"(order:1 :order/all #{"seen" 1 3})"#,
            r#"(order:2 :order/all #{"seen"})"#,
            r#"(order:3 :order/all #{"seen" 1})"#,
        ]
    );
    assert_eq!(
        rows(r#"(select (?o :order/tags #{"pinned"}))"#).await?,
        [r#"(order:7 :order/tags #{"pinned"})"#]
    );
    Ok(())
}

/// A set pattern whose parts do not say which of them holds a member is
/// refused where the rule is checked, with the engine's own reason, and
/// nothing of the rule is kept: a part without `...` that holds a
/// variable or a blank beside one with it, two runs that take any member, and two open
/// records written alike, in either order.
#[dialog_common::test]
fn a_set_pattern_that_cannot_part_a_set_is_refused_at_the_check() -> Result<()> {
    type Told = fn(&SetPatternError) -> bool;
    let equal: Told = |why| matches!(why, SetPatternError::EqualSpecificity { .. });
    let variable: Told = |why| matches!(why, SetPatternError::VariablePart { .. });
    for (pattern, told) in [
        ("#{?x ...}", variable),
        (r#"#{["assert" ?a] ...}"#, variable),
        ("#{?first ... ?rest}", variable),
        ("#{... ?rest ?first}", variable),
        (r#"#{["assert" ?a] ... ["retract" ?r]}"#, variable),
        ("#{... ?a ... ?b}", equal),
        ("#{... {:a ?a ...} ... {:a ?b ...}}", equal),
        ("#{... {:a ?b ...} ... {:a ?a ...}}", equal),
    ] {
        let checked = checked(&format!(
            "(rule (deduce (?o :order/first 1)) (?o :order/effects {pattern}))"
        ))?;
        let refused: Vec<_> = checked
            .refusals()
            .filter_map(|refused| refused.refusal.clone())
            .collect();
        assert!(
            matches!(refused.as_slice(), [Error::SetPattern(_, why)] if told(why)),
            "{pattern}: {refused:?}"
        );
        // The message says what to write.
        if matches!(refused.as_slice(), [Error::SetPattern(_, why)] if variable(why)) {
            let said = refused[0].to_string();
            assert!(said.contains("collection-member"), "{said}");
        }
        assert!(
            !checked
                .steps()
                .iter()
                .any(|step| matches!(step, dialog_notation::Step::Deduce(_))),
            "{pattern}: no rule is made of it"
        );
    }
    for pattern in [
        r#"#{"pinned" ... ["assert" ?a] ...}"#,
        r#"#{... ["assert" ?a] ... ?rest}"#,
    ] {
        let checked = checked(&format!(
            "(rule (deduce (?o :order/first 1)) (?o :order/effects {pattern}))"
        ))?;
        let refused: Vec<_> = checked.refusals().map(|refused| &refused.message).collect();
        assert!(refused.is_empty(), "{pattern}: {refused:?}");
    }
    Ok(())
}

/// What `rule` derives of `:t/out` from the contacts of three people:
/// one member each with an email, a phone, and both, and one member with
/// neither.
async fn contacts(rule: &str) -> Result<Vec<String>> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut analyzer = Analyzer::new()?;
    let mut rows = Vec::new();
    let given = r#"
(concept :person/contacts :the app.person/contacts :as any)
(concept :t/out :the app.t/out :as any)
(assert (person:1 :person/contacts
  #{{:email "e1"} {:phone "p1"} {:email "e2" :phone "p2" :kind "work"}}))
(assert (person:2 :person/contacts #{{:email "e3"} {:fax "f"}}))
(assert (person:3 :person/contacts #{}))"#;
    for text in [given, rule, "(select (?p :t/out* ?out))"] {
        let checked = check(&analyzer, text);
        if let Some(refused) = checked.refusals().next() {
            bail!("{text}: {}", refused.message);
        }
        let applied = apply(&mut analyzer, &branch, &checked, &operator).await?;
        rows = Vec::new();
        for form in applied.answers.forms {
            rows.extend(form.answered?.iter().map(ToString::to_string));
        }
    }
    rows.sort();
    Ok(rows)
}

/// Two records that each name a key the other does not both take a
/// member with the two keys, in either order of the parts. A record in a
/// rule over data takes the entries it does not name; in a rule about
/// syntax it is closed, and the two are apart
/// (`tests/syntax_set_meaning.rs`).
#[dialog_common::test]
async fn a_member_with_the_keys_of_two_records_is_in_both() -> Result<()> {
    for pattern in [
        "#{... {:email ?e} ... {:phone ?n}}",
        "#{... {:phone ?n} ... {:email ?e}}",
        "#{... {:email ?e ...} ... {:phone ?n ...}}",
    ] {
        let taken = contacts(&format!(
            "(rule (deduce (?p :t/out* [#{{... ?e}} #{{... ?n}}])) (?p :person/contacts {pattern}))"
        ))
        .await?;
        assert_eq!(
            taken,
            [
                r#"(person:1 :t/out* [#{"e1" "e2"} #{"p1" "p2"}])"#,
                "(person:3 :t/out* [#{} #{}])",
            ],
            "{pattern}: the member with neither key fits no part, so person:2 has no row"
        );
    }
    Ok(())
}

/// The rest holds what neither record took; a record of both keys, the
/// more specific, takes its member from both; and the same pattern is
/// read in an equality and in the core form of a rule.
#[dialog_common::test]
async fn a_member_in_two_records_beside_other_parts() -> Result<()> {
    assert_eq!(
        contacts(
            "(rule (deduce (?p :t/out* [#{... ?e} #{... ?n} ?rest]))
               (?p :person/contacts #{... {:email ?e} ... {:phone ?n} ... ?rest}))"
        )
        .await?,
        [
            r#"(person:1 :t/out* [#{"e1" "e2"} #{"p1" "p2"} #{}])"#,
            r#"(person:2 :t/out* [#{"e3"} #{} #{{:fax "f"}}])"#,
            "(person:3 :t/out* [#{} #{} #{}])",
        ]
    );
    assert_eq!(
        contacts(
            "(rule (deduce (?p :t/out* [#{... ?e} #{... ?n} #{... [?x ?y]}]))
               (?p :person/contacts #{... {:email ?e} ... {:phone ?n}
                                      ... {:email ?x :phone ?y}}))"
        )
        .await?,
        [
            r#"(person:1 :t/out* [#{"e1"} #{"p1"} #{["e2" "p2"]}])"#,
            "(person:3 :t/out* [#{} #{} #{}])",
        ]
    );
    // The more specific of two records takes the member, as before.
    assert_eq!(
        contacts(
            "(rule (deduce (?p :t/out* [#{... ?e} #{... ?x}]))
               (?p :person/contacts #{... {:email ?e} ... {:email ?x :phone ?y} ...}))"
        )
        .await?,
        [
            r#"(person:1 :t/out* [#{"e1"} #{"e2"}])"#,
            r#"(person:2 :t/out* [#{"e3"} #{}])"#,
            "(person:3 :t/out* [#{} #{}])",
        ]
    );
    let both = [
        r#"(person:1 :t/out* [#{"e1" "e2"} #{"p1" "p2"}])"#,
        "(person:3 :t/out* [#{} #{}])",
    ];
    for rule in [
        "(rule (deduce (?p :t/out* [#{... ?e} #{... ?n}]))
           (?p :person/contacts ?all)
           (?all = #{... {:email ?e ...} ... {:phone ?n ...}}))",
        "(deduce {:when #{(?p :person/contacts #{... {:email ?e} ... {:phone ?n}})}
                  :assert #{(?p :t/out* [#{... ?e} #{... ?n}])}})",
    ] {
        assert_eq!(contacts(rule).await?, both, "{rule}");
    }
    Ok(())
}

/// The claims of the rules the refusals below are written with, and
/// `text` after them, checked.
fn checked(text: &str) -> Result<dialog_notation::Checked> {
    let analyzer = Analyzer::new()?;
    Ok(check(
        &analyzer,
        &format!(
            "(concept :order/effects :the app.order/effects :as any)\n\
             (concept :order/steps :the app.order/steps :as any)\n\
             (concept :order/first :the app.order/first :as any)\n{text}"
        ),
    ))
}

/// What a part written `... PATTERN` collects is written back under
/// `...` in what the rule concludes, and read nowhere else: another
/// premise, a conclusion that writes it bare, a list written of what a
/// set's part collected, and one `...` over what two parts collected
/// are each refused where the rule is checked, by its own variant. What
/// a list's part collects is written back in a list.
#[dialog_common::test]
fn a_variable_a_part_collects_is_refused_anywhere_but_under_dots() -> Result<()> {
    type Told = fn(&CollectedError) -> bool;
    let premise: Told = |why| matches!(why, CollectedError::Premise { name, .. } if &**name == "a");
    let bare: Told = |why| matches!(why, CollectedError::Bare { name, .. } if &**name == "a");
    let ordered: Told = |why| matches!(why, CollectedError::Ordered { name, .. } if &**name == "a");
    let two: Told = |why| matches!(why, CollectedError::TwoParts { .. });
    let unaligned: Told =
        |why| matches!(why, CollectedError::Unaligned { name, .. } if &**name == "y");
    let asserts = r#"(?o :order/effects #{... ["assert" ?a] ...})"#;
    let both = r#"(?o :order/effects #{... ["assert" ?a] ... ["retract" ?r]})"#;
    for (when, concluded, told) in [
        (
            format!("{asserts} (?a collection-member ?m)"),
            "?m",
            premise,
        ),
        (
            format!("{asserts} (?a = [?first ... _])"),
            "?first",
            premise,
        ),
        (
            format!(r#"{asserts} (?o :order/steps [... ["assert" ?a]])"#),
            "1",
            premise,
        ),
        (asserts.to_string(), "?a", bare),
        (asserts.to_string(), "[1 ?a]", bare),
        (asserts.to_string(), "[... ?a]", ordered),
        (asserts.to_string(), "[... [1 ?a]]", ordered),
        (both.to_string(), "#{... [?a ?r]}", two),
        (
            "(?o :order/effects #{... {:a ?x :b (option ?y)}})".to_string(),
            "#{... ?x}",
            unaligned,
        ),
        (
            "(?o :order/steps [... {:a ?x :b (option ?y)}])".to_string(),
            "[... ?x]",
            unaligned,
        ),
    ] {
        let rule =
            format!("(deduce {{:when #{{{when}}} :assert #{{(?o :order/first {concluded})}}}})");
        let checked = checked(&rule)?;
        let refused: Vec<_> = checked
            .refusals()
            .filter_map(|refused| refused.refusal.clone())
            .collect();
        assert!(
            matches!(refused.as_slice(), [Error::Collected(why)] if told(why)),
            "{rule}: {refused:?}"
        );
        assert!(
            !checked
                .steps()
                .iter()
                .any(|step| matches!(step, dialog_notation::Step::Deduce(_))),
            "{rule}: no rule is made of it"
        );
    }
    for (when, concluded) in [
        ("(?o :order/effects #{... {:a ?x ...}})", "#{... ?x}"),
        (asserts, "#{... ?a}"),
        (asserts, "#{1 ... [?a 2]}"),
        (both, "[#{... ?a} #{... ?r}]"),
        (r#"(?o :order/steps [... ["assert" ?a]])"#, "[... ?a]"),
        (r#"(?o :order/steps [... ["assert" ?a]])"#, "#{... ?a}"),
        (
            "(?o :order/effects #{... ?rest}) (?rest collection-member ?m)",
            "?m",
        ),
    ] {
        let rule =
            format!("(deduce {{:when #{{{when}}} :assert #{{(?o :order/first {concluded})}}}})");
        let checked = checked(&rule)?;
        let refused: Vec<_> = checked.refusals().map(|refused| &refused.message).collect();
        assert!(refused.is_empty(), "{rule}: {refused:?}");
    }
    Ok(())
}

/// A rule that concludes a set of its variables is one rule whatever they are called, and installs under every
/// naming.
#[dialog_common::test]
async fn a_rule_that_builds_a_set_is_one_rule_under_every_naming() -> Result<()> {
    let claims = "(concept :n/x :the app.n/x :as any) (concept :n/y :the app.n/y :as any) \
                  (concept :n/z :the app.n/z :as any)\n\
                  (assert (n:1 :n/x #{1 2})) (assert (n:1 :n/y #{3}))";
    for (rule, expected) in [
        (
            "(deduce {:when #{(?o :n/x X) (?o :n/y Y)} :assert #{(?o :n/z #{X Y})}})",
            "#{#{1 2} #{3}}",
        ),
        (
            "(deduce {:when #{(?o :n/x X) (?o :n/y Y)} :assert #{(?o :n/z #{... X ... Y})}})",
            "#{1 2 3}",
        ),
        (
            "(deduce {:when #{(?o :n/x X) (?o :n/y Y)} :assert #{(?o :n/z #{[X] [Y]})}})",
            "#{[#{1 2}] [#{3}]}",
        ),
        (
            "(deduce {:when #{(?o :n/x X) (?o :n/y Y)} :assert #{(?o :n/z [#{... X ... Y} Y])}})",
            "[#{1 2 3} #{3}]",
        ),
    ] {
        let mut entities = Vec::new();
        for (x, y) in [("?a", "?b"), ("?b", "?a"), ("?p", "?q"), ("?q", "?p")] {
            let rule = rule.replace('X', x).replace('Y', y);
            let (operator, profile) = test_session_with_peer().await;
            let repo = test_repo(&operator, &profile).await;
            let branch = repo.branch("main").open().perform(&operator).await?;
            let mut analyzer = Analyzer::new()?;
            let written = format!("{claims}\n{rule}\n(select (n:1 :n/z {expected}))");
            let checked = check(&analyzer, &written);
            if let Some(refused) = checked.refusals().next() {
                bail!("{rule}: {}", refused.message);
            }
            entities.extend(checked.steps().iter().filter_map(|step| match step {
                dialog_notation::Step::Deduce(rule) => Some(rule.this()),
                _ => None,
            }));
            let applied = apply(&mut analyzer, &branch, &checked, &operator).await?;
            let mut answered = 0;
            for form in applied.answers.forms {
                answered += form.answered?.len();
            }
            assert_eq!(answered, 1, "{rule}: {expected}");
        }
        assert_eq!(entities.len(), 4, "{rule}: one rule each");
        assert!(
            entities.iter().all(|entity| *entity == entities[0]),
            "{rule}: {entities:?}"
        );
    }
    Ok(())
}

/// The partition the engine parts a set by has no name in the notation: what
/// is written by the one it had, or by the engine's own, is refused as any
/// name of no formula is.
#[dialog_common::test]
fn it_knows_no_formula_that_parts_a_collection() -> Result<()> {
    let told = |name: &str| -> Result<Vec<Error>> {
        let checked = checked(&format!(
            r#"(rule (deduce (?o :order/first ?kept))
              (?o :order/effects ?all)
              ({{:of ?all :by ["assert" _]}} {name} {{:match ?kept :rest ?left}}))"#
        ))?;
        let refusals = checked.refusals();
        Ok(refusals
            .filter_map(|refused| refused.refusal.clone())
            .collect())
    };
    let unknown = format!("{:?}", told("no-such-formula")?);
    assert_ne!(unknown, "[]");
    for name in ["collection-partition", "dialog/collection-partition"] {
        let found = format!("{:?}", told(name)?);
        // A refusal says a name of the language as an author writes it.
        let said = name.strip_prefix("dialog/").unwrap_or(name);
        assert_eq!(found, unknown.replace("no-such-formula", said), "{name}");
    }
    // One with a slash may be a relation without its colon.
    let slashed = told("collection/partition")?;
    assert!(
        matches!(slashed.as_slice(), [Error::UnknownFormula(_, name, instead)]
            if name == "collection/partition" && instead.contains("`:collection/partition`")),
        "{slashed:?}"
    );
    Ok(())
}
