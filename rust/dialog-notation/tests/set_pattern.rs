//! A set pattern, and `collection/partition`, in rules over data: a set
//! a fact holds is parted by the patterns of its members, the same in
//! whatever order the parts are written, and a set pattern whose parts
//! do not say which of them holds a member is refused where the rule is
//! checked.

use anyhow::{Result, bail};
use dialog_notation::{Analyzer, Error, apply, check};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_query::SetPatternError;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// Orders that hold their effects as one set, each effect a list of a
/// kind and a fact, and a note among the effects of one.
const ORDERS: &str = r#"
(claim (:order/effects any) :app.order/effects)
(claim (:order/asserted any) :app.order/asserted)
(claim (:order/kinds any) :app.order/kinds)
(claim (:order/only any) :app.order/only)
(claim (:order/open any) :app.order/open)
(claim (:order/others any) :app.order/others)
(claim (:order/kept any) :app.order/kept)
(claim (:order/left any) :app.order/left)
(assert (order:1 :order/effects #{["assert" 1] ["retract" 2] ["assert" 3]}))
(assert (order:2 :order/effects #{["retract" 2]}))
(assert (order:3 :order/effects #{["assert" 1] "a note"}))
(claim (:order/tag any) :app.order/tag)
(claim (:order/note any) :app.order/note)
(claim (:order/tags any) :app.order/tags)
(claim (:order/pair any) :app.order/pair)
(claim (:order/all any) :app.order/all)
(assert (order:7 :order/tag "pinned"))
(assert (order:7 :order/note "pinned"))
(assert (order:8 :order/tag "other"))
(assert (order:8 :order/note "n"))
(deduce (?o :order/tags #{"pinned" ?t})
  (?o :order/tag ?t))
(deduce (?o :order/pair #{?t ?n})
  (?o :order/tag ?t)
  (?o :order/note ?n))
(deduce (?o :order/all #{"seen" ... ?a})
  (?o :order/effects #{... ["assert" ?a] ...}))
(deduce (?o :order/asserted ?a)
  (?o :order/effects #{... ["assert" ?a] ... [?op ?x]}))
(deduce (?o :order/kinds ?op)
  (?o :order/effects #{... [?op ?x] ... ["assert" ?a]}))
(deduce (?o :order/only ?x)
  (?o :order/effects #{[?op ?x]}))
(deduce (?o :order/open ?a)
  (?o :order/effects #{... ["assert" ?a] ...}))
(deduce (?o :order/others ?others)
  (?o :order/effects #{... ["assert" ?a] ... ?others}))
(deduce (?o :order/kept ?kept)
  (?o :order/effects ?effects)
  ({:of ?effects :by ["assert" _]} collection/partition {:match ?kept :rest ?left}))
(deduce (?o :order/left ?left)
  (?o :order/effects ?effects)
  ({:of ?effects :by ["assert" _]} collection/partition {:match _ :rest ?left}))"#;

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
            "(order:1 :order/asserted [1 3])",
            "(order:2 :order/asserted [])",
        ]
    );
    assert_eq!(
        rows("(select (?o :order/kinds ?op))").await?,
        [
            r#"(order:1 :order/kinds ["retract"])"#,
            r#"(order:2 :order/kinds ["retract"])"#,
        ]
    );
    Ok(())
}

/// A part written alone holds exactly one member: the set of one effect
/// is read and no other; `...` lets the members no part names through,
/// and `... ?others` holds them as a set.
#[dialog_common::test]
async fn a_part_written_alone_holds_one_member_and_a_run_lets_others_through() -> Result<()> {
    assert_eq!(
        rows("(select (?o :order/only ?x))").await?,
        ["(order:2 :order/only 2)"]
    );
    assert_eq!(
        rows("(select (?o :order/open ?a))").await?,
        [
            "(order:1 :order/open [1 3])",
            "(order:2 :order/open [])",
            "(order:3 :order/open [1])",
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
    Ok(())
}

/// `collection/partition` gives the members that fit its pattern and
/// the others, each a set as what it was given is.
#[dialog_common::test]
async fn a_rule_parts_a_set_by_a_pattern_it_names() -> Result<()> {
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
/// nothing of the rule is kept: two parts that take any member, a first
/// member beside the rest, two open records one member can fit, two
/// open records written alike in either order, and a variable a part
/// written alone and a run both name.
#[dialog_common::test]
fn a_set_pattern_that_cannot_part_a_set_is_refused_at_the_check() -> Result<()> {
    type Told = fn(&SetPatternError) -> bool;
    let equal: Told = |why| matches!(why, SetPatternError::EqualSpecificity { .. });
    let first: Told = |why| matches!(why, SetPatternError::PartAndRun { .. });
    let shared: Told = |why| matches!(why, SetPatternError::SharedVariable { .. });
    for (pattern, told) in [
        ("#{?p ?q}", equal),
        ("#{... {:a ?a ...} ... {:b ?b ...}}", equal),
        ("#{... {:a ?a ...} ... {:a ?b ...}}", equal),
        ("#{... {:a ?b ...} ... {:a ?a ...}}", equal),
        ("#{?first ... ?rest}", first),
        ("#{... ?rest ?first}", first),
        (r#"#{["assert" ?a] ... ["retract" ?a]}"#, shared),
        (r#"#{... ["retract" ?a] ["assert" ?a]}"#, shared),
    ] {
        let mut analyzer = Analyzer::new()?;
        let text = format!(
            "(claim (:order/effects any) :app.order/effects)\n\
             (claim (:order/first any) :app.order/first)\n\
             (deduce (?o :order/first 1) (?o :order/effects {pattern}))"
        );
        let checked = check(&mut analyzer, &text);
        let refused: Vec<_> = checked
            .refusals()
            .filter_map(|refused| refused.refusal.clone())
            .collect();
        assert!(
            matches!(refused.as_slice(), [Error::SetPattern(_, why)] if told(why)),
            "{pattern}: {refused:?}"
        );
        assert!(
            !checked
                .steps()
                .iter()
                .any(|step| matches!(step, dialog_notation::Step::Deduce(_))),
            "{pattern}: no rule is made of it"
        );
    }
    Ok(())
}
