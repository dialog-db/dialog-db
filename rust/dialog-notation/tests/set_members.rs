//! A set a condition reads by its members, `#{?a ?b}`: met by a set of as many
//! members as are written, each of them one of those.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context, Result};
use dialog_notation::Error;

use dialog_query::SetPatternError;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const STORED: &str = r#"
    (concept :s/set :the demo.s/set :as any)
    (concept :s/of :the demo.s/of :as {:tags any :n any})
    (concept :s/name :the demo.s/name :as text)
    (concept :o/a :the demo.o/a :as any)
    (assert (s:0 :s/set #{}))
    (assert (s:1 :s/set #{"a"}))
    (assert (s:2 :s/set #{"a" "b"}))
    (assert (s:3 :s/set #{"a" "b" "c"}))
    (assert (s:4 :s/set ["a"]))
    (assert (s:5 :s/set #{["tag" 1]}))
    (assert (s:6 :s/set #{["tag" 1] 3}))
    (assert (s:7 :s/set #{{:a 1 :b 2}}))
    (assert (s:8 :s/set #{#{"a"}}))
    (assert (s:1 :s/of {:tags #{"x"} :n 1}))
    (assert (s:2 :s/of {:tags #{"x" "y"} :n 2}))"#;

async fn open() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(STORED).await?;
    Ok(notebook)
}

async fn answers(notebook: &mut Notebook, text: &str) -> Result<Vec<String>> {
    let (mut rows, _) = notebook.submit(text).await.context(text.to_string())?;
    rows.sort();
    Ok(rows)
}

/// What each pattern is met by, in a select and in a rule.
#[dialog_common::test]
async fn it_reads_a_set_of_as_many_members_as_are_written() -> Result<()> {
    let mut notebook = open().await?;
    for (head, premises, expected) in [
        (
            "[?s ?x]",
            "(?s :s/set #{?x})",
            vec![
                r#"[s:1 "a"]"#,
                r#"[s:5 ["tag" 1]]"#,
                "[s:7 {:a 1 :b 2}]",
                r#"[s:8 #{"a"}]"#,
            ],
        ),
        // Written twice it is one member.
        (
            "[?s ?x]",
            "(?s :s/set #{?x ?x})",
            vec![
                r#"[s:1 "a"]"#,
                r#"[s:5 ["tag" 1]]"#,
                "[s:7 {:a 1 :b 2}]",
                r#"[s:8 #{"a"}]"#,
            ],
        ),
        (
            "[?s ?x ?y]",
            r#"(?s :s/set #{?x ?y}) (?s :s/set #{"b" ... _})"#,
            vec![r#"[s:2 "a" "b"]"#, r#"[s:2 "b" "a"]"#],
        ),
        ("[?s ?x]", r#"(?s :s/set #{"a" ?x})"#, vec![r#"[s:2 "b"]"#]),
        (
            "[?s ?x]",
            r#"(?s :s/set #{"a" ?x "a" ?x})"#,
            vec![r#"[s:2 "b"]"#],
        ),
        (
            "[?s ?x ?y]",
            r#"(?s :s/set #{"a" ?x ?y})"#,
            vec![r#"[s:3 "b" "c"]"#, r#"[s:3 "c" "b"]"#],
        ),
        ("[?s]", "(?s :s/set #{})", vec!["[s:0]"]),
        ("[?s ?x]", r#"(?s :s/set #{["tag" ?x]})"#, vec!["[s:5 1]"]),
        (
            "[?s ?x ?y]",
            r#"(?s :s/set #{["tag" ?x] ?y})"#,
            vec!["[s:6 1 3]"],
        ),
        // A record takes one that holds more, as it does in a fact.
        ("[?s ?x]", "(?s :s/set #{{:a ?x}})", vec!["[s:7 1]"]),
        ("[?s ?x]", "(?s :s/set #{#{?x}})", vec![r#"[s:8 "a"]"#]),
        (
            "[?s ?x ?n]",
            "(?s :s/of {:tags #{?x} :n ?n})",
            vec![r#"[s:1 "x" 1]"#],
        ),
        // A variable two premises say is one value.
        (
            "[?s ?x]",
            "(?s :s/of {:n ?x}) (?s :s/set #{?y ?z}) (?x < 3)",
            vec!["[s:2 2]", "[s:2 2]"],
        ),
        // What is read is taken apart by an equality too.
        (
            "[?s ?x]",
            "(?s :s/set ?set) (?set = #{?x}) (?s :s/of _)",
            vec![r#"[s:1 "a"]"#],
        ),
    ] {
        let select = format!("(query (deduce (my:row :my/row* {head})) {premises})");
        let mut expected = expected;
        let found = answers(&mut notebook, &select).await?;
        expected.dedup();
        let mut distinct = found.clone();
        distinct.dedup();
        assert_eq!(distinct, expected, "{select}");

        if head.contains("?s") {
            let mut fresh = open().await?;
            let rule = format!("(rule (deduce (?s :o/a* {head})) {premises})");
            answers(&mut fresh, &rule).await?;
            let concluded = answers(
                &mut fresh,
                "(query (deduce (my:row :my/row* [?v])) (?s :o/a* ?v))",
            )
            .await?;
            let expected: Vec<String> = expected.iter().map(|row| format!("[{row}]")).collect();
            assert_eq!(concluded, expected, "{rule}");
        }
    }
    Ok(())
}

/// What is stored is shown as a rule that is the same one when it is written
/// again.
#[dialog_common::test]
async fn it_shows_the_rule_it_stores() -> Result<()> {
    let mut notebook = open().await?;
    let rule = r#"(rule (deduce (?s :o/a [?x ?y])) (?s :s/set #{["tag" ?x] ?y}))"#;
    answers(&mut notebook, rule).await?;
    let stored = "(?rule :syntax `(rule ... _))";
    let shown = answers(&mut notebook, stored).await?;
    assert_eq!(shown.len(), 1, "{shown:?}");
    let form = (shown[0].split_once('\'')).context("no form")?.1;
    answers(&mut notebook, &form[..form.len() - 1]).await?;
    assert_eq!(answers(&mut notebook, stored).await?, shown, "{form}");
    Ok(())
}

/// One member beside `...` is no member in particular, what must not hold is one
/// premise, and a select's equality makes no set: each is refused, and nothing is stored.
#[dialog_common::test]
async fn it_refuses_a_member_no_count_tells() -> Result<()> {
    let mut notebook = open().await?;
    for text in [
        "(rule (deduce (?s :o/a ?x)) (?s :s/set #{?x ... ?rest}))",
        "(rule (deduce (?s :o/a 1)) (?s :s/name ?x) (unless (?s :s/set #{?x})))",
        "(query (deduce (my:row :my/row* [?pair])) (?s :s/name ?x) (?pair = #{?x 9}))",
    ] {
        let Err(refused) = notebook.submit(text).await else {
            anyhow::bail!("{text} is taken");
        };
        assert!(
            matches!(refused.downcast_ref::<Error>(), Some(Error::SetPattern(..))),
            "{text}: {refused:#}"
        );
    }
    assert!(
        answers(&mut notebook, "(?r :syntax `(rule ... _))")
            .await?
            .is_empty()
    );
    Ok(())
}

/// A record a condition takes out of a set is read as one of a fact is: it takes
/// a member that holds more, in a select and in a rule, at any depth. What is
/// stored says so, and is shown by the names its author gave.
#[dialog_common::test]
async fn it_reads_a_member_as_the_value_of_a_fact() -> Result<()> {
    for (member, expected) in [
        ("{:a ?x}", vec!["[s:7 1]", "[s:9 1]"]),
        ("{:a ?x ... _}", vec!["[s:7 1]", "[s:9 1]"]),
        ("[\"in\" {:a ?x}]", vec!["[s:10 1]"]),
    ] {
        let mut notebook = open().await?;
        let more =
            r#"(assert (s:9 :s/set #{{:a 1}})) (assert (s:10 :s/set #{["in" {:a 1 :b 2}]}))"#;
        answers(&mut notebook, more).await?;
        let premises = format!("(?s :s/set ?set) (?set collection-member {member})");
        let mut expected = expected;
        expected.sort_unstable();
        let select = format!("(query (deduce (my:row :my/row* [?s ?x])) {premises})");
        assert_eq!(answers(&mut notebook, &select).await?, expected, "{select}");
        let rule = format!("(rule (deduce (?s :o/a ?x)) {premises})");
        answers(&mut notebook, &rule).await?;
        assert_eq!(
            answers(
                &mut notebook,
                "(query (deduce (my:row :my/row* [?s ?x])) (?s :o/a ?x))"
            )
            .await?,
            expected,
            "{rule}"
        );
        let shown = answers(&mut notebook, "(?r :syntax `(rule ... _))").await?;
        let [shown] = shown.as_slice() else {
            anyhow::bail!("{shown:?}");
        };
        let said = member.replace(" ... _", "").replace("?x}", "?x ... _}");
        let premises = format!("(?s :s/set ?set) (?set collection-member {said})");
        assert!(shown.contains(&premises), "{shown}");
        // Found by what its author wrote.
        let find = format!("(?r :syntax `{rule})");
        assert_eq!(answers(&mut notebook, &find).await?.len(), 1, "{find}");
    }
    Ok(())
}

/// A rule that is stored with a member it takes no more than, as an earlier build
/// stored one for `{:a ?x}`, answers as it did, and is not shown as a rule that
/// takes more.
#[dialog_common::test]
async fn it_keeps_a_stored_rule_that_reads_exactly_a_member() -> Result<()> {
    let mut notebook = open().await?;
    answers(
        &mut notebook,
        "(assert (s:9 :s/set #{{:a 1}}))
         (deduce {:when #{(?set collection-member `{:a ?x})
                          (:memory claim-one {:the :demo.s/set :of ?s :is ?set})}
                  :assert #{(?s :o/a ?x)}})",
    )
    .await?;
    notebook.reopen(&[STORED])?;
    assert_eq!(
        answers(
            &mut notebook,
            "(query (deduce (my:row :my/row* [?s ?x])) (?s :o/a ?x))"
        )
        .await?,
        ["[s:9 1]"]
    );
    let forms = answers(&mut notebook, "(_ :syntax ?form)").await?;
    let shown: Vec<&String> = (forms.iter())
        .filter(|form| form.contains("collection-member"))
        .collect();
    assert_eq!(shown.len(), 1, "{forms:?}");
    assert!(shown[0].contains("can't be saved as shown"), "{shown:?}");
    assert!(!shown[0].contains("... _"), "{shown:?}");
    Ok(())
}

/// A refusal shows a part of a set as its author wrote it.
#[dialog_common::test]
async fn it_shows_the_part_it_refuses_as_it_is_written() -> Result<()> {
    let mut notebook = open().await?;
    for (set, part) in [
        ("#{?x ... ?rest}", "?x"),
        (
            "#{{:a ?x :b [\"c\" 1 _]} ... ?rest}",
            "{:a ?x :b [\"c\" 1 _]}",
        ),
    ] {
        let select =
            format!("(query (deduce (my:row :my/row* [?s])) (?s :s/set ?all) (?all = {set}))");
        let Err(refused) = notebook.submit(&select).await else {
            anyhow::bail!("{select} is taken");
        };
        assert!(
            matches!(
                refused.downcast_ref::<Error>(),
                Some(Error::SetPattern(_, SetPatternError::VariablePart { part: said }))
                    if &**said == part
            ),
            "{select}: {refused:#}"
        );
    }
    Ok(())
}
