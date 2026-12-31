//! Rules reading and concluding entries of one keyed collection at text
//! keys meet at those entries alone: a rule concluding the entry under
//! `"c"` and a rule reading the entry under `"b"` close no cycle, whatever
//! else the two rules read, in whichever order they were installed and
//! read. A cycle through one entry is still a cycle: a negation through
//! it is set aside from every end, and a recursion through it reaches
//! its fixpoint.

use anyhow::Result;
use dialog_notation::LeftOut;
use dialog_query::Entity;
use std::collections::BTreeSet;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The collection, the relations the rules read and conclude, and the
/// stored entry under `"b"`.
const LIST: &str = r#"
(concept :list/item :the xyz.list.item :as {text entity})
(concept :todo/title :the xyz.todo/title :as text)
(concept :todo/done :the xyz.todo/done :as text)
(assert (list:todos :list/item* {"b" todo:x}))
(assert (todo:x :todo/title "x"))
(assert (todo:y :todo/title "y"))
"#;

/// A rule reading the entry under `"b"`.
const READ_B: &str = r#"
(rule (deduce (?t :todo/done "y"))
  (?l :list/item* {"b" ?t}))
"#;

/// A rule concluding the entry under `"c"` from what `todo/done` does not
/// hold: it concludes nothing `READ_B` reads.
const CONCLUDE_C: &str = r#"
(rule (deduce (list:todos :list/item* {"c" ?t}))
  (?t :todo/title ?x)
  (unless (?t :todo/done _)))
"#;

/// A rule reading the entry under `"c"`, which `CONCLUDE_C` concludes
/// under a negation of what this rule concludes: a cycle through the
/// one entry.
const READ_C: &str = r#"
(rule (deduce (?t :todo/done "y"))
  (?l :list/item* {"c" ?t}))
"#;

/// A domain holding named relations and, under other names, the entries
/// of a keyed collection: `todo/title` is the entry under `"title"`.
const DOMAIN: &str = r#"
(concept :todo/meta :the xyz.todo :as {text text})
(concept :todo/title :the xyz.todo/title :as text)
(concept :todo/done :the xyz.todo/done :as text)
(assert (todo:x :todo/title "b"))
(assert (todo:y :todo/title "c"))
"#;

/// A rule reading the entry under `"title"`.
const DONE_BY_TITLE: &str = r#"
(rule (deduce (?t :todo/done "y"))
  (?t :todo/title "b"))
"#;

/// A rule concluding the entry under `"seen"`, reading the entry under
/// `"title"` and negating what `DONE_BY_TITLE` concludes.
const SEEN: &str = r#"
(rule (deduce (?t :todo/meta* {"seen" "x"}))
  (?t :todo/title ?k)
  (unless (?t :todo/done _)))
"#;

async fn submitted(notebook: &mut Notebook, text: &str) -> Result<()> {
    // As a peer's where the text closes a cycle, which no commit takes.
    let diagnostics = notebook.lands(text).await?.unwrap_or_default();
    anyhow::ensure!(diagnostics.is_empty(), "{diagnostics:?}");
    Ok(())
}

/// The rows `select` answers, and the rules the read says it left out;
/// any other diagnostic is an error.
async fn read(notebook: &mut Notebook, select: &str) -> Result<(Vec<String>, Vec<Entity>)> {
    let (answers, diagnostics) = notebook.submit(select).await?;
    let mut left_out = Vec::new();
    for diagnostic in diagnostics {
        match diagnostic.left_out {
            Some(LeftOut::Rule { rule, .. }) => left_out.push(rule),
            _ => anyhow::bail!("{diagnostic:?}"),
        }
    }
    Ok((answers, left_out))
}

/// The rows `select` answers, with no rule left out.
async fn answers(notebook: &mut Notebook, select: &str) -> Result<Vec<String>> {
    let (answers, left_out) = read(notebook, select).await?;
    anyhow::ensure!(left_out.is_empty(), "{select} leaves out {left_out:?}");
    Ok(answers)
}

/// The rules `dialog.rule/quarantined` holds.
async fn quarantined(notebook: &mut Notebook) -> Result<Vec<String>> {
    answers(
        notebook,
        "(concept :rule/quarantined :the dialog.rule/quarantined :as entity)
         (select (?r :rule/quarantined ?c))",
    )
    .await
}

/// A notebook holding `prelude` and then each of `rules`, one commit
/// each.
async fn installed(prelude: &str, rules: &[&str]) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    submitted(&mut notebook, prelude).await?;
    for rule in rules {
        submitted(&mut notebook, rule).await?;
    }
    Ok(notebook)
}

/// The two install orders of `one` and `other`, and the two installed by
/// one document.
fn orders<'a>(one: &'a str, other: &'a str) -> [Vec<String>; 3] {
    [
        vec![one.to_string(), other.to_string()],
        vec![other.to_string(), one.to_string()],
        vec![format!("{one}{other}")],
    ]
}

/// A rule reading the entry under `"b"` and a rule concluding the entry
/// under `"c"` under a negation of what the first concludes close no
/// cycle: nothing is set aside, in whichever order they were installed
/// and read, and each read answers in full.
#[dialog_common::test]
async fn rules_on_different_text_keys_close_no_cycle() -> Result<()> {
    let done = [r#"(todo:x :todo/done "y")"#];
    let c = [r#"(list:todos :list/item* {"c" todo:y})"#];
    for order in orders(READ_B, CONCLUDE_C) {
        let rules: Vec<&str> = order.iter().map(String::as_str).collect();
        for done_first in [true, false] {
            let mut notebook = installed(LIST, &rules).await?;
            if done_first {
                assert_eq!(
                    answers(&mut notebook, "(select (?t :todo/done ?v))").await?,
                    done
                );
            }
            assert_eq!(
                answers(&mut notebook, r#"(select (?l :list/item* {"c" ?t}))"#).await?,
                c,
                "{order:?}"
            );
            assert_eq!(
                answers(&mut notebook, "(select (?t :todo/done ?v))").await?,
                done,
                "{order:?}"
            );
            assert_eq!(
                answers(&mut notebook, "(select (?l :list/item* {?k ?t}))").await?,
                [
                    r#"(list:todos :list/item* {"b" todo:x})"#,
                    r#"(list:todos :list/item* {"c" todo:y})"#,
                ],
                "{order:?}"
            );
            assert_eq!(
                quarantined(&mut notebook).await?,
                Vec::<String>::new(),
                "{order:?}, done read first: {done_first}"
            );
        }
    }
    Ok(())
}

/// A rule reading a named relation that is, in a domain some rule
/// concludes entries of, the entry under `"title"`, and a rule
/// concluding the entry under `"seen"` under a negation of what the first
/// concludes, close no cycle: nothing is set aside, in whichever order
/// they were installed and read, and each read answers in full.
#[dialog_common::test]
async fn a_named_relation_and_an_entry_of_its_domain_close_no_cycle() -> Result<()> {
    let done = [r#"(todo:x :todo/done "y")"#];
    let seen = [r#"(todo:y :todo/meta* {"seen" "x"})"#];
    for order in orders(DONE_BY_TITLE, SEEN) {
        let rules: Vec<&str> = order.iter().map(String::as_str).collect();
        for done_first in [true, false] {
            let mut notebook = installed(DOMAIN, &rules).await?;
            if done_first {
                assert_eq!(
                    answers(&mut notebook, "(select (?t :todo/done ?v))").await?,
                    done
                );
            }
            assert_eq!(
                answers(&mut notebook, r#"(select (?t :todo/meta* {"seen" ?v}))"#).await?,
                seen,
                "{order:?}"
            );
            assert_eq!(
                answers(&mut notebook, "(select (?t :todo/meta* {?k ?v}))").await?,
                [
                    r#"(todo:x :todo/meta* {"title" "b"})"#,
                    r#"(todo:y :todo/meta* {"seen" "x"})"#,
                    r#"(todo:y :todo/meta* {"title" "c"})"#,
                ],
                "{order:?}"
            );
            assert_eq!(
                answers(&mut notebook, "(select (?t :todo/done ?v))").await?,
                done,
                "{order:?}"
            );
            assert_eq!(
                quarantined(&mut notebook).await?,
                Vec::<String>::new(),
                "{order:?}, done read first: {done_first}"
            );
        }
    }
    Ok(())
}

/// A rule reading the entry under `"c"` and a rule concluding it under a
/// negation of what the first concludes close a cycle through the one
/// entry: one rule is set aside, the newest, the same whichever read
/// meets the cycle first, and the reads through the cycle report it.
#[dialog_common::test]
async fn a_negation_cycle_through_one_entry_is_set_aside_from_every_end() -> Result<()> {
    let ends = [
        "(select (?t :todo/done ?v))",
        r#"(select (?l :list/item* {"c" ?t}))"#,
        "(select (?l :list/item* {?k ?t}))",
    ];
    // The rule set aside, by install order.
    let mut chosen: Vec<String> = Vec::new();
    for order in orders(READ_C, CONCLUDE_C) {
        let rules: Vec<&str> = order.iter().map(String::as_str).collect();
        let mut set_aside: Option<String> = None;
        for first in ends {
            let mut notebook = installed(LIST, &rules).await?;
            let mut left = Vec::new();
            for select in std::iter::once(first).chain(ends) {
                let (_, left_out) = read(&mut notebook, select).await?;
                left.extend(left_out);
            }
            let quarantined = quarantined(&mut notebook).await?;
            let [quarantined] = <[String; 1]>::try_from(quarantined)
                .map_err(|rows| anyhow::anyhow!("one rule is set aside: {rows:?}"))?;
            anyhow::ensure!(!left.is_empty(), "a read through the cycle reports it");
            for rule in left {
                assert!(
                    quarantined.contains(&rule.to_string()),
                    "a read leaves out the quarantined rule alone, not {rule}: {quarantined}"
                );
            }
            match &set_aside {
                Some(known) => assert_eq!(
                    *known, quarantined,
                    "{order:?}: the same rule whichever read comes first"
                ),
                None => set_aside = Some(quarantined),
            }
        }
        chosen.extend(set_aside);
    }
    // Installed one after the other, the newer is set aside: the reader
    // installed second in the second order is the one the first order
    // left standing.
    assert_ne!(chosen[0], chosen[1], "the newest rule of the cycle goes");
    Ok(())
}

/// The reader installed first and the concluder after it: the concluder
/// is set aside, so nothing concludes the entry under `"c"` and nothing
/// is done; the concluder installed first and the reader after it: the
/// reader is set aside, so nothing is done and every titled to-do is
/// under `"c"`.
#[dialog_common::test]
async fn a_negation_cycle_through_one_entry_answers_without_the_newest_rule() -> Result<()> {
    let mut notebook = installed(LIST, &[READ_C, CONCLUDE_C]).await?;
    assert_eq!(
        read(&mut notebook, r#"(select (?l :list/item* {"c" ?t}))"#)
            .await?
            .0,
        Vec::<String>::new()
    );
    assert_eq!(
        read(&mut notebook, "(select (?t :todo/done ?v))").await?.0,
        Vec::<String>::new()
    );

    let mut notebook = installed(LIST, &[CONCLUDE_C, READ_C]).await?;
    assert_eq!(
        read(&mut notebook, r#"(select (?l :list/item* {"c" ?t}))"#)
            .await?
            .0,
        [
            r#"(list:todos :list/item* {"c" todo:x})"#,
            r#"(list:todos :list/item* {"c" todo:y})"#,
        ]
    );
    assert_eq!(
        read(&mut notebook, "(select (?t :todo/done ?v))").await?.0,
        Vec::<String>::new()
    );
    Ok(())
}

/// A rule concluding the entry under `"a"` from the entry under `"a"`
/// recurses through the one entry, and reaches its fixpoint: the entry
/// holds every to-do the chain reaches.
#[dialog_common::test]
async fn a_recursion_through_one_entry_reaches_its_fixpoint() -> Result<()> {
    let mut notebook = installed(
        r#"(concept :list/item :the xyz.list.item :as {text entity})
           (concept :todo/next :the xyz.todo/next :as entity)
           (assert (list:todos :list/item* {"a" todo:one}))
           (assert (list:todos :list/item* {"b" todo:other}))
           (assert (todo:one :todo/next todo:two))
           (assert (todo:two :todo/next todo:three))"#,
        &[r#"(rule (deduce (?l :list/item* {"a" ?r}))
               (?l :list/item* {"a" ?x})
               (?x :todo/next ?r))"#],
    )
    .await?;
    assert_eq!(
        answers(&mut notebook, r#"(select (?l :list/item* {"a" ?r}))"#).await?,
        [
            r#"(list:todos :list/item* {"a" todo:one})"#,
            r#"(list:todos :list/item* {"a" todo:three})"#,
            r#"(list:todos :list/item* {"a" todo:two})"#,
        ]
    );
    assert_eq!(
        answers(&mut notebook, r#"(select (?l :list/item* {"b" ?r}))"#).await?,
        [r#"(list:todos :list/item* {"b" todo:other})"#]
    );
    assert_eq!(quarantined(&mut notebook).await?, Vec::<String>::new());
    Ok(())
}

/// A chain of rules each concluding one entry of a collection from the
/// next entry, deeper than a read looks for a cycle from, is no cycle:
/// a read of the first entry is read inside reads of the others, each at
/// a key of its own, and answers what the last one holds.
#[dialog_common::test]
async fn a_deep_chain_of_entries_of_one_collection_is_no_cycle() -> Result<()> {
    const DEPTH: usize = 64;
    let mut rules = String::new();
    for at in 0..DEPTH {
        rules.push_str(&format!(
            "(rule (deduce (?l :list/item* {{\"k{at}\" ?t}})) (?l :list/item* {{\"k{}\" ?t}}))\n",
            at + 1
        ));
    }
    let mut notebook = installed(
        &format!(
            r#"(concept :list/item :the xyz.list.item :as {{text entity}})
               (assert (list:todos :list/item* {{"k{DEPTH}" todo:last}}))"#
        ),
        &[&rules],
    )
    .await?;
    assert_eq!(
        answers(&mut notebook, r#"(select (?l :list/item* {"k0" ?t}))"#).await?,
        [r#"(list:todos :list/item* {"k0" todo:last})"#]
    );
    assert_eq!(quarantined(&mut notebook).await?, Vec::<String>::new());
    Ok(())
}

/// A domain whose collection `todo/meta*` holds an entry under `"tag"`,
/// the name of the relation `todo/tag`, which rules of its own derive.
const TAGS: &str = r#"
(concept :todo/meta :the xyz.todo :as {text text})
(concept :todo/title :the xyz.todo/title :as text)
(concept :todo/done :the xyz.todo/done :as text)
(concept :todo/tag :the xyz.todo/tag :as text)
(concept :todo/parent :the xyz.todo/parent :as entity)
(concept :todo/hot :the xyz.todo/hot :as text)
(assert (todo:x :todo/title "b"))
(assert (todo:y :todo/title "c"))
(assert (todo:y :todo/parent todo:p))
(assert (todo:p :todo/tag* "urgent"))
"#;

/// The rules over [`TAGS`]: [`DONE_BY_TITLE`] and [`SEEN`], a rule of the
/// collection concluding the entry under `"tag"`, a recursion of the
/// relation `todo/tag` alone, and a rule reading both.
const TAG_RULES: [&str; 5] = [
    DONE_BY_TITLE,
    SEEN,
    r#"(rule (deduce (?t :todo/meta* {"tag" "seen"})) (?t :todo/meta* {"seen" _}))"#,
    r#"(rule (deduce (?a :todo/tag* ?v)) (?a :todo/parent ?p) (?p :todo/tag* ?v))"#,
    r#"(rule (deduce (?t :todo/hot "y")) (?t :todo/tag* "urgent") (?t :todo/meta* {"seen" _}))"#,
];

/// A recursion of the rules of a plain relation that is also an entry's
/// name of a collection some rule concludes entries of runs through no
/// rule of the collection: starting from the entry read, the collection
/// read, the plain relation's read, `done`, or `hot`, every end agrees
/// that nothing is set aside and answers in full.
#[dialog_common::test]
async fn a_recursion_of_an_entry_relation_alone_sets_nothing_aside_from_any_end() -> Result<()> {
    let ends: [(&str, &[&str]); 5] = [
        (
            "(select (?t :todo/done ?v))",
            &[r#"(todo:x :todo/done "y")"#],
        ),
        (
            r#"(select (?t :todo/meta* {"seen" ?v}))"#,
            &[r#"(todo:y :todo/meta* {"seen" "x"})"#],
        ),
        (
            "(select (?t :todo/meta* {?k ?v}))",
            &[
                r#"(todo:p :todo/meta* {"tag" "urgent"})"#,
                r#"(todo:x :todo/meta* {"title" "b"})"#,
                r#"(todo:y :todo/meta* {"seen" "x"})"#,
                r#"(todo:y :todo/meta* {"tag" "seen"})"#,
                r#"(todo:y :todo/meta* {"title" "c"})"#,
            ],
        ),
        ("(select (?t :todo/hot ?v))", &[r#"(todo:y :todo/hot "y")"#]),
        (
            "(select (?t :todo/tag* ?v))",
            &[
                r#"(todo:p :todo/tag* "urgent")"#,
                r#"(todo:y :todo/tag* "urgent")"#,
            ],
        ),
    ];
    for (first, _) in ends {
        let mut notebook = installed(TAGS, &TAG_RULES).await?;
        let (first_rows, left_out) = read(&mut notebook, first).await?;
        assert_eq!(left_out, Vec::<Entity>::new(), "{first} first");
        for (select, expected) in ends {
            assert_eq!(
                answers(&mut notebook, select).await?,
                expected,
                "{select}, after {first}"
            );
            if select == first {
                assert_eq!(first_rows, expected, "{first} read first");
            }
        }
        assert_eq!(
            quarantined(&mut notebook).await?,
            Vec::<String>::new(),
            "{first} first"
        );
    }
    Ok(())
}

/// A plain relation `todo/tag` whose rule reads the collection
/// `todo/meta*` whole closes no cycle with a collection rule concluding
/// the entry under `"tag"`, because reading the collection runs only the
/// collection's own rules and never `todo/tag`'s: starting from the entry
/// read, the collection read, `todo/tag`, or `done`, every end agrees
/// that nothing is set aside and answers in full.
#[dialog_common::test]
async fn an_entry_relation_reading_the_collection_whole_closes_no_cycle_from_any_end() -> Result<()>
{
    const RULES: [&str; 4] = [
        DONE_BY_TITLE,
        SEEN,
        r#"(rule (deduce (?t :todo/meta* {"tag" "seen"})) (?t :todo/meta* {"seen" _}))"#,
        r#"(rule (deduce (?t :todo/tag* "from-meta")) (?t :todo/meta* {?k ?v}))"#,
    ];
    let ends: [(&str, &[&str]); 4] = [
        (
            "(select (?t :todo/done ?v))",
            &[r#"(todo:x :todo/done "y")"#],
        ),
        (
            r#"(select (?t :todo/meta* {"seen" ?v}))"#,
            &[r#"(todo:y :todo/meta* {"seen" "x"})"#],
        ),
        (
            "(select (?t :todo/meta* {?k ?v}))",
            &[
                r#"(todo:p :todo/meta* {"tag" "urgent"})"#,
                r#"(todo:x :todo/meta* {"title" "b"})"#,
                r#"(todo:y :todo/meta* {"seen" "x"})"#,
                r#"(todo:y :todo/meta* {"tag" "seen"})"#,
                r#"(todo:y :todo/meta* {"title" "c"})"#,
            ],
        ),
        (
            "(select (?t :todo/tag* ?v))",
            &[
                r#"(todo:p :todo/tag* "from-meta")"#,
                r#"(todo:p :todo/tag* "urgent")"#,
                r#"(todo:x :todo/tag* "from-meta")"#,
                r#"(todo:y :todo/tag* "from-meta")"#,
            ],
        ),
    ];
    for (first, _) in ends {
        let mut notebook = installed(TAGS, &RULES).await?;
        let (first_rows, left_out) = read(&mut notebook, first).await?;
        assert_eq!(left_out, Vec::<Entity>::new(), "{first} first");
        for (select, expected) in ends {
            assert_eq!(
                answers(&mut notebook, select).await?,
                expected,
                "{select}, after {first}"
            );
            if select == first {
                assert_eq!(first_rows, expected, "{first} read first");
            }
        }
        assert_eq!(
            quarantined(&mut notebook).await?,
            Vec::<String>::new(),
            "{first} first"
        );
    }
    Ok(())
}

/// A real negation cycle between a plain relation `todo/tag` (reading the
/// collection whole) and a collection rule concluding the entry under
/// `"tag"` under a negation of `todo/tag` is caught from every end: the
/// entry read, the collection read, and the plain relation's read all
/// agree on the exact rule set aside, and the set-aside rule never runs.
#[dialog_common::test]
async fn a_negation_cycle_between_entry_and_same_named_relation_is_caught_from_any_end()
-> Result<()> {
    const RULES: [&str; 2] = [
        r#"(rule (deduce (?t :todo/tag* "from-meta")) (?t :todo/meta* {?k _}))"#,
        r#"(rule (deduce (?t :todo/meta* {"tag" "derived"})) (?t :todo/title _) (unless (?t :todo/tag* "from-meta")))"#,
    ];
    let ends: [(&str, &[&str]); 3] = [
        // The second rule (concluding {"tag" "derived"}) is newest, so it
        // is set aside and never runs: only the stored facts answer.
        (
            r#"(select (?t :todo/meta* {"tag" ?v}))"#,
            &[r#"(todo:p :todo/meta* {"tag" "urgent"})"#],
        ),
        (
            "(select (?t :todo/meta* {?k ?v}))",
            &[
                r#"(todo:p :todo/meta* {"tag" "urgent"})"#,
                r#"(todo:x :todo/meta* {"title" "b"})"#,
                r#"(todo:y :todo/meta* {"title" "c"})"#,
            ],
        ),
        (
            "(select (?t :todo/tag* ?v))",
            &[
                r#"(todo:p :todo/tag* "from-meta")"#,
                r#"(todo:p :todo/tag* "urgent")"#,
                r#"(todo:x :todo/tag* "from-meta")"#,
                r#"(todo:y :todo/tag* "from-meta")"#,
            ],
        ),
    ];
    let mut set_aside: Option<String> = None;
    for (first, _) in ends {
        let mut notebook = installed(TAGS, &RULES).await?;
        let mut left = Vec::new();
        let reads = ends
            .iter()
            .copied()
            .filter(|(select, _)| *select == first)
            .chain(ends);
        for (select, expected) in reads {
            let (rows, left_out) = read(&mut notebook, select).await?;
            assert_eq!(rows, expected, "{select}, {first} read first");
            anyhow::ensure!(!left_out.is_empty(), "{select} reports the rule set aside");
            left.extend(left_out);
        }
        let quarantined = quarantined(&mut notebook).await?;
        let [quarantined] = <[String; 1]>::try_from(quarantined)
            .map_err(|rows| anyhow::anyhow!("one rule is set aside: {rows:?}"))?;
        for rule in left {
            assert!(
                quarantined.contains(&rule.to_string()),
                "a read leaves out the quarantined rule alone, not {rule}: {quarantined}"
            );
        }
        match &set_aside {
            Some(known) => assert_eq!(*known, quarantined, "the same rule from {first}"),
            None => set_aside = Some(quarantined),
        }
    }
    Ok(())
}

/// A plain relation `todo/tag` whose rule reads the entry under its own
/// name, `"tag"`, and a collection rule concluding that entry under a
/// negation of `todo/tag`, close a negation cycle: the entry under
/// `"tag"` is `todo/tag`. A read of `todo/tag` runs its own rules alone,
/// but the cycle is caught all the same, from every end and in every
/// install order: the ends agree on the rules set aside, each read leaves
/// out only those, and none of them runs.
///
/// The concluder is a negation cycle on its own: its `unless` reads the
/// entry under `"tag"`, which it concludes. It is set aside in every order,
/// and before the reader, which closes no cycle without it: `todo/tag`
/// answers what the reader derives whichever was installed first.
#[dialog_common::test]
async fn a_relation_reading_the_entry_of_its_own_name_closes_a_cycle_from_any_end() -> Result<()> {
    const READER: &str = r#"(rule (deduce (?t :todo/tag* "a")) (?t :todo/meta* {"tag" _}))"#;
    const CONCLUDER: &str = r#"(rule (deduce (?t :todo/meta* {"tag" "c"})) (?t :todo/title _) (unless (?t :todo/tag* "a")))"#;
    const URGENT: &str = r#"(todo:p :todo/tag* "urgent")"#;
    const DERIVED: &str = r#"(todo:p :todo/tag* "a")"#;
    let ends = [
        "(select (?t :todo/tag* ?v))",
        r#"(select (?t :todo/meta* {"tag" ?v}))"#,
        "(select (?t :todo/meta* {?k ?v}))",
    ];
    // What `todo/tag` answers and how many rules are set aside, by order.
    let [reader_first, concluder_first, one_document] = orders(READER, CONCLUDER);
    let cases: [(Vec<String>, &[&str], usize); 3] = [
        (reader_first, &[DERIVED, URGENT], 1),
        (concluder_first, &[DERIVED, URGENT], 1),
        (one_document, &[DERIVED, URGENT], 1),
    ];
    for (order, tags, count) in cases {
        let rules: Vec<&str> = order.iter().map(String::as_str).collect();
        let mut set_aside: Option<Vec<String>> = None;
        for first in ends {
            let mut notebook = installed(TAGS, &rules).await?;
            let mut left = Vec::new();
            for select in std::iter::once(first).chain(ends) {
                let (rows, left_out) = read(&mut notebook, select).await?;
                match select {
                    "(select (?t :todo/tag* ?v))" => {
                        assert_eq!(rows, tags, "{order:?}: {select}, {first} read first");
                    }
                    _ if select.contains(r#""tag""#) => assert_eq!(
                        rows,
                        [r#"(todo:p :todo/meta* {"tag" "urgent"})"#],
                        "{order:?}: {select}, {first} read first"
                    ),
                    _ => {}
                }
                anyhow::ensure!(
                    !left_out.is_empty(),
                    "{order:?}: {select} reports what is set aside"
                );
                left.extend(left_out);
            }
            let quarantined = quarantined(&mut notebook).await?;
            assert_eq!(
                quarantined.len(),
                count,
                "{order:?}, {first} read first: {quarantined:?}"
            );
            for rule in left {
                assert!(
                    quarantined
                        .iter()
                        .any(|row| row.contains(&rule.to_string())),
                    "a read leaves out a quarantined rule alone, not {rule}: {quarantined:?}"
                );
            }
            match &set_aside {
                Some(known) => assert_eq!(
                    *known, quarantined,
                    "{order:?}: the same rules whichever read comes first"
                ),
                None => set_aside = Some(quarantined),
            }
        }
    }
    Ok(())
}

/// A loop of one entry (the entry under `"a"` concluded from itself) says
/// nothing of the others: a rule reading the entry under `"b"` and a rule
/// concluding the entry under `"c"` under a negation of what the first
/// concludes are on no cycle. Every rule answers, none is set aside, and
/// the recursion on `"a"` reaches its fixpoint, whichever read comes first.
#[dialog_common::test]
async fn it_sets_aside_no_rule_on_other_keys_of_a_collection_on_a_cycle() -> Result<()> {
    const ENTRIES: &str = r#"
(concept :list/item :the xyz.list.item :as {text entity})
(concept :todo/title :the xyz.todo/title :as text)
(concept :todo/done :the xyz.todo/done :as text)
(concept :todo/next :the xyz.todo/next :as entity)
(assert (list:todos :list/item* {"b" todo:x}))
(assert (list:todos :list/item* {"a" todo:x}))
(assert (todo:x :todo/next todo:z))
(assert (todo:x :todo/title "x"))
(assert (todo:y :todo/title "y"))
"#;
    const RECURSION: &str = r#"(rule (deduce (?l :list/item* {"a" ?r}))
      (?l :list/item* {"a" ?x})
      (?x :todo/next ?r))"#;
    let ends: [(&str, &[&str]); 4] = [
        (
            "(select (?t :todo/done ?v))",
            &[r#"(todo:x :todo/done "y")"#],
        ),
        (
            r#"(select (?l :list/item* {"c" ?t}))"#,
            &[r#"(list:todos :list/item* {"c" todo:y})"#],
        ),
        (
            r#"(select (?l :list/item* {"a" ?t}))"#,
            &[
                r#"(list:todos :list/item* {"a" todo:x})"#,
                r#"(list:todos :list/item* {"a" todo:z})"#,
            ],
        ),
        (
            "(select (?l :list/item* {?k ?t}))",
            &[
                r#"(list:todos :list/item* {"a" todo:x})"#,
                r#"(list:todos :list/item* {"a" todo:z})"#,
                r#"(list:todos :list/item* {"b" todo:x})"#,
                r#"(list:todos :list/item* {"c" todo:y})"#,
            ],
        ),
    ];
    for (first, _) in ends {
        let mut notebook = installed(ENTRIES, &[RECURSION, READ_B, CONCLUDE_C]).await?;
        let reads = ends
            .iter()
            .copied()
            .filter(|(select, _)| *select == first)
            .chain(ends);
        for (select, expected) in reads {
            let (rows, left_out) = read(&mut notebook, select).await?;
            assert_eq!(rows, expected, "{select}, {first} read first");
            assert!(
                left_out.is_empty(),
                "{select}, {first} read first: {left_out:?}"
            );
        }
        assert_eq!(quarantined(&mut notebook).await?, Vec::<String>::new());
    }
    Ok(())
}

/// A live query over a collection whose entries a loop of rules derives
/// answers what a fresh read of it does after each write. A fact of another
/// relation that a rule beside the loop reads (`by/from`) is no entry, and
/// neither is one of a domain whose name begins with the collection's. Read
/// `:in ?l` it answers the entries stored in each layer, and those derived
/// in memory, where a rule saying nothing concludes.
#[dialog_common::test]
async fn a_live_read_of_entries_on_a_loop_holds_no_fact_of_another_relation() -> Result<()> {
    let claims = r#"
(concept :doc/note :the xyz.note :as {text text})
(concept :doc/up :the xyz.doc/up :as entity)
(concept :by/from :the xyz.by/from :as text)
(concept :near/from :the xyz.note-by/from :as text)
"#;
    let inherited = r#"
(rule (deduce (?d :doc/note* {"a" ?t}))
  (?d :doc/up ?u)
  (?u :doc/note* {"a" ?t}))
"#;
    let every_inherited = r#"
(rule (deduce (?d :doc/note* {?k ?t}))
  (?d :doc/up ?u)
  (?u :doc/note* {?k ?t}))
"#;
    let from = r#"(rule (deduce (?d :doc/note* {"c" ?t})) (?d :by/from ?t))"#;
    let near = r#"(rule (deduce (?d :doc/note* {"e" ?t})) (?d :near/from ?t))"#;
    let writes = [
        r#"(assert (doc:1 :by/from "yes"))"#,
        r#"(assert (doc:2 :doc/note* {"a" "open"}))"#,
        "(assert (doc:1 :doc/up doc:2))",
        r#"(assert (doc:2 :near/from "near"))"#,
        r#"(assert (doc:2 :doc/note* {"b" "own"}))"#,
        r#"(assert (doc:2 :by/from "no"))"#,
        r#"(assert (doc:2 :doc/note* {"d" "beside"} :in :session))"#,
        r#"(assert (doc:1 :doc/note* {"a" "above"} :in :session))"#,
    ];
    let reads = ["{?k ?t})", "{?k ?t} :in ?l)"];

    for (inherited, read) in [inherited, every_inherited]
        .into_iter()
        .flat_map(|rule| reads.map(|read| (rule, read)))
    {
        let mut notebook = installed(claims, &[inherited, from, near]).await?;
        let query = notebook.select(&format!("(select (?d :doc/note* {read})"))?;
        let mut live = notebook.branch.subscribe(query.select.clone());
        live.poll(&notebook.operator).await?;
        let mut keys = BTreeSet::new();
        for write in writes {
            submitted(&mut notebook, write).await?;
            live.poll(&notebook.operator).await?;
            let mut fresh = notebook.branch.subscribe(query.select.clone());
            fresh.poll(&notebook.operator).await?;
            let rows = |results: &[_]| -> Result<BTreeSet<String>> {
                results
                    .iter()
                    .map(|row| Ok(query.row(row)?.to_string()))
                    .collect()
            };
            let (held, fresh) = (rows(live.results())?, rows(fresh.results())?);
            assert_eq!(held, fresh, "after {write}, under {inherited}");
            keys.extend(held);
        }
        let has = |text: &str| keys.iter().any(|row| row.contains(text));
        let in_layers = read != reads[0];
        assert!(has("open") && has("own"), "{read}: {keys:?}");
        assert!(has("yes"), "a derived entry, {read}: {keys:?}");
        assert_eq!(has("beside"), in_layers, "the session's, {read}: {keys:?}");
    }
    Ok(())
}

/// Every order of the places below `count`.
fn every_order(count: usize) -> Vec<Vec<usize>> {
    let Some(last) = count.checked_sub(1) else {
        return vec![Vec::new()];
    };
    let mut orders = Vec::new();
    for order in every_order(last) {
        for at in 0..=order.len() {
            let mut order = order.clone();
            order.insert(at, last);
            orders.push(order);
        }
    }
    orders
}

/// Asserts that `rules` over `prelude` answer each select of `reads` with its
/// rows and set none of them aside, in every install order and whichever
/// select is read first.
async fn answers_in_every_order(
    prelude: &str,
    rules: &[&str],
    reads: &[(&str, &[&str])],
) -> Result<()> {
    for order in every_order(rules.len()) {
        for first in 0..reads.len() {
            let ordered: Vec<&str> = order.iter().map(|at| rules[*at]).collect();
            let mut notebook = installed(prelude, &ordered).await?;
            for turn in 0..reads.len() {
                let (select, rows) = reads[(first + turn) % reads.len()];
                let answered = answers(&mut notebook, select).await?;
                assert_eq!(answered, rows, "{select}, {order:?} from {first}");
            }
            let aside = quarantined(&mut notebook).await?;
            assert_eq!(aside, Vec::<String>::new(), "{order:?} from {first}");
        }
    }
    Ok(())
}

/// A page inherits its parent's theme, one with a title that is not archived
/// is live, and one of a retired theme is archived. The loop is of the entry
/// under `"theme"`; the one under `"status"` rests on it and is on none.
#[dialog_common::test]
async fn it_reads_an_entry_that_rests_on_a_loop_of_another() -> Result<()> {
    answers_in_every_order(
        r#"(concept :page/prop :the wiki.prop :as {text text})
           (concept :page/parent :the wiki.page/parent :as entity)
           (concept :page/title :the wiki.page/title :as text)
           (concept :page/archived :the wiki.page/archived :as boolean)
           (assert (p:1 :page/title "Home"))
           (assert (p:1 :page/prop* {"theme" "retired"}))
           (assert (p:2 :page/parent p:1))
           (assert (p:3 :page/title "x"))"#,
        &[
            r#"(rule (deduce (?a :page/prop* {"theme" ?v}))
                 (?a :page/parent ?b) (?b :page/prop* {"theme" ?v}))"#,
            r#"(rule (deduce (?p :page/prop* {"status" "live"}))
                 (?p :page/title _) (unless (?p :page/archived true)))"#,
            r#"(rule (deduce (?p :page/archived true)) (?p :page/prop* {"theme" "retired"}))"#,
        ],
        &[
            (
                "(select (?p :page/archived ?x))",
                &["(p:1 :page/archived true)", "(p:2 :page/archived true)"],
            ),
            (
                r#"(select (?p :page/prop* {"status" ?x}))"#,
                &[r#"(p:3 :page/prop* {"status" "live"})"#],
            ),
            (
                "(select (?p :page/prop* {?k ?x}))",
                &[
                    r#"(p:1 :page/prop* {"theme" "retired"})"#,
                    r#"(p:2 :page/prop* {"theme" "retired"})"#,
                    r#"(p:3 :page/prop* {"status" "live"})"#,
                ],
            ),
            (
                r#"(select (?p :page/prop* {"theme" ?x}))"#,
                &[
                    r#"(p:1 :page/prop* {"theme" "retired"})"#,
                    r#"(p:2 :page/prop* {"theme" "retired"})"#,
                ],
            ),
        ],
    )
    .await
}

/// A loop of the entry under `"seen"` says nothing of a rule concluding the
/// one under `"other"` where a relation outside of the loop has no value.
#[dialog_common::test]
async fn it_reads_an_entry_beside_a_loop_of_another() -> Result<()> {
    answers_in_every_order(
        r#"(concept :m/meta :the x.meta :as {text text})
           (concept :m/up :the x.m/up :as entity)
           (concept :m/title :the x.m/title :as text)
           (concept :m/tag :the x.m/tag :as text)
           (concept :m/hot :the x.other/hot :as text)
           (assert (p:1 :m/title "Home"))
           (assert (p:1 :m/meta* {"seen" "s"}))
           (assert (p:2 :m/up p:1))
           (assert (p:3 :m/meta* {"far" "z"}))"#,
        &[
            r#"(rule (deduce (?a :m/meta* {"seen" ?v})) (?a :m/up ?b) (?b :m/meta* {"seen" ?v}))"#,
            r#"(rule (deduce (?p :m/tag* "a")) (?p :m/title _))"#,
            r#"(rule (deduce (?p :m/meta* {"other" "x"})) (?p :m/up _) (unless (?p :m/hot* "y")))"#,
            r#"(rule (deduce (?p :m/hot* "y")) (?p :m/tag* "a"))"#,
        ],
        &[
            ("(select (?p :m/hot* ?x))", &[r#"(p:1 :m/hot* "y")"#]),
            (
                "(select (?p :m/meta* {?k ?x}))",
                &[
                    r#"(p:1 :m/meta* {"seen" "s"})"#,
                    r#"(p:2 :m/meta* {"other" "x"})"#,
                    r#"(p:2 :m/meta* {"seen" "s"})"#,
                    r#"(p:3 :m/meta* {"far" "z"})"#,
                ],
            ),
            ("(select (?p :m/tag* ?x))", &[r#"(p:1 :m/tag* "a")"#]),
        ],
    )
    .await
}

/// A rule concluding an entry at a key it binds may conclude the one the
/// other rule reads: a cycle through a negation, found from every read. Of
/// the two, the one installed last is set aside.
#[dialog_common::test]
async fn it_finds_a_cycle_through_a_key_a_rule_binds() -> Result<()> {
    const PRELUDE: &str = r#"
        (concept :m/meta :the x.meta :as {text text})
        (concept :m/hot :the x.other/hot :as text)
        (concept :m/key :the x.m/key :as text)
        (assert (p:1 :m/key "seen"))"#;
    const ANY: &str =
        r#"(rule (deduce (?p :m/meta* {?k "x"})) (?p :m/key ?k) (unless (?p :m/hot* "y")))"#;
    const HOT: &str = r#"(rule (deduce (?p :m/hot* "y")) (?p :m/meta* {"seen" _}))"#;
    let hot = "(select (?p :m/hot* ?x))";
    let meta = "(select (?p :m/meta* {?k ?x}))";
    let seen = vec![r#"(p:1 :m/meta* {"seen" "x"})"#.to_string()];
    for (rules, met) in [([ANY, HOT], seen), ([HOT, ANY], Vec::new())] {
        let mut aside = BTreeSet::new();
        for reads in [[hot, meta], [meta, hot]] {
            let mut notebook = installed(PRELUDE, &rules).await?;
            for select in reads {
                let (rows, left_out) = read(&mut notebook, select).await?;
                let expected = match select == meta {
                    true => met.clone(),
                    false => Vec::new(),
                };
                assert_eq!(rows, expected, "{select} of {rules:?}");
                anyhow::ensure!(!left_out.is_empty(), "{select} reports the rule set aside");
            }
            let quarantined = quarantined(&mut notebook).await?;
            assert_eq!(quarantined.len(), 1, "{quarantined:?}");
            aside.extend(quarantined);
        }
        assert_eq!(aside.len(), 1, "the same rule from every read: {aside:?}");
    }
    Ok(())
}
