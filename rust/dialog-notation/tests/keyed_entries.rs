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
(claim (:list/item* {text entity}) :xyz.list.item)
(claim (:todo/title text) :xyz.todo/title)
(claim (:todo/done text) :xyz.todo/done)
(assert (list:todos :list/item* {"b" todo:x}))
(assert (todo:x :todo/title "x"))
(assert (todo:y :todo/title "y"))
"#;

/// A rule reading the entry under `"b"`.
const READ_B: &str = r#"
(deduce (?t :todo/done "y")
  (?l :list/item* {"b" ?t}))
"#;

/// A rule concluding the entry under `"c"` from what `todo/done` does not
/// hold: it concludes nothing `READ_B` reads.
const CONCLUDE_C: &str = r#"
(deduce (list:todos :list/item* {"c" ?t})
  (?t :todo/title ?x)
  (unless (?t :todo/done _)))
"#;

/// A rule reading the entry under `"c"`, which `CONCLUDE_C` concludes
/// under a negation of what this rule concludes: a cycle through the
/// one entry.
const READ_C: &str = r#"
(deduce (?t :todo/done "y")
  (?l :list/item* {"c" ?t}))
"#;

/// A domain holding named relations and, under other names, the entries
/// of a keyed collection: `todo/title` is the entry under `"title"`.
const DOMAIN: &str = r#"
(claim (:todo/meta* {text text}) :xyz.todo)
(claim (:todo/title text) :xyz.todo/title)
(claim (:todo/done text) :xyz.todo/done)
(assert (todo:x :todo/title "b"))
(assert (todo:y :todo/title "c"))
"#;

/// A rule reading the entry under `"title"`.
const DONE_BY_TITLE: &str = r#"
(deduce (?t :todo/done "y")
  (?t :todo/title "b"))
"#;

/// A rule concluding the entry under `"seen"`, reading the entry under
/// `"title"` and negating what `DONE_BY_TITLE` concludes.
const SEEN: &str = r#"
(deduce (?t :todo/meta* {"seen" "x"})
  (?t :todo/title ?k)
  (unless (?t :todo/done _)))
"#;

async fn submitted(notebook: &mut Notebook, text: &str) -> Result<()> {
    let (_, diagnostics) = notebook.submit(text).await?;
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
        "(claim (:rule/quarantined entity) :dialog.rule/quarantined)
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
        r#"(claim (:list/item* {text entity}) :xyz.list.item)
           (claim (:todo/next entity) :xyz.todo/next)
           (assert (list:todos :list/item* {"a" todo:one}))
           (assert (list:todos :list/item* {"b" todo:other}))
           (assert (todo:one :todo/next todo:two))
           (assert (todo:two :todo/next todo:three))"#,
        &[r#"(deduce (?l :list/item* {"a" ?r})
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
            "(deduce (?l :list/item* {{\"k{at}\" ?t}}) (?l :list/item* {{\"k{}\" ?t}}))\n",
            at + 1
        ));
    }
    let mut notebook = installed(
        &format!(
            r#"(claim (:list/item* {{text entity}}) :xyz.list.item)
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
(claim (:todo/meta* {text text}) :xyz.todo)
(claim (:todo/title text) :xyz.todo/title)
(claim (:todo/done text) :xyz.todo/done)
(claim (:todo/tag* text) :xyz.todo/tag)
(claim (:todo/parent entity) :xyz.todo/parent)
(claim (:todo/hot text) :xyz.todo/hot)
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
    r#"(deduce (?t :todo/meta* {"tag" "seen"}) (?t :todo/meta* {"seen" _}))"#,
    r#"(deduce (?a :todo/tag* ?v) (?a :todo/parent ?p) (?p :todo/tag* ?v))"#,
    r#"(deduce (?t :todo/hot "y") (?t :todo/tag* "urgent") (?t :todo/meta* {"seen" _}))"#,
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
        r#"(deduce (?t :todo/meta* {"tag" "seen"}) (?t :todo/meta* {"seen" _}))"#,
        r#"(deduce (?t :todo/tag* "from-meta") (?t :todo/meta* {?k ?v}))"#,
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
        r#"(deduce (?t :todo/tag* "from-meta") (?t :todo/meta* {?k _}))"#,
        r#"(deduce (?t :todo/meta* {"tag" "derived"}) (?t :todo/title _) (unless (?t :todo/tag* "from-meta")))"#,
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
    const READER: &str = r#"(deduce (?t :todo/tag* "a") (?t :todo/meta* {"tag" _}))"#;
    const CONCLUDER: &str =
        r#"(deduce (?t :todo/meta* {"tag" "c"}) (?t :todo/title _) (unless (?t :todo/tag* "a")))"#;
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

/// Known limit for milestone 1.1: a collection with a real entry-level
/// cycle (the entry under `"a"` concluded from itself) is analysed whole,
/// so a rule reading the entry under `"b"` and a rule concluding the
/// entry under `"c"` under a negation of what the first concludes are
/// still taken for a cycle. The concluder is set aside and reported in
/// `dialog.rule/quarantined`, the same whichever read comes first, while
/// the recursion on `"a"` still reaches its fixpoint.
#[dialog_common::test]
async fn a_collection_on_a_cycle_still_sets_aside_a_rule_on_other_keys() -> Result<()> {
    const ENTRIES: &str = r#"
(claim (:list/item* {text entity}) :xyz.list.item)
(claim (:todo/title text) :xyz.todo/title)
(claim (:todo/done text) :xyz.todo/done)
(claim (:todo/next entity) :xyz.todo/next)
(assert (list:todos :list/item* {"b" todo:x}))
(assert (list:todos :list/item* {"a" todo:x}))
(assert (todo:x :todo/next todo:z))
(assert (todo:x :todo/title "x"))
(assert (todo:y :todo/title "y"))
"#;
    const RECURSION: &str = r#"(deduce (?l :list/item* {"a" ?r})
      (?l :list/item* {"a" ?x})
      (?x :todo/next ?r))"#;
    let ends: [(&str, &[&str]); 4] = [
        (
            "(select (?t :todo/done ?v))",
            &[r#"(todo:x :todo/done "y")"#],
        ),
        // The concluder set aside, nothing is under "c".
        (r#"(select (?l :list/item* {"c" ?t}))"#, &[]),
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
            ],
        ),
    ];
    let mut set_aside: Option<String> = None;
    for (first, _) in ends {
        let mut notebook = installed(ENTRIES, &[RECURSION, READ_B, CONCLUDE_C]).await?;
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

/// A live query over a collection whose entries a loop of rules derives
/// answers what a fresh read of it does after each write. A fact of another
/// relation that a rule beside the loop reads (`by/from`) is no entry, and
/// neither is one of a domain whose name begins with the collection's.
#[dialog_common::test]
async fn a_live_read_of_entries_on_a_loop_holds_no_fact_of_another_relation() -> Result<()> {
    let claims = r#"
(claim (:doc/note* {text text}) :xyz.note)
(claim (:doc/up entity) :xyz.doc/up)
(claim (:by/from text) :xyz.by/from)
(claim (:near/from text) :xyz.note-by/from)
"#;
    let inherited = r#"
(deduce (?d :doc/note* {"a" ?t})
  (?d :doc/up ?u)
  (?u :doc/note* {"a" ?t}))
"#;
    let every_inherited = r#"
(deduce (?d :doc/note* {?k ?t})
  (?d :doc/up ?u)
  (?u :doc/note* {?k ?t}))
"#;
    let from = r#"(deduce (?d :doc/note* {"c" ?t}) (?d :by/from ?t))"#;
    let near = r#"(deduce (?d :doc/note* {"e" ?t}) (?d :near/from ?t))"#;
    let writes = [
        r#"(assert (doc:1 :by/from "yes"))"#,
        r#"(assert (doc:2 :doc/note* {"a" "open"}))"#,
        "(assert (doc:1 :doc/up doc:2))",
        r#"(assert (doc:2 :near/from "near"))"#,
        r#"(assert (doc:2 :doc/note* {"b" "own"}))"#,
        r#"(assert (doc:2 :by/from "no"))"#,
    ];

    for inherited in [inherited, every_inherited] {
        let mut notebook = installed(claims, &[inherited, from, near]).await?;
        let query = notebook.select("(select (?d :doc/note* {?k ?t}))")?;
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
            let (held, read) = (rows(live.results())?, rows(fresh.results())?);
            assert_eq!(held, read, "after {write}, under {inherited}");
            keys.extend(held);
        }
        assert!(
            keys.iter().any(|row| row.contains("yes"))
                && keys.iter().any(|row| row.contains("open")),
            "the rules derive entries: {keys:?}"
        );
    }
    Ok(())
}

/// The same where one entry of the collection is elected: `"top"` by `max`,
/// among what two rules derive of it and what is stored, beside an entry a
/// loop of rules derives. The live query moves to another winner as the
/// greatest comes and goes, and holds what a fresh read answers.
#[dialog_common::test]
async fn a_live_read_of_entries_moves_with_the_one_elected_beside_a_loop() -> Result<()> {
    let claims = r#"
(claim (:doc/rank {text any}) :xyz.rank)
(claim (:doc/up entity) :xyz.doc/up)
(claim (:by/score* integer) :xyz.by/score)
(claim (:by/bonus* integer) :xyz.by/bonus)
"#;
    let rules = [
        r#"(deduce (?d :doc/rank {"a" ?n}) (?d :doc/up ?u) (?u :doc/rank {"a" ?n}))"#,
        r#"(deduce (?d :doc/rank {"top" {:at (max ?n)}}) (?d :by/score* ?n))"#,
        r#"(deduce (?d :doc/rank {"top" {:at ?n}}) (?d :by/bonus* ?n))"#,
    ];
    let top = |of: &str, is: i32| format!(r#"({of} :doc/rank {{"top" {{:at {is}}}}})"#);
    let writes = [
        ("(assert (doc:1 :by/score* 3))", Some(3)),
        ("(assert (doc:1 :by/bonus* 7))", Some(7)),
        (r#"(assert (doc:2 :doc/rank {"a" 1}))"#, Some(7)),
        ("(assert (doc:1 :doc/up doc:2))", Some(7)),
        ("(assert (doc:1 :by/score* 9))", Some(9)),
        (r#"(assert (doc:1 :doc/rank {"top" {:at 8}}))"#, Some(9)),
        ("(retract (doc:1 :by/score* 9))", Some(8)),
        (r#"(retract (doc:1 :doc/rank {"top" {:at 8}}))"#, Some(7)),
        ("(retract (doc:1 :by/bonus* 7))", Some(3)),
        ("(retract (doc:1 :by/score* 3))", None),
    ];
    for select in [
        "(select (?d :doc/rank {?k ?n}))",
        r#"(select (?d :doc/rank {"top" ?n}))"#,
    ] {
        let mut notebook = installed(claims, &rules).await?;
        let query = notebook.select(select)?;
        let mut live = notebook.branch.subscribe(query.select.clone());
        live.poll(&notebook.operator).await?;
        for (write, elected) in writes {
            submitted(&mut notebook, write).await?;
            live.poll(&notebook.operator).await?;
            let held: BTreeSet<String> = live
                .results()
                .iter()
                .map(|row| Ok(query.row(row)?.to_string()))
                .collect::<Result<_>>()?;
            let read: BTreeSet<String> =
                answers(&mut notebook, select).await?.into_iter().collect();
            assert_eq!(held, read, "after {write}: {select}");
            let tops: Vec<_> = held.iter().filter(|row| row.contains("top")).collect();
            assert_eq!(
                tops,
                elected
                    .map(|is| top("doc:1", is))
                    .iter()
                    .collect::<Vec<_>>(),
                "after {write}: {select}"
            );
        }
    }
    Ok(())
}
