//! Rules among the entries of one keyed collection answer as the same rules
//! among relations of their own do. A collection some entries of which are on a
//! loop is evaluated as one, unless that costs a rule: then each loop of its
//! entries is evaluated apart, and a rule is set aside only for a loop its own
//! entry is on.

use anyhow::{Result, ensure};
use dialog_notation::Step;
use dialog_repository::Download;
use std::collections::BTreeSet;

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The names the entries, or the relations, of a program go by.
const KEYS: [&str; 5] = ["a", "b", "c", "d", "e"];

/// How a program spells what it reads and concludes: `(?p @a ?t)` is the
/// entry at `"a"`, or the relation `a`, and `(?p @? ?t)` the entry at `?k`,
/// or each relation in turn with its name for `?k`.
#[derive(Clone, Copy, Debug)]
enum Spelling {
    /// As the entries of one keyed collection.
    Entries,
    /// As a relation each.
    Relations,
}

/// A program: what its entries hold, and its forms, submitted in turn.
struct Program {
    /// `"*"` where an entry holds many values, and nothing where it holds one.
    star: &'static str,
    forms: &'static [&'static str],
}

impl Program {
    fn claims(spelling: Spelling) -> String {
        let own = match spelling {
            Spelling::Entries => "(concept :k/s :the app.ks :as {text text})".to_string(),
            Spelling::Relations => KEYS
                .map(|key| format!("(concept :n/{key} :the app.n/{key} :as text)"))
                .join(" "),
        };
        format!(
            "{own} (concept :r/up :the app.r/up :as entity) (concept :r/from :the app.r/from :as text)
             (concept :r/key :the app.r/key :as text)
             (concept :r/base :the app.r/base :as text) (concept :r/tag :the app.r/tag :as text)"
        )
    }

    /// `text` spelled so.
    fn spelled(&self, spelling: Spelling, text: &str) -> String {
        if text.contains("@?") && matches!(spelling, Spelling::Relations) {
            let each = KEYS.map(|key| {
                let named = text.replace("@?", &format!("@{key}"));
                self.spelled(spelling, &named.replace("?k", &format!("\"{key}\"")))
            });
            return each.join(" ");
        }
        let star = self.star;
        let mut spelled = String::new();
        let mut rest = text;
        while let Some(at) = rest.find('@') {
            let (key, value) = rest[at + 1..].split_at(1);
            let end = value.find(')').expect("a pattern is closed");
            let (value, after) = value.split_at(end);
            // The layer a pattern names stands outside of the entry.
            let (value, layer) = value.split_at(value.find(" :in").unwrap_or(value.len()));
            spelled.push_str(&rest[..at]);
            spelled.push_str(&match (spelling, key) {
                (Spelling::Entries, "?") => format!(":k/s{star} {{?k{value}}}{layer}"),
                (Spelling::Entries, key) => format!(":k/s{star} {{\"{key}\"{value}}}{layer}"),
                (Spelling::Relations, key) => format!(":n/{key}{star}{value}{layer}"),
            });
            rest = after;
        }
        spelled + rest
    }

    /// What `notebook` answers of each key, then of the collection whole.
    async fn answers(&self, spelling: Spelling, notebook: &mut Notebook) -> Result<Vec<Rows>> {
        let (mut named, mut whole) = (Rows::new(), Rows::new());
        for who in ["p:1", "p:2", "p:3"] {
            for (layer, within) in [("", ""), (" :in :session", " in the session")] {
                for key in KEYS {
                    let select = format!("(select ({who} @{key} ?t{layer}))");
                    let select = self.spelled(spelling, &select);
                    for row in notebook.submit(&select).await?.0 {
                        let value = texts(&row).pop().unwrap_or_default();
                        named.insert(format!("{who} {key} {value}{within}"));
                    }
                }
                if matches!(spelling, Spelling::Entries) {
                    let select = format!("(select ({who} @? ?t{layer}))");
                    let select = self.spelled(spelling, &select);
                    for row in notebook.submit(&select).await?.0 {
                        whole.insert(format!("{who} {}{within}", texts(&row).join(" ")));
                    }
                }
            }
        }
        Ok(match spelling {
            Spelling::Entries => vec![named, whole],
            Spelling::Relations => vec![named.clone(), named],
        })
    }

    /// The program answers alike in both spellings after each of its forms;
    /// a query kept over the entries holds what one asked afresh does; and a
    /// peer that pulls the program answers it as its author does. Gives what
    /// the last form leaves.
    async fn agrees(&self) -> Result<Rows> {
        let (mut entries, mut pulled) = Notebook::open_two().await?;
        let mut relations = Notebook::open().await?;
        entries.submit(&Self::claims(Spelling::Entries)).await?;
        relations.submit(&Self::claims(Spelling::Relations)).await?;
        let mut queries =
            vec![entries.select(&self.spelled(Spelling::Entries, "(select (?p @? ?t))"))?];
        for key in KEYS {
            let select = format!("(select (?p @{key} ?t))");
            queries.push(entries.select(&self.spelled(Spelling::Entries, &select))?);
        }
        let mut kept = Vec::new();
        for query in &queries {
            let mut subscription = entries.branch.subscribe(query.select.clone());
            subscription.poll(&entries.operator).await?;
            kept.push(subscription);
        }
        let mut last = Rows::new();
        for form in self.forms {
            for (notebook, spelling) in [
                (&mut entries, Spelling::Entries),
                (&mut relations, Spelling::Relations),
            ] {
                let (_, said) = notebook.submit(&self.spelled(spelling, form)).await?;
                // A second rule for a name is told of: every one of these is meant.
                let said: Vec<_> = (said.into_iter())
                    .filter(|said| !said.message.contains("already has a rule"))
                    .collect();
                ensure!(said.is_empty(), "{form}, {spelling:?}: {said:?}");
            }
            let expected = self.answers(Spelling::Relations, &mut relations).await?;
            let answered = self.answers(Spelling::Entries, &mut entries).await?;
            assert_eq!(answered, expected, "after {form}");
            for (query, kept) in queries.iter().zip(&mut kept) {
                kept.poll(&entries.operator).await?;
                let mut afresh = entries.branch.subscribe(query.select.clone());
                afresh.poll(&entries.operator).await?;
                let rows = |rows: Vec<String>| rows.into_iter().collect::<BTreeSet<_>>();
                assert_eq!(
                    rows(
                        kept.results()
                            .iter()
                            .map(|row| format!("{row:?}"))
                            .collect()
                    ),
                    rows(
                        afresh
                            .results()
                            .iter()
                            .map(|row| format!("{row:?}"))
                            .collect()
                    ),
                    "a kept query, after {form}"
                );
            }
            last = answered.into_iter().next().unwrap_or_default();
        }
        pulled.submit(&Self::claims(Spelling::Entries)).await?;
        pulled
            .branch
            .set_upstream(&entries.branch)
            .perform(&pulled.operator)
            .await?;
        pulled
            .branch
            .pull(Download::MinimalRanges)
            .perform(&pulled.operator)
            .await?;
        assert_eq!(
            self.answers(Spelling::Entries, &mut pulled).await?,
            self.answers(Spelling::Entries, &mut entries).await?,
            "a peer's replica"
        );
        Ok(last)
    }
}

type Rows = BTreeSet<String>;

/// The texts `row` writes: a key, where it is of the collection, and a value.
fn texts(row: &str) -> Vec<String> {
    let written = row.split('"').skip(1).step_by(2);
    written.map(str::to_string).collect()
}

fn rows<const N: usize>(rows: [&str; N]) -> Rows {
    rows.map(str::to_string).into()
}

/// `"d"` is decided by what the loop of `"a"` settles on, not by a value
/// inherited into it that its own later one displaces.
#[dialog_common::test]
async fn it_reads_a_loop_once_it_is_settled() -> Result<()> {
    let program = Program {
        star: "",
        forms: &[
            "(rule (deduce (?p @a ?t)) (?p :r/up ?u) (?u @a ?t))",
            "(rule (deduce (?p @d \"yes\")) (?p @a \"open\"))",
            "(assert (p:2 @a \"open\"))",
            "(assert (p:1 :r/up p:2))",
            "(assert (p:1 @a \"shut\"))",
            "(assert (p:3 :r/up p:2))",
            "(retract (p:1 @a \"shut\"))",
            "(assert (p:1 @a \"shut\"))",
        ],
    };
    assert_eq!(
        program.agrees().await?,
        rows([
            "p:1 a shut",
            "p:2 a open",
            "p:2 d yes",
            "p:3 a open",
            "p:3 d yes"
        ])
    );
    Ok(())
}

/// The entry a loop starts from is settled before the loop runs.
#[dialog_common::test]
async fn it_settles_what_a_loop_starts_from() -> Result<()> {
    let program = Program {
        star: "",
        forms: &[
            "(rule (deduce (?p @b ?t)) (?p :r/from ?t))",
            "(rule (deduce (?p @a \"yes\")) (?p @b \"open\"))",
            "(rule (deduce (?p @a ?t)) (?p :r/up ?u) (?u @a ?t))",
            "(assert (p:1 :r/up p:2))",
            "(assert (p:2 :r/from \"open\"))",
            "(assert (p:2 @b \"shut\"))",
            "(assert (p:3 :r/up p:1))",
            "(assert (p:3 :r/from \"open\"))",
        ],
    };
    assert_eq!(
        program.agrees().await?,
        rows(["p:2 b shut", "p:3 a yes", "p:3 b open"])
    );
    Ok(())
}

/// `"b"` is between the loops of `"a"` and `"c"`, and on neither.
#[dialog_common::test]
async fn it_settles_an_entry_between_two_loops() -> Result<()> {
    let program = Program {
        star: "",
        forms: &[
            "(rule (deduce (?p @c ?t)) (?p :r/up ?u) (?u @c ?t))",
            "(rule (deduce (?p @c ?t)) (?p @b ?t))",
            "(rule (deduce (?p @b \"yes\")) (?p @a \"open\"))",
            "(rule (deduce (?p @a ?t)) (?p :r/up ?u) (?u @a ?t))",
            "(assert (p:2 @a \"open\"))",
            "(assert (p:1 :r/up p:2))",
            "(assert (p:1 @a \"shut\"))",
            "(assert (p:3 :r/up p:1))",
            "(retract (p:1 @a \"shut\"))",
        ],
    };
    program.agrees().await?;
    Ok(())
}

/// Two entries that read each other are on one loop, and a third that reads
/// itself is on another.
#[dialog_common::test]
async fn it_runs_the_loops_of_a_collection_apart() -> Result<()> {
    let program = Program {
        star: "",
        forms: &[
            "(rule (deduce (?p @a ?t)) (?p :r/up ?u) (?u @b ?t))",
            "(rule (deduce (?p @b ?t)) (?p @a ?t))",
            "(rule (deduce (?p @c ?t)) (?p :r/up ?u) (?u @c ?t))",
            "(assert (p:1 :r/up p:2))",
            "(assert (p:3 :r/up p:1))",
            "(assert (p:2 @b \"open\"))",
            "(assert (p:2 @c \"shut\"))",
            "(assert (p:1 @c \"open\"))",
            "(retract (p:2 @b \"open\"))",
        ],
    };
    program.agrees().await?;
    Ok(())
}

/// A rule concluding entries at a key it binds stands beside a loop, and
/// feeds it.
#[dialog_common::test]
async fn it_reads_entries_concluded_at_any_key_beside_a_loop() -> Result<()> {
    let program = Program {
        star: "",
        forms: &[
            "(rule (deduce (?p @? ?t)) (?p :r/key* ?k) (?p :r/from ?t))",
            "(rule (deduce (?p @a ?t)) (?p :r/up ?u) (?u @a ?t))",
            "(rule (deduce (?p @d \"yes\")) (?p @a \"open\"))",
            "(assert (p:1 :r/up p:2))",
            "(assert (p:2 :r/key* \"a\"))",
            "(assert (p:2 :r/key* \"c\"))",
            "(assert (p:2 :r/from \"open\"))",
            "(assert (p:1 @a \"shut\"))",
            "(assert (p:3 :r/up p:2))",
        ],
    };
    program.agrees().await?;
    Ok(())
}

/// A collection of many values read at every key by a rule that concludes
/// at every key is one loop, which the entries at text keys feed.
#[dialog_common::test]
async fn it_runs_a_loop_over_every_key() -> Result<()> {
    let program = Program {
        star: "*",
        forms: &[
            "(rule (deduce (?p @? ?t)) (?p :r/up ?u) (?u @? ?t))",
            "(rule (deduce (?p @b ?t)) (?p @a ?t))",
            "(rule (deduce (?p @c ?t)) (?p :r/from ?t))",
            "(assert (p:1 :r/up p:2))",
            "(assert (p:3 :r/up p:1))",
            "(assert (p:2 @a \"open\"))",
            "(assert (p:2 @a \"shut\"))",
            "(assert (p:1 :r/from \"yes\"))",
            "(retract (p:2 @a \"open\"))",
        ],
    };
    program.agrees().await?;
    Ok(())
}

/// A rule of every key that rewrites what the entry at that key holds is a
/// loop over every key, and an entry only stored, which no rule names, is on
/// it: a read of that entry by its key answers what a read of the collection
/// whole does.
#[dialog_common::test]
async fn it_reads_an_entry_no_rule_names_by_a_loop_over_every_key() -> Result<()> {
    for star in ["", "*"] {
        for forms in [
            &[
                "(rule (deduce (?p @? \"yes\")) (?p @? \"open\"))",
                "(assert (p:1 @c \"open\"))",
                "(assert (p:2 @a \"shut\"))",
            ],
            &[
                "(assert (p:1 @c \"open\"))",
                "(assert (p:2 @a \"shut\"))",
                "(rule (deduce (?p @? \"yes\")) (?p @? \"open\"))",
            ],
        ] {
            let answered = Program { star, forms }.agrees().await?;
            for row in ["p:1 c yes", "p:2 a shut"] {
                ensure!(answered.contains(row), "{star}: {row} in {answered:?}");
            }
        }
    }
    Ok(())
}

/// A rule deciding `"d"` by a value of `"a"` that rests on `"d"` is on a loop
/// of the two, and no rewrite of the entry it concludes: from a peer it is set
/// aside, as one between two relations is, and the rest answers.
#[dialog_common::test]
async fn it_sets_aside_a_decision_between_two_entries_on_a_loop() -> Result<()> {
    let mut left = Vec::new();
    for spelling in [Spelling::Entries, Spelling::Relations] {
        let program = Program {
            star: "",
            forms: &[],
        };
        let mut notebook = Notebook::open().await?;
        notebook.submit(&Program::claims(spelling)).await?;
        for form in [
            "(assert (p:1 @a \"open\"))",
            "(assert (p:1 @c \"shut\"))",
            "(rule (deduce (?p @a ?t)) (?p @d ?t))",
            "(rule (deduce (?p @d \"yes\")) (?p @a \"open\"))",
        ] {
            notebook.lands(&program.spelled(spelling, form)).await?;
        }
        let aside = "(concept :rule/quarantined :the dialog.rule/quarantined :as entity)
                     (select (?r :rule/quarantined* ?c))";
        assert_eq!(notebook.submit(aside).await?.0.len(), 1, "{spelling:?}");
        left.push(program.answers(spelling, &mut notebook).await?);
    }
    assert_eq!(left[0], left[1]);
    assert_eq!(left[0][0], rows(["p:1 a open", "p:1 c shut"]));
    Ok(())
}

/// Read whole, the collection is on a loop with `:r/tag`, which the rule of
/// `"a"` tests for. By its entries it is on none while `"b"` is not concluded
/// from `"a"`, and every rule answers. Once it is, that rule closes the loop: it
/// is refused, and from a peer set aside, as the one installed last, and no other.
#[dialog_common::test]
async fn it_sets_a_rule_aside_for_a_loop_of_the_entries_alone() -> Result<()> {
    let tests = "(rule (deduce (?p @a ?t)) (?p :r/base* ?t) (unless (?p :r/tag* ?t)))";
    let tags = "(rule (deduce (?p :r/tag* ?t)) (?p @b ?t))";
    let closes = "(rule (deduce (?p @b ?t)) (?p @a ?t))";
    let beside = "(rule (deduce (?p @c ?t)) (?p @a ?t))";
    let within = "(rule (deduce (?p @d ?t)) (?p :r/up ?u) (?u @d ?t))";
    for (last, gone, left) in [
        (beside, None, vec!["p:1 a x", "p:1 c x"]),
        (within, None, vec!["p:1 a x"]),
        (closes, Some(closes), vec!["p:1 a x"]),
    ] {
        for order in [[tests, tags, last], [tags, tests, last]] {
            for spelling in [Spelling::Entries, Spelling::Relations] {
                let program = Program {
                    star: "*",
                    forms: &[],
                };
                let mut notebook = Notebook::open().await?;
                notebook.submit(&Program::claims(spelling)).await?;
                for form in [
                    "(assert (p:1 :r/base* \"x\"))",
                    "(assert (p:2 :r/base* \"y\"))",
                    "(assert (p:2 @b \"y\"))",
                ]
                .into_iter()
                .chain(order)
                {
                    notebook.lands(&program.spelled(spelling, form)).await?;
                }
                let aside = "(concept :rule/quarantined :the dialog.rule/quarantined :as entity)
                     (select (?r :rule/quarantined* _))";
                let aside = notebook.submit(aside).await?.0;
                let gone: Vec<String> = (gone.into_iter())
                    .flat_map(|rule| {
                        let checked = notebook.check(&program.spelled(spelling, rule));
                        let steps = checked.steps().iter();
                        let rules = steps.filter_map(|step| match step {
                            Step::Deduce(rule) => Some(rule.this().to_string()),
                            _ => None,
                        });
                        rules.collect::<Vec<_>>()
                    })
                    .collect();
                assert_eq!(
                    aside.len(),
                    gone.len(),
                    "{order:?}, {spelling:?}: {aside:?}"
                );
                for (said, rule) in aside.iter().zip(&gone) {
                    assert!(
                        said.contains(rule.as_str()),
                        "{order:?}: {said}, not {rule}"
                    );
                }
                let answers = program.answers(spelling, &mut notebook).await?;
                let mut expected = rows(["p:2 b y"]);
                expected.extend(left.iter().map(|row| row.to_string()));
                assert_eq!(answers[0], expected, "{order:?}, {spelling:?}");
                assert_eq!(answers[1], expected, "{order:?}, {spelling:?}, whole");
                let tagged = notebook.submit("(select (?p :r/tag* ?t))").await?.0;
                assert_eq!(tagged.len(), 1, "{order:?}, {spelling:?}: {tagged:?}");
            }
        }
    }
    Ok(())
}

/// A loop of an entry whose rule binds the layer it reads and concludes in
/// runs as a loop of a relation does, from an entry of the primary layer as
/// from one of the session's.
#[dialog_common::test]
async fn it_runs_a_loop_that_binds_its_layer() -> Result<()> {
    for star in ["", "*"] {
        let program = Program {
            star,
            forms: &[
                "(assert (p:2 :r/up p:1))",
                "(assert (p:3 :r/up p:2))",
                "(assert (p:1 @a \"open\"))",
                "(assert (p:1 :r/from \"shut\"))",
                "(rule (deduce (?p @a ?t :in ?l)) (?p :r/up ?u) (?u @a ?t :in ?l))",
                "(rule (deduce (?p @a ?t :in :session)) (?p :r/from ?t))",
                "(rule (deduce (?p @b ?t)) (?p @a ?t :in :session))",
                "(rule (deduce (?p @c ?t :in ?l)) (?p @b ?t :in ?l) (?p @a ?t :in :session))",
            ],
        };
        let answered = program.agrees().await?;
        for row in ["p:3 a open", "p:3 a shut in the session", "p:3 b shut"] {
            ensure!(answered.contains(row), "{star}: {row} in {answered:?}");
        }
    }
    Ok(())
}

/// One of every key that binds its layer runs as the same loop of each
/// relation does.
#[dialog_common::test]
async fn it_runs_a_loop_over_every_key_that_binds_its_layer() -> Result<()> {
    let program = Program {
        star: "*",
        forms: &[
            "(assert (p:2 :r/up p:1))",
            "(assert (p:3 :r/up p:2))",
            "(assert (p:1 @a \"open\"))",
            "(assert (p:1 :r/from \"shut\"))",
            "(rule (deduce (?p @? ?t :in ?l)) (?p :r/up ?u) (?u @? ?t :in ?l))",
            "(rule (deduce (?p @b ?t :in :session)) (?p :r/from ?t))",
            "(rule (deduce (?p @c ?t :in ?l)) (?p @b ?t :in ?l))",
        ],
    };
    let answered = program.agrees().await?;
    for row in [
        "p:3 a open",
        "p:3 b shut in the session",
        "p:3 c shut in the session",
    ] {
        ensure!(answered.contains(row), "{row} in {answered:?}");
    }
    Ok(())
}

/// One query that reads a collection whole in two layers finds in each what a
/// query of that layer alone does, of the entries on a loop and of those on
/// none.
#[dialog_common::test]
async fn it_reads_the_entries_beside_a_loop_by_the_layer_of_each_read() -> Result<()> {
    let program = Program {
        star: "*",
        forms: &[
            "(assert (p:2 :r/up p:1))",
            "(assert (p:1 @a \"open\"))",
            "(assert (p:1 :r/from \"shut\"))",
            "(rule (deduce (?p @a ?t)) (?p :r/up ?u) (?u @a ?t))",
            "(rule (deduce (?p @b ?t)) (?p :r/from ?t))",
            "(rule (deduce (?p @c ?t :in :session)) (?p :r/from ?t))",
        ],
    };
    let mut notebook = Notebook::open().await?;
    notebook.submit(&Program::claims(Spelling::Entries)).await?;
    for form in program.forms {
        let form = program.spelled(Spelling::Entries, form);
        notebook.submit(&form).await?;
    }
    let kept = "(?p :k/s* {?k ?v} :in memory:)";
    let session = "(?q :k/s* {?j ?w} :in :session)";
    let every = "(?r :k/s* {?i ?x} :in ?l)";
    let mut alone = Vec::new();
    for read in [kept, session, every] {
        let (rows, _) = notebook.submit(&asking(read)).await?;
        alone.push(rows.len());
    }
    assert_eq!(
        alone,
        [3, 1, 4],
        "a of two things and b, c, and all of them"
    );
    // A rule concludes what both reads found, since a select answers with the
    // rows of its first read alone.
    let every = "(?q :k/s* {?j ?w} :in ?l)";
    let stored = "(?q :k/s* {?j ?w} :in memory:)";
    let held = "(?p :k/s* {?k ?v} :in :session)";
    notebook
        .submit("(concept :r/two :the app.r/two :as any)")
        .await?;
    for (nth, (one, other, rows)) in [
        (kept, session, 3),
        (held, stored, 3),
        (session, kept, 3),
        (kept, every, 12),
        (every, kept, 12),
        (held, every, 4),
    ]
    .into_iter()
    .enumerate()
    {
        let deduce = format!("(?p :r/two* [{nth} ?k ?v ?q ?j ?w])");
        notebook
            .submit(&format!("(rule (deduce {deduce}) {one} {other})"))
            .await?;
        let (found, _) = notebook.submit(&asking(&deduce)).await?;
        assert_eq!(found.len(), rows, "{one} {other}: {found:?}");
    }
    Ok(())
}
