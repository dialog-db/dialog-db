//! `(max ?v)` and `(min ?v)` rank every value a relation holds, stored and
//! derived, where a rule concludes into the relation as well (#1487). The
//! stored ones were read as the newest alone. Run on the volatile and the
//! filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::apply::Writer;
use dialog_notation::live::Live;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "(concept :c/n :the mx.c/n :as integer) (concept :k/r :the mx.k/r :as integer)
(concept :o/m :the mx.o/m :as integer) (concept :o/none :the mx.o/none :as entity)";

const RULE: &str = "(rule (deduce (?x :k/r* ?v)) (?x :c/n* ?v))";

/// Every order of three values.
const ORDERS: [[i64; 3]; 6] = [
    [0, 3, 5],
    [0, 5, 3],
    [3, 0, 5],
    [3, 5, 0],
    [5, 0, 3],
    [5, 3, 0],
];

/// What picks, and the select that asks it for the value `V` of `p:1`.
fn readers(pick: &str) -> [(String, &'static str); 3] {
    [
        (
            format!("(rule (deduce (?x :o/m* ?v)) (?x :k/r* ?each) (?v = ({pick} ?each)))"),
            "(select (?x :o/m* ?v))",
        ),
        (
            format!(
                "(concept :o/c :the mx.o/c :as {{:at integer}})
                     (rule (deduce (?x :o/c {{:at ?v}})) (?x :k/r* ?each) (?v = ({pick} ?each)))"
            ),
            "(select (?x :o/c {:at ?v}))",
        ),
        (
            format!(
                "(concept :o/c :the mx.o/c :as {{:at any}})
                     (rule (deduce (?x :o/c {{:at ({pick} ?v)}})) (?x :k/r* ?v))"
            ),
            "(select (?x :o/c {:at ?v}))",
        ),
    ]
}

fn answer(select: &str, value: i64) -> Vec<String> {
    vec![match select.contains(":o/c") {
        true => format!("(p:1 :o/c {{:at {value}}})"),
        false => format!("(p:1 :o/m* {value})"),
    }]
}

/// Three values stored, one commit each and in every order, the rule
/// giving none, one between them or one beyond them.
#[dialog_common::test]
async fn it_ranks_every_stored_value_in_any_order() -> Result<()> {
    for (pick, stored) in [("max", 5), ("min", 0)] {
        for (reader, select) in readers(pick) {
            for order in ORDERS {
                for (derived, expected) in [
                    (None, stored),
                    (Some(2), stored),
                    (Some(9), if pick == "max" { 9 } else { stored }),
                    (Some(-1), if pick == "min" { -1 } else { stored }),
                ] {
                    let mut notebook = Notebook::open().await?;
                    notebook
                        .submit(&format!("{CLAIMS} {RULE} {reader}"))
                        .await?;
                    if let Some(derived) = derived {
                        notebook
                            .submit(&format!("(assert (p:1 :c/n* {derived}))"))
                            .await?;
                    }
                    for value in order {
                        notebook
                            .submit(&format!("(assert (p:1 :k/r* {value}))"))
                            .await?;
                    }
                    assert_eq!(
                        notebook.submit(select).await?.0,
                        answer(select, expected),
                        "{reader}: {order:?} stored, {derived:?} derived"
                    );
                }
            }
        }
    }
    Ok(())
}

/// Values in the branch and in the session: a read naming no layer ranks
/// the branch's, one naming the session ranks the session's, and one over
/// every layer ranks them all, as each does where no rule concludes into
/// the relation.
#[dialog_common::test]
async fn it_ranks_the_values_of_the_layers_a_read_names() -> Result<()> {
    for (branch, session) in [([5, 0], [3, 1]), ([3, 1], [5, 0]), ([0, 5], [1, 3])] {
        let greatest = |values: &[i64]| values.iter().copied().max().expect("two values");
        let least = |values: &[i64]| values.iter().copied().min().expect("two values");
        let all = [branch, session].concat();
        for (layer, among) in [
            ("", branch.as_slice()),
            (" :in :session", session.as_slice()),
            (" :in _", all.as_slice()),
        ] {
            for (pick, expected) in [("max", greatest(among)), ("min", least(among))] {
                for rule in ["", RULE] {
                    let mut notebook = Notebook::open().await?;
                    notebook
                        .submit(&format!(
                            "{CLAIMS} {rule}
                             (rule (deduce (?x :o/m* ?v)) (?x :k/r* ?each{layer}) (?v = ({pick} ?each)))"
                        ))
                        .await?;
                    for (values, layer) in [(branch, ""), (session, " :in :session")] {
                        for value in values {
                            notebook
                                .submit(&format!("(assert (p:1 :k/r* {value}{layer}))"))
                                .await?;
                        }
                    }
                    assert_eq!(
                        notebook.submit("(select (?x :o/m* ?v))").await?.0,
                        answer("", expected),
                        "{pick}{layer}: {branch:?} in the branch, {session:?} in the session, \
                         rule {rule:?}"
                    );
                }
            }
        }
    }
    Ok(())
}

/// Two branches store values apart; merged, each value is ranked.
#[dialog_common::test]
async fn it_ranks_the_values_of_a_merge() -> Result<()> {
    for (ours, theirs) in [([5, 0], [3, 1]), ([3, 1], [5, 0])] {
        let (mut main, mut other) = Notebook::open_two().await?;
        let reader = &readers("max")[0].0;
        main.submit(&format!("{CLAIMS} {RULE} {reader}")).await?;
        other.submit(&format!("{CLAIMS} {RULE} {reader}")).await?;
        for value in ours {
            main.submit(&format!("(assert (p:1 :k/r* {value}))"))
                .await?;
        }
        for value in theirs {
            other
                .submit(&format!("(assert (p:1 :k/r* {value}))"))
                .await?;
        }
        main.branch
            .set_upstream(&other.branch)
            .perform(&main.operator)
            .await?;
        main.branch
            .pull(dialog_repository::Download::MinimalRanges)
            .perform(&main.operator)
            .await?;
        main.branch.refresh(&main.operator).await?;
        assert_eq!(
            main.submit("(select (?x :o/m* ?v))").await?.0,
            answer("", 5),
            "{ours:?} here, {theirs:?} there"
        );
    }
    Ok(())
}

/// Kept live, the pick follows each write and each retraction, and so does
/// an `unless` over it.
async fn follows<E: Writer>(mut notebook: Notebook<E>) -> Result<()> {
    let program = format!(
        "{CLAIMS} {RULE} {}
         (rule (deduce (?x :o/none ?x)) (?x :c/n* _) (unless (?x :o/m* 5)))",
        readers("max")[0].0
    );
    notebook.submit(&program).await?;
    let mut reader = Notebook::open().await?;
    reader.submit(&program).await?;
    let selects = ["(select (?x :o/m* ?v))", "(select (?x :o/none ?y))"];
    let mut live = Vec::new();
    for select in selects {
        let query = reader.select(select)?;
        live.push((
            Live::new(notebook.branch.clone()).standing(&query)?,
            Vec::<String>::new(),
        ));
    }
    let none = vec!["(p:1 :o/none p:1)"];
    for (write, greatest, without) in [
        ("(assert (p:1 :c/n* 2))", Some(2), none.clone()),
        ("(assert (p:1 :k/r* 3))", Some(3), none.clone()),
        ("(assert (p:1 :k/r* 5))", Some(5), vec![]),
        ("(assert (p:1 :k/r* 0))", Some(5), vec![]),
        ("(retract (p:1 :k/r* 5))", Some(3), none.clone()),
        ("(retract (p:1 :k/r* 3))", Some(2), none.clone()),
        ("(retract (p:1 :c/n* 2))", Some(0), vec![]),
        ("(retract (p:1 :k/r* 0))", None, vec![]),
    ] {
        notebook.submit(write).await?;
        let greatest = greatest.map_or(Vec::new(), |value| answer("", value));
        let expected = [
            greatest,
            without.into_iter().map(str::to_string).collect::<Vec<_>>(),
        ];
        for ((select, expected), (live, held)) in selects.iter().zip(expected).zip(&mut live) {
            assert_eq!(notebook.submit(select).await?.0, expected, "after {write}");
            if let Some(rows) = live.poll(&notebook.operator).await? {
                *held = rows.iter().map(ToString::to_string).collect();
                held.sort();
            }
            assert_eq!(*held, expected, "{select} live, after {write}");
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_follows_every_stored_value_on_a_volatile_branch() -> Result<()> {
    follows(Notebook::open().await?).await
}

/// Native only: the filesystem provider is not built for the web, where
/// `it_follows_every_stored_value_on_a_volatile_branch` covers the same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_follows_every_stored_value_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, branch) = support::filesystem::branch(root.path()).await?;
    follows(Notebook::on(session, branch)?).await
}

#[cfg(not(target_arch = "wasm32"))]
mod support {
    pub mod filesystem;
}
