//! A rule that picks, `(max ?t)` in its head, beside a rule of an entry of a
//! keyed collection, and one that is on a loop of rules. The first picks among
//! what its own body finds, whatever other entries are derived. The second
//! reads what it is still picking, so it is set aside and reported, and what
//! is off the loop answers as before.
//!
//! The rules arrive each in a commit, all in one, and as another replica's.

use anyhow::Result;
use dialog_repository::{Branch, Download};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = r#"
(concept :e/at :the xyz.e/at :as integer)
(concept :p/lo :the xyz.p/lo :as integer)
(concept :app/best :the xyz.best :as {text integer})
(concept :app/top :the xyz.app/top :as integer)
(concept :rule/quarantined :the dialog.rule/quarantined :as entity)
"#;

/// Not in their order, so that the newest is neither the greatest nor the
/// least.
const FACTS: [&str; 5] = [
    "(assert (p:1 :e/at* 1))",
    "(assert (p:1 :e/at* 5))",
    "(assert (p:1 :e/at* 3))",
    "(assert (p:1 :p/lo 7))",
    r#"(assert (p:1 :app/best* {"w" 4}))"#,
];

/// A rule of another entry of the collection.
const BESIDE: &str = r#"(rule (deduce (?p :app/best* {"v" ?t})) (?p :p/lo ?t))"#;

/// How the rules reach the replica.
#[derive(Clone, Copy, Debug)]
enum Arrival {
    Each,
    Together,
    /// Every other one written on another replica, and pulled.
    Pulled,
}

async fn pull(into: &Notebook, from: &Branch) -> Result<()> {
    into.branch
        .set_upstream(from)
        .perform(&into.operator)
        .await?;
    into.branch
        .pull(Download::MinimalRanges)
        .perform(&into.operator)
        .await?;
    Ok(())
}

/// A replica holding the facts and `rules`, of which one that closes a loop is
/// refused here and lands as a peer's does.
async fn holding(rules: &[&str], arrival: Arrival) -> Result<Notebook> {
    let (mut here, mut there) = Notebook::open_two().await?;
    here.submit(CLAIMS).await?;
    for fact in FACTS {
        here.submit(fact).await?;
    }
    match arrival {
        Arrival::Each => {
            for rule in rules {
                here.lands(rule).await?;
            }
        }
        Arrival::Together => {
            here.lands(&rules.join("\n")).await?;
        }
        Arrival::Pulled => {
            pull(&there, &here.branch).await?;
            there.reopen(&[CLAIMS])?;
            for (at, rule) in rules.iter().enumerate() {
                let on = if at % 2 == 0 { &mut there } else { &mut here };
                on.lands(rule).await?;
            }
            pull(&here, &there.branch).await?;
        }
    }
    Ok(here)
}

/// What `select` answers, and how many rules it says it left out.
async fn read(notebook: &mut Notebook, select: &str) -> Result<(Vec<String>, usize)> {
    let (rows, told) = notebook.submit(select).await?;
    Ok((rows, told.len()))
}

const ARRIVALS: [Arrival; 3] = [Arrival::Each, Arrival::Together, Arrival::Pulled];

const TOP: &str = "(select (?p :app/top ?t))";
const ENTRIES: &str = "(select (?p :app/best* {?k ?t}))";
const ASIDE: &str = "(select (?r :rule/quarantined* ?c))";

/// A rule that reads one entry picks among all its body finds, though another
/// entry of the collection is derived.
#[dialog_common::test]
async fn it_picks_beside_a_rule_of_another_entry() -> Result<()> {
    for (pick, value) in [("max", 5), ("min", 1)] {
        let picks = format!(
            r#"(rule (deduce (?p :app/top ({pick} ?t))) (?p :e/at* ?t) (?p :app/best* {{"w" ?u}}))"#
        );
        for rules in [[picks.as_str(), BESIDE], [BESIDE, picks.as_str()]] {
            for arrival in ARRIVALS {
                let why = format!("{rules:?}, {arrival:?}");
                let mut notebook = holding(&rules, arrival).await?;
                let top = vec![format!("(p:1 :app/top {value})")];
                assert_eq!(read(&mut notebook, TOP).await?, (top, 0), "{why}");
                let entries = [r#"(p:1 :app/best* {"v" 7})"#, r#"(p:1 :app/best* {"w" 4})"#];
                let read = read(&mut notebook, ENTRIES).await?;
                assert_eq!(read, (entries.map(String::from).to_vec(), 0), "{why}");
                assert!(notebook.submit(ASIDE).await?.0.is_empty(), "{why}");
            }
        }
    }
    Ok(())
}

/// A rule that picks among what it concludes, by itself or through an entry
/// another rule concludes from it, puts one rule aside however the rules
/// arrive, and a read through the loop says so. The entries off the loop
/// answer.
#[dialog_common::test]
async fn it_sets_aside_a_pick_on_a_loop() -> Result<()> {
    let itself = vec![
        "(rule (deduce (?p :app/top (max ?t))) (?p :app/top* ?t))",
        BESIDE,
    ];
    let through = vec![
        r#"(rule (deduce (?p :app/top (max ?t))) (?p :app/best* {"q" ?t}))"#,
        r#"(rule (deduce (?p :app/best* {"q" ?t})) (?p :app/top* ?t))"#,
        BESIDE,
    ];
    for rules in [itself, through] {
        let reversed = rules.iter().rev().copied().collect();
        for rules in [rules, reversed] {
            for arrival in ARRIVALS {
                let why = format!("{rules:?}, {arrival:?}");
                let mut notebook = holding(&rules, arrival).await?;
                assert_eq!(read(&mut notebook, TOP).await?, (vec![], 1), "{why}");
                assert_eq!(notebook.submit(ASIDE).await?.0.len(), 1, "{why}");
                for (key, value) in [("v", 7), ("w", 4)] {
                    let select = format!(r#"(select (?p :app/best* {{"{key}" ?t}}))"#);
                    let (rows, _) = read(&mut notebook, &select).await?;
                    let row = format!(r#"(p:1 :app/best* {{"{key}" {value}}})"#);
                    assert_eq!(rows, [row], "{why}");
                }
            }
        }
    }
    Ok(())
}
