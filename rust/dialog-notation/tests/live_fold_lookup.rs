//! A live query that finds things by what a rule folds, a greatest, a least
//! or a count, follows the fold: a fact more gives it another value, and what
//! was found by the one it had is found no longer.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::live::Live;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "(claim :game/score :the app.game/score :as natural)
(claim :game/mark :the app.game/mark :as natural)
(claim :game/result :the app.game/result :as natural)
(claim :prize/at :the app.prize/at :as natural)
(claim :prize/open :the app.prize/open :as natural)";

/// The prizes at the result of some game.
const WON: &str = "(select (?p :prize/at ?n) (?g :game/result* ?n))";
/// The prizes at no game's.
const OPEN: &str = "(select (?p :prize/at ?n) (unless (_ :game/result* ?n)))";

/// Installs `rules`, writes each of `writes`, and after each compares what
/// `read` answers live and anew with what it is to answer then.
async fn follows(rules: &[&str], read: &str, writes: &[(&str, &[&str])]) -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    for rule in rules {
        notebook.submit(rule).await?;
    }
    for prize in ["(prize:1 :prize/at 1)", "(prize:2 :prize/at 2)"] {
        notebook.submit(&format!("(assert {prize})")).await?;
    }
    let env = notebook.operator.clone();
    let mut live = Live::new(notebook.branch.clone()).standing(notebook.select(read)?)?;
    let mut kept = Vec::new();
    for (write, expected) in writes {
        notebook.submit(write).await?;
        if let Some(rows) = live.poll(&env).await? {
            kept = rows.iter().map(ToString::to_string).collect();
            kept.sort();
        }
        let mut anew = notebook.submit(read).await?.0;
        anew.sort();
        assert_eq!(anew, *expected, "anew, {rules:?}, {write}");
        assert_eq!(kept, *expected, "live, {rules:?}, {write}");
    }
    Ok(())
}

const FIRST: &str = "(prize:1 :prize/at 1)";
const SECOND: &str = "(prize:2 :prize/at 2)";

#[dialog_common::test]
async fn it_follows_a_greatest_a_fact_more_moves() -> Result<()> {
    let rule = "(assert (?g :game/result (max ?n)) (?g :game/score* ?n))";
    let writes: &[(&str, &[&str])] = &[
        ("(assert (game:1 :game/score* 1))", &[FIRST]),
        ("(assert (game:1 :game/score* 2))", &[SECOND]),
        ("(assert (game:1 :game/score* 3))", &[]),
        ("(retract (game:1 :game/score* 3))", &[SECOND]),
    ];
    follows(&[rule], WON, writes).await?;
    let writes: &[(&str, &[&str])] = &[
        ("(assert (game:1 :game/score* 1))", &[SECOND]),
        ("(assert (game:1 :game/score* 2))", &[FIRST]),
        ("(retract (game:1 :game/score* 2))", &[SECOND]),
    ];
    follows(&[rule], OPEN, writes).await
}

#[dialog_common::test]
async fn it_follows_a_least_a_fact_more_moves() -> Result<()> {
    let rule = "(assert (?g :game/result (min ?n)) (?g :game/score* ?n))";
    let writes: &[(&str, &[&str])] = &[
        ("(assert (game:1 :game/score* 2))", &[SECOND]),
        ("(assert (game:1 :game/score* 1))", &[FIRST]),
        ("(assert (game:1 :game/score* 0))", &[]),
    ];
    follows(&[rule], WON, writes).await
}

/// Of what is stored, and of what another rule concludes.
#[dialog_common::test]
async fn it_follows_a_count_a_fact_more_moves() -> Result<()> {
    let stored = "(assert (?g :game/result (count ?n)) (?g :game/score* ?n))";
    let writes: &[(&str, &[&str])] = &[
        ("(assert (game:1 :game/score* 7))", &[FIRST]),
        ("(assert (game:1 :game/score* 8))", &[SECOND]),
        ("(assert (game:1 :game/score* 9))", &[]),
    ];
    follows(&[stored], WON, writes).await?;
    let concluded = ["(assert (?g :game/score* ?n) (?g :game/mark* ?n))", stored];
    let writes: &[(&str, &[&str])] = &[
        ("(assert (game:1 :game/mark* 7))", &[FIRST]),
        ("(assert (game:1 :game/score* 8))", &[SECOND]),
        ("(assert (game:1 :game/mark* 9))", &[]),
    ];
    follows(&concluded, WON, writes).await
}

/// Through a rule that finds the prizes, read by its own relation.
#[dialog_common::test]
async fn it_follows_a_fold_a_rule_finds_by() -> Result<()> {
    let rules = [
        "(assert (?g :game/result (max ?n)) (?g :game/score* ?n))",
        "(assert (?p :prize/open* ?n) (?p :prize/at ?n) (?g :game/result* ?n))",
    ];
    let writes: &[(&str, &[&str])] = &[
        (
            "(assert (game:1 :game/score* 1))",
            &["(prize:1 :prize/open* 1)"],
        ),
        (
            "(assert (game:1 :game/score* 2))",
            &["(prize:2 :prize/open* 2)"],
        ),
        ("(assert (game:1 :game/score* 3))", &[]),
    ];
    follows(&rules, "(select (?p :prize/open* ?n))", writes).await
}

/// A premise that reads the greatest or the least of what is stored finds by
/// that, with no rule that folds.
#[dialog_common::test]
async fn it_follows_what_a_premise_picks() -> Result<()> {
    let won = "(select (?p :prize/open* ?n))";
    let most = "(assert (?p :prize/open* ?n) (?p :prize/at ?n) (?g :game/score* (max ?n)))";
    let writes: &[(&str, &[&str])] = &[
        (
            "(assert (game:1 :game/score* 1))",
            &["(prize:1 :prize/open* 1)"],
        ),
        (
            "(assert (game:1 :game/score* 2))",
            &["(prize:2 :prize/open* 2)"],
        ),
        ("(assert (game:1 :game/score* 3))", &[]),
    ];
    follows(&[most], won, writes).await?;
    let least = "(assert (?p :prize/open* ?n) (?p :prize/at ?n) (?g :game/score* (min ?n)))";
    let writes: &[(&str, &[&str])] = &[
        (
            "(assert (game:1 :game/score* 2))",
            &["(prize:2 :prize/open* 2)"],
        ),
        (
            "(assert (game:1 :game/score* 1))",
            &["(prize:1 :prize/open* 1)"],
        ),
        ("(assert (game:1 :game/score* 0))", &[]),
    ];
    follows(&[least], won, writes).await
}

/// Dice that fall the same way for the same seed.
struct Dice(u64);

impl Dice {
    fn below(&mut self, bound: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) as usize % bound
    }
}

/// What the random programs hold: `f` folds what is stored or concluded, `g`
/// folds what `f` holds, and `h` finds by a fold and is found by.
const DECLARED: &str = "(claim :z/a :the z.d/a :as natural) (claim :z/r :the z.d/r :as natural)
(claim :z/o :the z.d/o :as natural) (claim :z/f :the z.d/f :as natural)
(claim :z/g :the z.d/g :as natural) (claim :z/h :the z.d/h :as entity)
(claim :z/n :the z.d/n :as entity)";

const FOLDS: [&str; 5] = [
    "(assert (?e :z/f (max ?v)) (?e :z/r* ?v))",
    "(assert (?e :z/f (min ?v)) (?e :z/r* ?v))",
    "(assert (?e :z/f (count ?v)) (?e :z/r* ?v))",
    "(assert (?e :z/f (max ?v)) (?e :z/n* ?x) (?x :z/r* ?v))",
    "(assert (?e :z/f (count ?v)) (?e :z/r* ?v) (unless (?e :z/o* ?v)))",
];
const SECOND_FOLDS: [&str; 4] = [
    "(assert (?e :z/g (max ?v)) (?e :z/n* ?x) (?x :z/f* ?v))",
    "(assert (?e :z/g (count ?x)) (?e :z/a ?v) (?x :z/f* ?v))",
    "(assert (?e :z/g (min ?v)) (?e :z/f* ?v))",
    "(assert (?e :z/g ?v) (?e :z/f ?v))",
];
const FINDS: [&str; 3] = [
    "(assert (?e :z/h* ?x) (?e :z/a ?v) (?x :z/f* ?v))",
    "(assert (?e :z/h* ?x) (?e :z/n* ?x) (?e :z/a ?v) (unless (?x :z/f* ?v)))",
    "(assert (?e :z/h* ?x) (?e :z/f* ?v) (?x :z/g* ?v))",
];
const READS: [&str; 10] = [
    "(?w :z/f* ?v) (?e :z/a ?v)",
    "(?e :z/a ?v) (?w :z/f* ?v)",
    "(?e :z/a ?v) (?w :z/f ?v)",
    "(?e :z/a ?v) (?w :z/g* ?v)",
    "(?w :z/g* ?v) (?x :z/f* ?v)",
    "(?e :z/a ?v) (unless (_ :z/f* ?v))",
    "(?e :z/a ?v) (unless (_ :z/g* ?v))",
    "(?e :z/h* ?x)",
    "(?e :z/n* ?x) (unless (?e :z/h* ?x))",
    "(?e :z/a ?v) (?w :z/f* ?v) (unless (?w :z/g* ?v))",
];

/// Of programs whose folds are joined by their values, folded again and asked
/// after by `unless`, a live answer is a fresh one's after every change.
#[dialog_common::test]
async fn it_answers_live_as_anew_whatever_is_found_by_a_fold() -> Result<()> {
    let mut found = 0;
    for seed in 1..=PROGRAMS {
        let mut dice = Dice(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        for _ in 0..5 {
            dice.below(2);
        }
        let mut notebook = Notebook::open().await?;
        notebook.submit(DECLARED).await?;
        let mut rules = vec![FOLDS[dice.below(FOLDS.len())]];
        if dice.below(3) == 0 {
            rules.push(FOLDS[dice.below(FOLDS.len())]);
        }
        rules.push(SECOND_FOLDS[dice.below(SECOND_FOLDS.len())]);
        rules.push(FINDS[dice.below(FINDS.len())]);
        for rule in &rules {
            notebook.submit(rule).await?;
        }
        // Beside many things that stand, what a value leads to is found in
        // another way than among a few.
        if seed % 2 == 0 {
            for at in 0..20 {
                let stands = format!("(assert (x:{at} :z/a {}))", 100 + at);
                notebook.submit(&stands).await?;
            }
        }
        let env = notebook.operator.clone();
        let mut asked = Vec::new();
        for _ in 0..4 {
            let read = format!("(select {})", READS[dice.below(READS.len())]);
            let select = notebook.select(&read)?;
            let live = Live::new(notebook.branch.clone()).standing(select)?;
            asked.push((read, live, Vec::<String>::new()));
        }
        let mut writes = Vec::new();
        for _ in 0..12 {
            for _ in 0..1 + dice.below(2) {
                let of = dice.below(4);
                let (the, is) = match dice.below(7) {
                    0 | 1 => (":z/a", dice.below(5).to_string()),
                    2 => (":z/o*", dice.below(5).to_string()),
                    3 => (":z/n*", format!("e:{}", dice.below(4))),
                    _ => (":z/r*", dice.below(5).to_string()),
                };
                let verb = ["assert", "assert", "retract"][dice.below(3)];
                let write = format!("({verb} (e:{of} {the} {is}))");
                notebook.submit(&write).await?;
                writes.push(write);
            }
            for (read, live, kept) in &mut asked {
                if let Some(rows) = live.poll(&env).await? {
                    *kept = rows.iter().map(ToString::to_string).collect();
                    kept.sort();
                }
                let mut anew = notebook.submit(read).await?.0;
                anew.sort();
                found += anew.len();
                assert_eq!(
                    *kept, anew,
                    "program {seed}: {rules:#?}\n{read}\n{writes:#?}"
                );
            }
        }
    }
    assert!(found > 0, "the programs found nothing");
    Ok(())
}

/// How many programs are run, of which each takes some twelve changes.
const PROGRAMS: u64 = 40;
