//! A rule of a cycle may read a relation under another type than the cycle
//! concludes it. Such rules are saved, and arrive from a peer, in any order,
//! and answer what they answer off a cycle: each reads the rows its type
//! admits, a number through the type. What each program answers is worked out
//! by hand beside its rules.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use dialog_corpus::Cardinality;

use super::caused::{entry_from, from_entry};
use super::*;

/// What a read answers of alice.
type Answers<'a> = (&'a str, Option<&'a str>, &'a [&'a str]);

/// Rules, and what each read answers over them.
struct Case<'a> {
    name: &'static str,
    rules: Vec<&'a DeductiveRule>,
    /// What is stored of alice beside what [`seeded`] stores.
    stored: (&'static str, Value),
    answers: &'a [Answers<'a>],
}

/// Assert `case` of `branch`, and that no rule is left out.
async fn answers<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    case: &Case<'_>,
    how: &str,
) -> Result<()> {
    let name = format!("{}, {how}", case.name);
    let (alice, _) = entities()?;
    assert_eq!(
        set_aside(branch, operator).await?,
        (vec![], vec![]),
        "{name}"
    );
    for (the, as_, values) in case.answers {
        let rows: Vec<String> = values.iter().map(|value| row(&alice, value)).collect();
        assert_eq!(
            read(branch, operator, the, *as_).await?,
            rows,
            "{name}: {the} as {as_:?}"
        );
    }
    Ok(())
}

/// Each program, saved a rule a commit in either order, saved in one commit,
/// and arriving from a peer in either order.
async fn answering_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let Program { i1, i2, r, r2, .. } = Program::new(order)?;
    let (integer, text, float) = (Some("integer:"), Some("text:"), Some("float:"));
    let floats = copy(order, "y/w", None, "x/v", float)?;
    let closing = copy(order, "x/v", None, "y/w", None)?;
    let premise = |as_: &str, value: &str| {
        serde_json::json!({
            "assert": { "with": { "value": field("x/v", Some(as_)) } },
            "where": {
                "this": { "?": { "name": "this" } },
                "value": { "?": { "name": value } }
            }
        })
    };
    let twice = order.rule(serde_json::json!({
        "deduce": { "with": { "w": field("y/w", None) } },
        "when": [premise("integer:", "w"), premise("text:", "s")]
    }))?;
    let named = serde_json::json!({ "text:": "c" });
    let entry = entry_from(order, &named, "integer:", "y/w")?;
    let of_entry = from_entry(order, "text:", true)?;
    let word = || Value::String("word".into());
    let cases = [
        // I1 gives `x/v` 1. R2 hands on the word alone, which is no integer
        // for I2 to conclude.
        Case {
            name: "text of integers",
            rules: vec![&i1, &i2, &r2],
            stored: ("x/v", word()),
            answers: &[
                ("x/v", integer, &["integer:1"]),
                ("x/v", text, &["text:word"]),
                ("x/v", None, &["integer:1", "text:word"]),
                ("y/w", None, &["text:word"]),
            ],
        },
        // R hands on the 1 beside it.
        Case {
            name: "text and integers of integers",
            rules: vec![&i1, &i2, &r, &r2],
            stored: ("x/v", word()),
            answers: &[
                ("x/v", None, &["integer:1", "text:word"]),
                ("y/w", None, &["integer:1", "text:word"]),
            ],
        },
        // The rule closing the cycle concludes any type: the word comes back,
        // and the 1 of I1 is no text for R2 to hand on.
        Case {
            name: "text of any",
            rules: vec![&i1, &closing, &r2],
            stored: ("x/v", word()),
            answers: &[
                ("x/v", None, &["integer:1", "text:word"]),
                ("y/w", None, &["text:word"]),
            ],
        },
        // One rule reads both types, and answers as there is a word.
        Case {
            name: "both in one rule",
            rules: vec![&i1, &i2, &twice],
            stored: ("x/v", word()),
            answers: &[
                ("x/v", None, &["integer:1", "text:word"]),
                ("y/w", None, &["integer:1"]),
            ],
        },
        // And answers nothing where there is none.
        Case {
            name: "both in one rule, of one",
            rules: vec![&i1, &i2, &twice],
            stored: ("x/m", word()),
            answers: &[("x/v", None, &["integer:1"]), ("y/w", None, &[])],
        },
        // The 1 is read as the float 1, and that as the integer 1.
        Case {
            name: "floats of integers",
            rules: vec![&i1, &i2, &floats],
            stored: ("x/m", word()),
            answers: &[
                ("x/v", integer, &["integer:1"]),
                ("x/v", None, &["integer:1"]),
                ("y/w", None, &["float:1"]),
            ],
        },
        // An entry of a dictionary, concluded an integer and read as text:
        // the word is handed on, and is no integer to conclude.
        Case {
            name: "text of integer entries",
            rules: vec![&entry, &of_entry],
            stored: ("k.d/c", word()),
            answers: &[
                ("k.d/c", None, &["text:word"]),
                ("y/w", None, &["text:word"]),
            ],
        },
    ];
    for case in &cases {
        let mut backwards = case.rules.clone();
        backwards.reverse();
        let one_by_one = |rules: &[_]| rules.chunks(1).map(<[_]>::to_vec).collect::<Vec<_>>();
        for (how, commits, arrives) in [
            ("saved forwards", one_by_one(&case.rules), false),
            ("saved backwards", one_by_one(&backwards), false),
            ("saved at once", vec![case.rules.clone()], false),
            ("arriving forwards", one_by_one(&case.rules), true),
            ("arriving backwards", one_by_one(&backwards), true),
        ] {
            let name = format!("{}-{how}", case.name).replace([' ', ','], "-");
            let branch = seeded(&repo, operator, &name).await?;
            let mut facts = Changes::new();
            let (the, is) = case.stored.clone();
            facts.associate(the.parse()?, entities()?.0, is, Cardinality::Many);
            arrive(&branch, operator, facts).await?;
            branch.refresh(operator).await?;
            for commit in commits {
                match arrives {
                    true => plant(&branch, operator, &commit).await?,
                    false => install(&branch, operator, &commit).await?,
                }
            }
            answers(&branch, operator, case, how).await?;
        }
    }
    Ok(())
}

/// Live queries over a cycle that is read under another type follow an
/// insert and a retraction of what the cycle is made from.
async fn following_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, _) = entities()?;
    let bob: Entity = "id:bob".parse()?;
    let Program { i1, i2, r, r2, .. } = Program::new(order)?;
    let branch = seeded(&repo, operator, "main").await?;
    let mut facts = Changes::new();
    let word = Value::String("word".into());
    facts.associate("x/v".parse()?, alice.clone(), word, Cardinality::Many);
    arrive(&branch, operator, facts).await?;
    branch.refresh(operator).await?;
    install(&branch, operator, &[&i1, &i2, &r, &r2]).await?;
    let rows = |of_alice: &[&str], with_bob: bool| {
        let mut rows: Vec<String> = of_alice.iter().map(|value| row(&alice, value)).collect();
        if with_bob {
            rows.push(row(&bob, "integer:2"));
        }
        rows.sort();
        rows
    };
    let every = |with_bob| rows(&["integer:1", "text:word"], with_bob);
    let integers = |with_bob| rows(&["integer:1"], with_bob);
    let texts = |_| rows(&["text:word"], false);
    follows(
        &branch,
        operator,
        &[
            ("y/w", None, &every),
            ("x/v", None, &every),
            ("x/v", Some("integer:"), &integers),
            ("x/v", Some("text:"), &texts),
        ],
    )
    .await
}

/// `1` where an earlier release wrote `1.0`: one number, so one value of the
/// relation, whether it is one value or many, written by a commit over the
/// other, on two replicas apart, or concluded beside it. Each read answers one
/// row, on both sides of a sync alike, and a join takes the two as one.
async fn spelling_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, _) = entities()?;
    let numbers = [Value::Float(1.0), Value::UnsignedInt(1)];
    let written = |the: &str, is: &Value, cardinality| -> Result<Changes> {
        let mut facts = Changes::new();
        facts.associate(the.parse()?, alice.clone(), is.clone(), cardinality);
        Ok(facts)
    };
    let concluding = copy(order, "x/v", None, "x/i", None)?;
    let joining = order.rule(serde_json::json!({
        "deduce": { "with": { "v": field("z/j", None) } },
        "when": [{
            "assert": { "with": { "value": field("x/v", None) } },
            "where": { "this": { "?": { "name": "this" } }, "value": { "?": { "name": "v" } } }
        }, {
            "assert": { "with": { "value": field("x/i", None) } },
            "where": { "this": { "?": { "name": "this" } }, "value": { "?": { "name": "v" } } }
        }]
    }))?;
    for cardinality in [Cardinality::One, Cardinality::Many] {
        for (first, second) in [(0, 1), (1, 0)] {
            for how in ["over", "apart", "concluded"] {
                let name = format!("{cardinality:?}-{first}-{how}").to_lowercase();
                let branch = seeded(&repo, operator, &name).await?;
                let other = repo.branch(format!("{name}-other")).open();
                let other = other.perform(operator).await?;
                pull(&other, &branch, operator).await?;
                install(&branch, operator, &[&joining]).await?;
                arrive(
                    &branch,
                    operator,
                    written("x/v", &numbers[first], cardinality)?,
                )
                .await?;
                branch.refresh(operator).await?;
                let later = match how {
                    "apart" => &other,
                    _ => &branch,
                };
                let the = match how {
                    "concluded" => "x/i",
                    _ => "x/v",
                };
                let facts = written(the, &numbers[second], cardinality)?;
                let commit = later.transaction().assert(facts).commit().publish();
                commit.perform(operator).await?;
                if how == "concluded" {
                    install(&branch, operator, &[&concluding]).await?;
                } else {
                    let facts = written("x/i", &numbers[second], cardinality)?;
                    arrive(&branch, operator, facts).await?;
                }
                pull(&branch, &other, operator).await?;
                pull(&other, &branch, operator).await?;
                let mut seen = Vec::new();
                for replica in [&branch, &other] {
                    let mut rows = Vec::new();
                    for (the, as_) in [
                        ("x/v", None),
                        ("x/v", Some("integer:")),
                        ("x/v", Some("float:")),
                        ("z/j", None),
                    ] {
                        let read = read(replica, operator, the, as_).await?;
                        assert_eq!(read.len(), 1, "{name}: {the} as {as_:?}: {read:?}");
                        rows.push(read);
                    }
                    seen.push(rows);
                }
                assert_eq!(seen[0], seen[1], "{name}: on both sides");
            }
        }
    }
    Ok(())
}

/// Every case, on one provider.
macro_rules! cases {
    ($provider:ident, $root:ident = $make:expr, $session:expr, {
        $($name:ident => $scenario:ident),* $(,)?
    }) => {
        mod $provider {
            use super::*;

            $(
                #[dialog_common::test]
                async fn $name() -> Result<()> {
                    let $root = $make;
                    let (session, peer) = $session;
                    for order in Order::ALL {
                        $scenario(&session, &peer, order).await?;
                    }
                    Ok(())
                }
            )*
        }
    };
}

macro_rules! providers {
    ($cases:tt) => {
        // The volatile provider needs no root.
        cases!(volatile, _root = (), test_session_with_peer().await, $cases);

        // Native only: the filesystem provider is the native one. In the
        // browser a branch is kept in IndexedDB and OPFS, and the web run
        // of the `volatile` cases pins the same scenarios there.
        #[cfg(not(target_arch = "wasm32"))]
        cases!(
            filesystem,
            root = tempfile::tempdir()?,
            filesystem_session_with_peer(root.path()).await?,
            $cases
        );
    };
}

providers!({
    it_answers_a_cycle_read_under_another_type => answering_scenario,
    it_follows_a_cycle_read_under_another_type => following_scenario,
    it_answers_one_number_written_two_ways_once => spelling_scenario,
});
