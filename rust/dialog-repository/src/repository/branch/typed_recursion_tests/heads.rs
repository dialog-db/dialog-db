//! A head that names a type concludes the values of that type alone, inside
//! a loop of rules as outside one, whatever type the reads of its body name
//! (#2334). What each program should answer is worked out here from its rules
//! as they are written, and compared with what is asked anew and with what a
//! live query holds.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::{BTreeMap, BTreeSet};

use dialog_corpus::Cardinality;

use super::*;
use crate::Subscription;

const NAMES: [&str; 3] = ["p/a", "p/b", "p/c"];
const TYPES: [Option<&str>; 3] = [None, Some("integer:"), Some("text:")];

/// A rule that hands the values of `from` on to `to`, each read and written
/// as the type given, if one is.
#[derive(Clone, Copy, Debug)]
struct Passes {
    to: &'static str,
    head: Option<&'static str>,
    from: &'static str,
    read: Option<&'static str>,
    /// Whether the value goes from the read to the head through an equality.
    tied: bool,
}

const fn passes(
    to: &'static str,
    head: Option<&'static str>,
    from: &'static str,
    read: Option<&'static str>,
) -> Passes {
    Passes {
        to,
        head,
        from,
        read,
        tied: false,
    }
}

fn var(name: &str) -> serde_json::Value {
    serde_json::json!({ "?": { "name": name } })
}

impl Passes {
    fn rule(&self, order: Order) -> Result<DeductiveRule> {
        let mut head = field(self.to, self.head);
        head["cardinality"] = serde_json::json!("many");
        let held = if self.tied { "w" } else { "v" };
        let read = match self.read {
            None => serde_json::json!({
                "assert": { "the": { "symbol:": self.from }, "cardinality": "many" },
                "where": { "of": var("this"), "is": var(held) }
            }),
            Some(_) => {
                let mut read = field(self.from, self.read);
                read["cardinality"] = serde_json::json!("many");
                serde_json::json!({
                    "assert": { "with": { "value": read } },
                    "where": { "this": var("this"), "value": var(held) }
                })
            }
        };
        let mut when = vec![read];
        if self.tied {
            when.push(serde_json::json!({
                "assert": "==",
                "where": { "this": var("v"), "is": var("w") }
            }));
        }
        order.rule(serde_json::json!({
            "deduce": [{ "attribute": head, "of": var("this"), "is": var("v") }],
            "when": when
        }))
    }
}

/// Whether a value, as [`spell`] writes it, is of the type `as_`.
fn is_of(value: &str, as_: Option<&str>) -> bool {
    as_.is_none_or(|as_| value.starts_with(as_))
}

/// The values each relation holds of alice, by the facts stored and `rules`.
fn least(rules: &[Passes]) -> BTreeMap<&'static str, BTreeSet<String>> {
    let mut held: BTreeMap<&str, BTreeSet<String>> = NAMES
        .iter()
        .enumerate()
        .map(|(at, name)| {
            (
                *name,
                [format!("integer:{at}"), format!("text:t{at}")].into(),
            )
        })
        .collect();
    loop {
        let before = held.clone();
        for rule in rules {
            let passed: Vec<String> = held[rule.from]
                .iter()
                .filter(|value| is_of(value, rule.read) && is_of(value, rule.head))
                .cloned()
                .collect();
            held.get_mut(rule.to).expect("a relation").extend(passed);
        }
        if held == before {
            return held;
        }
    }
}

/// What [`least`] starts from.
fn stored(name: &str) -> Result<Changes> {
    let at = NAMES.iter().position(|held| *held == name).expect("a name");
    let mut facts = Changes::new();
    for is in [
        Value::SignedInt(at as i128),
        Value::String(format!("t{at}")),
    ] {
        facts.associate(name.parse()?, "id:alice".parse()?, is, Cardinality::Many);
    }
    Ok(facts)
}

/// Rows as [`spelled`] gives them, every whole number written as an integer: a
/// read that names no type gives one that is not negative as a natural.
fn numbers(rows: Vec<String>) -> Vec<String> {
    let rows = rows.into_iter();
    let mut rows: Vec<String> = rows
        .map(|row| row.replace(" natural:", " integer:"))
        .collect();
    rows.sort();
    rows
}

struct Asked {
    the: &'static str,
    as_: Option<&'static str>,
    live: Subscription<ConceptQuery>,
}

/// Save `rules`, or let them arrive from a peer, and compare every read with
/// what they should answer: with the facts there first, and with the facts of
/// one relation taken back and written again. Answers how many of the rules
/// were left out, by the commit or by the analysis: a relation of two types on
/// one loop is refused, and what is refused is not judged here.
async fn answers<S: PeerSpace>(
    repo: &crate::Repository,
    operator: &Peer<S, Session>,
    name: &str,
    order: Order,
    program: &[Passes],
    peer: bool,
) -> Result<usize> {
    let branch = seeded(repo, operator, name).await?;
    for name in NAMES {
        arrive(&branch, operator, stored(name)?).await?;
    }
    branch.refresh(operator).await?;
    let mut asked = Vec::new();
    for the in NAMES {
        for as_ in TYPES {
            let mut live = branch.subscribe(query(the, as_, None)?);
            live.poll(operator).await?;
            asked.push(Asked { the, as_, live });
        }
    }
    let mut held = Vec::new();
    for passes in program {
        let rule = passes.rule(order)?;
        if peer {
            plant(&branch, operator, &[&rule]).await?;
        } else if let Err(refused) = install(&branch, operator, &[&rule]).await {
            let CommitError::InvalidRule { reason, .. } = &refused else {
                return Err(refused.into());
            };
            assert!(
                matches!(reason, RuleError::TypedRecursion { .. }),
                "{name}: {reason:?}"
            );
            continue;
        }
        held.push((rule.this(), *passes));
    }
    branch.refresh(operator).await?;
    let (aside, _) = set_aside(&branch, operator).await?;
    held.retain(|(rule, _)| !aside.contains(rule));
    let kept: Vec<Passes> = held.into_iter().map(|(_, passes)| passes).collect();

    let whole = least(&kept);
    for step in ["the rules", "a fact gone", "the fact again"] {
        if step == "a fact gone" {
            let mut gone = Changes::new();
            for (of, the, change) in stored(NAMES[0])?.iter() {
                if let dialog_corpus::Change::Assert(is, _) = change {
                    gone.dissociate(the.clone(), of.clone(), is.clone());
                }
            }
            arrive(&branch, operator, gone).await?;
        } else if step == "the fact again" {
            arrive(&branch, operator, stored(NAMES[0])?).await?;
        }
        branch.refresh(operator).await?;
        for Asked { the, as_, live } in &mut asked {
            let at = format!("{name} {order:?}, {step}: {the} as {as_:?} of {kept:?}");
            let anew = numbers(read(&branch, operator, the, *as_).await?);
            live.poll(operator).await?;
            assert_eq!(numbers(spelled(live.results())?), anew, "{at}: live");
            if step != "a fact gone" {
                let expected: Vec<String> = whole[*the]
                    .iter()
                    .filter(|value| is_of(value, *as_))
                    .map(|value| format!("id:alice {value}"))
                    .collect();
                assert_eq!(anew, expected, "{at}");
            }
        }
    }
    Ok(program.len() - kept.len())
}

/// The programs of the report, a head of each type over a read of none, with
/// the value handed on as it is and through an equality.
async fn heads<S: PeerSpace>(operator: &Peer<S, Session>, profile: &Peer<S>) -> Result<()> {
    let repo = test_repo(operator, profile).await;
    for head in ["integer:", "text:"] {
        for tied in [false, true] {
            let onto = passes("p/c", None, "p/a", None);
            let back = Passes {
                tied,
                ..passes("p/a", Some(head), "p/c", None)
            };
            for order in Order::ALL {
                for (told, program) in [("onto", [onto, back]), ("back", [back, onto])] {
                    for peer in [false, true] {
                        let name = format!("{}-{tied}-{order:?}-{told}-{peer}", &head[..4]);
                        let left = answers(&repo, operator, &name, order, &program, peer).await?;
                        assert_eq!(left, 0, "{name}: both rules answer");
                    }
                }
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_concludes_the_type_of_the_head_in_a_loop() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    heads(&operator, &profile).await
}

/// [`it_concludes_the_type_of_the_head_in_a_loop`] on the filesystem
/// provider. A wasm build has no filesystem: there the volatile run pins the
/// same.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_concludes_the_type_of_the_head_in_a_loop_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, profile) = filesystem_session_with_peer(root.path()).await?;
    heads(&operator, &profile).await
}

/// A relation of one value answers another value, and not one value fewer,
/// when a head's type leaves out the newest: `p/c` holds a text and then a
/// number, and `p/a` is its text, whether or not `p/c` is made of `p/a` too.
#[dialog_common::test]
async fn it_concludes_the_type_of_the_head_of_a_relation_of_one_value_in_a_loop() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let one = |the: &str, as_: Option<&str>| -> Result<ConceptQuery> {
        let mut asked = query(the, as_, None)?;
        asked.predicate =
            serde_json::from_value(serde_json::json!({ "with": { "value": field(the, as_) } }))?;
        Ok(asked)
    };
    for order in Order::ALL {
        let texts = order.rule(serde_json::json!({
            "deduce": [{
                "attribute": field("p/a", Some("text:")), "of": var("this"), "is": var("v")
            }],
            "when": [{
                "assert": { "the": { "symbol:": "p/c" }, "cardinality": "one" },
                "where": { "of": var("this"), "is": var("v") }
            }]
        }))?;
        let back = order.rule(serde_json::json!({
            "deduce": [{ "attribute": field("p/c", None), "of": var("this"), "is": var("v") }],
            "when": [{
                "assert": { "the": { "symbol:": "p/a" }, "cardinality": "one" },
                "where": { "of": var("this"), "is": var("v") }
            }]
        }))?;
        for (name, rules) in [
            ("alone", vec![&texts]),
            ("loop", vec![&texts, &back]),
            ("loop, told backwards", vec![&back, &texts]),
        ] {
            let at = format!("{name} {order:?}");
            let branch = seeded(&repo, &operator, &at.replace([' ', ','], "-")).await?;
            for is in [Value::String("new".into()), Value::SignedInt(3)] {
                let mut facts = Changes::new();
                facts.associate("p/c".parse()?, "id:alice".parse()?, is, Cardinality::Many);
                arrive(&branch, &operator, facts).await?;
            }
            branch.refresh(&operator).await?;
            let newest = branch.select(one("p/c", None)?).perform(&operator);
            let newest = numbers(spelled(&newest.try_vec().await?)?);
            assert_eq!(newest, ["id:alice integer:3"], "{at}: the newest of p/c");
            let mut live = branch.subscribe(one("p/a", None)?);
            live.poll(&operator).await?;
            for rule in rules {
                install(&branch, &operator, &[rule]).await?;
            }
            branch.refresh(&operator).await?;
            live.poll(&operator).await?;
            assert_eq!(
                spelled(live.results())?,
                ["id:alice text:new"],
                "{at}: live"
            );
            for as_ in [None, Some("text:")] {
                let anew = branch.select(one("p/a", as_)?).perform(&operator);
                let anew = spelled(&anew.try_vec().await?)?;
                assert_eq!(anew, ["id:alice text:new"], "{at}: p/a as {as_:?}");
            }
            let number = branch.select(one("p/a", Some("integer:"))?);
            let number = number.perform(&operator).try_vec().await?;
            assert!(number.is_empty(), "{at}: p/a holds no number");
        }
    }
    Ok(())
}

/// Programs of three to five such rules over three relations, drawn at random:
/// of whichever rules are in force, every read answers what they conclude.
#[dialog_common::test]
async fn it_concludes_the_types_of_any_heads() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    let mut roll = |sides: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state >> 11) as usize % sides
    };
    let mut whole = 0;
    let count = 40;
    for at in 0..count {
        let program: Vec<Passes> = (0..3 + roll(3))
            .map(|_| {
                let head = [None, None, TYPES[1], TYPES[2]][roll(4)];
                // A rule that reads one type and concludes another holds no
                // value, and is no rule.
                let read = [None, None, TYPES[1], TYPES[2]][roll(4)]
                    .filter(|read| head.is_none_or(|head| head == *read));
                Passes {
                    tied: roll(4) == 0,
                    ..passes(NAMES[roll(3)], head, NAMES[roll(3)], read)
                }
            })
            .collect();
        let (order, peer) = (Order::ALL[roll(3)], roll(2) == 0);
        let left = answers(
            &repo,
            &operator,
            &format!("any-{at}"),
            order,
            &program,
            peer,
        )
        .await?;
        whole += usize::from(left == 0);
    }
    assert!(whole > count / 4, "{whole} programs are in force whole");
    Ok(())
}
