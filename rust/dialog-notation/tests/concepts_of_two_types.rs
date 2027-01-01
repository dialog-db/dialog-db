//! Two definitions of one name whose values have different types stand beside
//! each other (#1272): a read that names a type, or whose form decides one,
//! answers that definition alone, and one that names none answers both,
//! whichever came first and however each came.

use anyhow::{Result, anyhow};
use dialog_corpus::Changes;
use dialog_notation::apply::Writer;
use dialog_notation::{Analyzer, Error, Step, apply, check_on, compiler};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_query::Statement as _;
use dialog_repository::Branch;

#[path = "support/asking.rs"]
mod asking;
use asking::{as_facts, asking};

mod support {
    #[cfg(not(target_arch = "wasm32"))]
    pub mod filesystem;
}

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The names the definitions conclude, claimed once for a value of any type.
const ANY: &str = "(concept :todo/card :the app.todo/card :as any)
    (concept :todo/rank :the app.todo/rank :as any)
    (concept :todo/one :the app.todo/one :as any)";

/// The claim of the name of the pair `at` for one of the two types alone.
fn claim(at: usize, number: bool) -> String {
    let kind = if number { "natural" } else { "text" };
    match at {
        0 => format!("(concept :todo/card :the app.todo/card :as {{:v {kind}}})"),
        1 => format!("(concept :todo/rank :the app.todo/rank :as {kind})"),
        _ => format!("(concept :todo/one :the app.todo/one :as {kind})"),
    }
}

const FACTS: &str = r#"(concept :todo/points :the app.todo/points :as natural)
    (concept :todo/label :the app.todo/label :as text)
    (assert (todo:1 :todo/points 3)) (assert (todo:2 :todo/label "L"))
    (assert (todo:3 :todo/points 5)) (assert (todo:3 :todo/label "M"))"#;

/// Two definitions of each name, one of a number and one of a text.
const PAIRS: [[&str; 2]; 3] = [
    [
        "(rule (deduce (?t :todo/card {:v ?n})) (?t :todo/points ?n))",
        "(rule (deduce (?t :todo/card {:v ?l})) (?t :todo/label ?l))",
    ],
    [
        "(rule (deduce (?t :todo/rank* ?n)) (?t :todo/points ?n))",
        "(rule (deduce (?t :todo/rank* ?l)) (?t :todo/label ?l))",
    ],
    [
        "(rule (deduce (?t :todo/one ?n)) (?t :todo/points ?n))",
        "(rule (deduce (?t :todo/one ?l)) (?t :todo/label ?l))",
    ],
];

/// Reads that decide the type, each with whether it is the number.
const TYPED: [(&str, &str, bool); 14] = [
    (":todo/card", "(?t :todo/card {:v (natural ?x)})", true),
    (":todo/card", "(?t :todo/card {:v (text ?x)})", false),
    (":todo/card", "(?t :todo/card {:v ?x}) (?x > 2)", true),
    (
        ":todo/card",
        "(?t :todo/card {:v ?x}) (?t :todo/label ?x)",
        false,
    ),
    (":todo/rank*", "(?t :todo/rank* (natural ?x))", true),
    (":todo/rank*", "(?t :todo/rank* (text ?x))", false),
    (":todo/rank*", "(?t :todo/rank* ?x) (?x > 2)", true),
    (
        ":todo/rank*",
        "(?t :todo/rank* ?x) (?t :todo/label ?x)",
        false,
    ),
    (":todo/one", "(?t :todo/one (natural ?x))", true),
    (":todo/one", "(?t :todo/one (text ?x))", false),
    (":todo/one", "(?t :todo/one ?x) (?x > 2)", true),
    (":todo/one", "(?t :todo/one ?x) (?t :todo/label ?x)", false),
    (":todo/one", "(?t :todo/one ?x) (?t :todo/points ?x)", true),
    (
        ":todo/card",
        "(?t :todo/card {:v ?x}) (?t :todo/points ?x)",
        true,
    ),
];

/// A branch, and what writes and reads it: each text by an analyzer that was
/// told nothing.
struct Desk<'a, E> {
    branch: &'a Branch,
    operator: &'a E,
}

impl<E: Writer> Desk<'_, E> {
    async fn submit(&self, text: &str) -> Result<Vec<String>> {
        let mut analyzer = Analyzer::new()?;
        let checked = check_on(&analyzer, self.branch, text, self.operator).await?;
        let applied = apply(&mut analyzer, self.branch, &checked, self.operator)
            .await
            .map_err(|error| anyhow!("{text}: {error}"))?;
        let mut rows = Vec::new();
        for form in applied.answers.forms {
            let answered = form.answered.map_err(|error| anyhow!("{text}: {error}"))?;
            rows.extend(answered.iter().map(ToString::to_string));
        }
        rows.sort();
        Ok(rows)
    }

    async fn refused(&self, text: &str) -> Result<Vec<Error>> {
        let checked = check_on(&Analyzer::new()?, self.branch, text, self.operator).await?;
        let refused = checked.refusals().filter_map(|said| said.refusal.clone());
        Ok(refused.collect())
    }

    /// Bring `defines` in the way `way`: in one document, in a document each,
    /// or as the rules of a peer that has `claims`.
    async fn defined(&self, claims: &str, way: usize, defines: [&str; 2]) -> Result<()> {
        match way {
            0 => {
                self.submit(&defines.join(" ")).await?;
            }
            1 => {
                for text in defines {
                    self.submit(text).await?;
                }
            }
            _ => {
                for text in defines {
                    let theirs =
                        compiler::check(&Analyzer::new()?, &format!("{claims} {FACTS} {text}"));
                    assert_eq!(theirs.refusals().next(), None, "{text}");
                    for step in theirs.steps() {
                        if let Step::Deduce(rule) = step {
                            let mut changes = Changes::new();
                            rule.rule.clone().assert(&mut changes);
                            dialog_repository::helpers::arrive(self.branch, self.operator, changes)
                                .await?;
                        }
                    }
                }
                self.branch.refresh(self.operator).await?;
            }
        }
        Ok(())
    }
}

/// The rows of `name`, the numbers or the texts.
fn rows(name: &str, number: bool) -> Vec<String> {
    let values = match number {
        true => [("todo:1", "3"), ("todo:3", "5")],
        false => [("todo:2", "\"L\""), ("todo:3", "\"M\"")],
    };
    let row = |(of, value): (&str, &str)| match name {
        ":todo/card" => format!("({of} {name} {{:v {value}}})"),
        _ => format!("({of} {name} {value})"),
    };
    values.map(row).to_vec()
}

/// The names are claimed once, for a value of any type: a read that decides
/// the type answers one definition, and one that does not answers both.
async fn stands_apart<E: Writer>(desk: Desk<'_, E>, way: usize, turned: bool) -> Result<()> {
    desk.submit(&format!("{ANY} {FACTS}")).await?;
    for [number, text] in PAIRS {
        let pair = if turned {
            [text, number]
        } else {
            [number, text]
        };
        desk.defined(ANY, way, pair).await?;
    }
    let mut wrong = Vec::new();
    for (name, read, number) in TYPED {
        let mut found = as_facts(desk.submit(&asking(read)).await?);
        // A join shows the fact it is joined with too.
        found.retain(|row| row.contains(&format!(" {name} ")));
        if found != rows(name, number) {
            wrong.push(format!("{read}: {found:?}"));
        }
    }
    for (select, count) in [
        ("(select (?t :todo/card {:v ?x}))", 3),
        ("(select (?t :todo/rank* ?x))", 4),
        ("(select (?t :todo/one ?x))", 3),
    ] {
        let found = desk.submit(select).await?;
        if found.len() != count {
            wrong.push(format!("{select}: {found:?}"));
        }
    }
    assert!(
        wrong.is_empty(),
        "way {way}, turned {turned}:\n{}",
        wrong.join("\n")
    );
    Ok(())
}

/// Each name is claimed once for each type, and a document says which it
/// means by the claim it writes: it defines and reads that one alone. A read
/// that writes neither is refused, but one that types a plain value.
async fn stands_apart_by_claim<E: Writer>(
    desk: Desk<'_, E>,
    way: usize,
    turned: bool,
) -> Result<()> {
    desk.submit(FACTS).await?;
    for (at, pair) in PAIRS.into_iter().enumerate() {
        let written: Vec<String> = [true, false]
            .into_iter()
            .zip(pair)
            .map(|(number, text)| format!("{} {text}", claim(at, number)))
            .collect();
        let [number, text] = [&written[0], &written[1]];
        let pair = if turned {
            [text, number]
        } else {
            [number, text]
        };
        desk.defined("", way, pair.map(String::as_str)).await?;
        if way == 2 {
            // A peer's rules bring no claim.
            desk.submit(&claim(at, !turned)).await?;
            desk.submit(&claim(at, turned)).await?;
        }
    }
    let mut wrong = Vec::new();
    for (at, (name, read)) in [
        (":todo/card", "(select (?t :todo/card {:v ?x}))"),
        (":todo/rank*", "(select (?t :todo/rank* ?x))"),
        (":todo/one", "(select (?t :todo/one ?x))"),
    ]
    .into_iter()
    .enumerate()
    {
        for number in [true, false] {
            let text = format!("{} {read}", claim(at, number));
            let found = desk.submit(&text).await?;
            if found != rows(name, number) {
                wrong.push(format!("{text}: {found:?}"));
            }
        }
        let refused = desk.refused(read).await?;
        // Two records are told apart by no type written in a read; two plain
        // values are.
        let as_expected = match name {
            ":todo/card" => matches!(refused.as_slice(), [Error::Contested(..)]),
            _ => matches!(refused.as_slice(), [Error::Several(..)]),
        };
        if !as_expected {
            wrong.push(format!("{read}: {refused:?}"));
        }
        if name == ":todo/card" {
            continue;
        }
        for (typed, number) in [("(natural ?x)", true), ("(text ?x)", false)] {
            let found = desk.submit(&read.replace("?x", typed)).await?;
            if found != rows(name, number) {
                wrong.push(format!("{read}, {typed}: {found:?}"));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "way {way}, turned {turned}:\n{}",
        wrong.join("\n")
    );
    Ok(())
}

const WAYS: [(usize, bool); 6] = [
    (0, false),
    (0, true),
    (1, false),
    (1, true),
    (2, false),
    (2, true),
];

#[dialog_common::test]
async fn it_keeps_definitions_of_two_types_apart_on_a_volatile_branch() -> Result<()> {
    for (way, turned) in WAYS {
        for by_claim in [false, true] {
            let (operator, peer) = test_session_with_peer().await;
            let repo = test_repo(&operator, &peer).await;
            let branch = &repo.branch("main").open().perform(&operator).await?;
            let operator = &operator;
            let desk = Desk { branch, operator };
            match by_claim {
                // One document means one claim of a name.
                true if way == 0 => {}
                true => stands_apart_by_claim(desk, way, turned).await?,
                false => stands_apart(desk, way, turned).await?,
            }
        }
    }
    Ok(())
}

/// On the filesystem provider, which a browser has none of: there the test
/// above covers it.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_definitions_of_two_types_apart_on_a_filesystem_branch() -> Result<()> {
    for (way, turned) in WAYS {
        for by_claim in [false, true] {
            let root = tempfile::tempdir()?;
            let (operator, branch) = support::filesystem::branch(root.path()).await?;
            let (branch, operator) = (&branch, &operator);
            let desk = Desk { branch, operator };
            match by_claim {
                true if way == 0 => {}
                true => stands_apart_by_claim(desk, way, turned).await?,
                false => stands_apart(desk, way, turned).await?,
            }
        }
    }
    Ok(())
}

/// The rules a text defines, by their names, sorted.
fn made(text: &str) -> Result<Vec<String>> {
    let checked = compiler::check(&Analyzer::new()?, text);
    assert_eq!(checked.refusals().next(), None, "{text}");
    let mut rules: Vec<String> = checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this().to_string()),
            _ => None,
        })
        .collect();
    rules.sort();
    Ok(rules)
}

/// A rule that reads both definitions is one rule in every order of the three
/// and with one of the two alone there, and answers the other once a peer's
/// definition of it arrives.
#[dialog_common::test]
async fn it_makes_one_rule_of_a_read_of_both() -> Result<()> {
    const READS: &str = "(concept :k/copy :the app.k/copy :as any)";
    let [number, text] = PAIRS[1];
    let reader = "(rule (deduce (?t :k/copy* ?x)) (?t :todo/rank* ?x))";
    let claims = format!("{ANY} {READS} {FACTS}");
    let whole = made(&format!("{claims} {number} {text} {reader}"))?;
    assert_eq!(whole.len(), 3);
    for order in [
        [number, reader, text],
        [text, number, reader],
        [text, reader, number],
        [reader, number, text],
        [reader, text, number],
    ] {
        assert_eq!(made(&format!("{claims} {}", order.join(" ")))?, whole);
    }
    let alone = made(&format!("{claims} {reader}"))?;
    assert!(alone.len() == 1 && whole.contains(&alone[0]), "{alone:?}");

    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = &repo.branch("main").open().perform(&operator).await?;
    let desk = Desk {
        branch,
        operator: &operator,
    };
    desk.submit(&claims).await?;
    desk.submit(number).await?;
    desk.submit(reader).await?;
    let select = "(select (?t :k/copy* ?x))";
    let numbers = ["(todo:1 :k/copy* 3)", "(todo:3 :k/copy* 5)"];
    assert_eq!(desk.submit(select).await?, numbers);
    desk.defined(&claims, 2, [text, text]).await?;
    assert_eq!(
        desk.submit(select).await?,
        [
            "(todo:1 :k/copy* 3)",
            "(todo:2 :k/copy* \"L\")",
            "(todo:3 :k/copy* \"M\")",
            "(todo:3 :k/copy* 5)",
        ]
    );
    Ok(())
}
