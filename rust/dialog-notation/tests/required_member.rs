//! A premise that reads a member of a record holds only where the record
//! has the member, also where another premise reads the member's variable
//! as one that may be missing. A record that is built leaves such a member
//! out.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "
    (concept :todo/title :the app.todo/title :as text)
    (concept :todo/flag :the app.todo/flag :as text)
    (concept :todo/raw :the app.todo/raw :as any)
    (concept :todo/plain :the app.todo/plain :as any)";

/// `t:1` has a flag, in its record too; `t:2` has none in either; `t:3` has
/// one in its record alone, and `t:4` one that its record lacks.
const TODOS: &str = r#"
    (assert (t:1 :todo/title "a")) (assert (t:1 :todo/flag "f"))
    (assert (t:1 :todo/raw {:x "a" :y "f" :in {:y "f"}}))
    (assert (t:2 :todo/title "b")) (assert (t:2 :todo/raw {:x "b" :in {:x "b"}}))
    (assert (t:3 :todo/title "c")) (assert (t:3 :todo/raw {:x "c" :y "f" :in {:y "f"}}))
    (assert (t:4 :todo/title "d")) (assert (t:4 :todo/flag "f"))
    (assert (t:4 :todo/raw {:x "d" :in {:x "d"}}))
    (assert (t:1 :todo/plain {:x "a" :y "f"})) (assert (t:2 :todo/plain {:x "b"}))"#;

/// What `:c/read` answers where its body is `premises`, once for each
/// order of them; every order answers alike.
async fn answers(head: &str, premises: &[&str]) -> Result<Vec<String>> {
    let mut answers: Option<Vec<String>> = None;
    for turn in 0..premises.len() {
        for reversed in [false, true] {
            let mut body = premises.to_vec();
            body.rotate_left(turn);
            if reversed {
                body.reverse();
            }
            let concept = format!(
                "(concept :c/read :the demo.c/read :as any) (rule (deduce (?t :c/read {head})) {})",
                body.join(" ")
            );
            let mut notebook = Notebook::open().await?;
            notebook.submit(CLAIMS).await?;
            notebook.submit(TODOS).await?;
            notebook.submit(&concept).await?;
            let mut rows = notebook.submit("(select (?t :c/read ?v))").await?.0;
            rows.sort();
            match &answers {
                Some(answers) => assert_eq!(&rows, answers, "{concept}"),
                None => answers = Some(rows),
            }
        }
    }
    Ok(answers.unwrap_or_default())
}

const FIRST: &str = r#"(t:1 :c/read {:x "a" :y "f"})"#;

/// Every todo, the ones with no flag without the member.
const ALL: [&str; 4] = [
    FIRST,
    r#"(t:2 :c/read {:x "b"})"#,
    r#"(t:3 :c/read {:x "c"})"#,
    r#"(t:4 :c/read {:x "d" :y "f"})"#,
];

/// Each spelling of a premise that reads the member, beside an optional read
/// of its variable: the member written with no type and with one, a member of
/// a record within the record, and a record bound to a variable first.
#[dialog_common::test]
async fn it_requires_a_member_a_premise_reads() -> Result<()> {
    let optional = "(?t :todo/flag (option ?y))";
    for reads in [
        &["(?t :todo/raw {:y (some ?y)})"][..],
        &["(?t :todo/raw {:y (some (text ?y))})"],
        &["(?t :todo/raw {:in {:y (some ?y)}})"],
        &["(?t :todo/raw ?r)", "(?r = {:x ?a :y (some ?y) :in ?i})"],
        &["(?t :todo/raw ?r)", "({:x ?a :y (some ?y) :in ?i} = ?r)"],
        &[
            "(?t :todo/raw ?r)",
            "(?r = ?s)",
            "(?s = {:x ?a :y (some ?y) :in ?i})",
        ],
        &[
            "(?t :todo/raw ?r)",
            "(?r = {:x ?a :y ?b :in ?s})",
            "(?s = {:y (some ?y)})",
        ],
    ] {
        let mut premises = vec!["(?t :todo/title ?x)", optional];
        premises.extend(reads);
        let rows = answers("{:x ?x :y ?y}", &premises).await?;
        assert_eq!(rows, [FIRST], "{reads:?}");
    }
    Ok(())
}

/// A member read as one that may be missing is not required, and a record
/// that is built is without the member that is missing.
#[dialog_common::test]
async fn it_builds_a_record_without_a_missing_member() -> Result<()> {
    let optional = "(?t :todo/flag (option ?y))";
    let rows = answers("{:x ?x :y (option ?y)}", &["(?t :todo/title ?x)", optional]).await?;
    assert_eq!(rows, ALL);
    let bound = [
        "(?t :todo/title ?x)",
        optional,
        "(?r = {:x ?x :y (option ?y)})",
    ];
    assert_eq!(answers("?r", &bound).await?, ALL);
    let twice = [
        "(?t :todo/title ?x)",
        optional,
        "(?r = {:x ?x :y (option ?y)})",
        "(?s = ?r)",
    ];
    assert_eq!(answers("?s", &twice).await?, ALL);
    let read = [
        "(?t :todo/title ?x)",
        "(?t :todo/raw {:y (option (text ?y))})",
    ];
    assert_eq!(
        answers("{:x ?x :y (option ?y)}", &read).await?,
        [
            FIRST,
            r#"(t:2 :c/read {:x "b"})"#,
            r#"(t:3 :c/read {:x "c" :y "f"})"#,
            r#"(t:4 :c/read {:x "d"})"#,
        ]
    );
    Ok(())
}

/// A record that is built and then looked up is read: a subject whose stored
/// record holds no member is not found by one that names it, as it is not by
/// the pattern written in the read's place.
#[dialog_common::test]
async fn it_requires_a_member_of_a_record_it_looks_up() -> Result<()> {
    let optional = ["(?t :todo/title ?x)", "(?t :todo/flag (option ?y))"];
    for looked_up in [
        &["(?t :todo/plain {:x ?x :y (some ?y)})"][..],
        &["(?r = {:x ?x :y (some ?y)})", "(?t :todo/plain ?r)"],
    ] {
        let mut premises = optional.to_vec();
        premises.extend(looked_up);
        let rows = answers("{:x ?x :y ?y}", &premises).await?;
        assert_eq!(rows, [FIRST], "{looked_up:?}");
    }
    Ok(())
}

/// A rule may conclude the variable itself where a premise requires it.
#[dialog_common::test]
async fn it_concludes_a_member_a_premise_requires() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit(TODOS).await?;
    notebook
        .submit(
            "(concept :todo/copy :the app.todo/copy :as text)
             (rule (deduce (?t :todo/copy (text ?y)))
               (?t :todo/flag (option ?y)) (?t :todo/raw {:y (some ?y)}))",
        )
        .await?;
    let rows = notebook.submit("(select (?t :todo/copy ?v))").await?.0;
    assert_eq!(rows, [r#"(t:1 :todo/copy "f")"#]);
    Ok(())
}

/// A given record that is spread into another is read where a pattern names
/// its member beside what it is spread into, or out of another rest or run of
/// the same value. Where nothing gives it, it is built, and keeps every row.
#[dialog_common::test]
async fn it_requires_a_member_of_a_record_spread_into_another() -> Result<()> {
    let optional = ["(?t :todo/title ?x)", "(?t :todo/flag (option ?y))"];
    for spread in [
        &[r#"({:a "k" ... ?r} = {:a "k" :x ?b :y (some ?y)})"#][..],
        &[
            r#"(?q = {:a "k" ... ?r})"#,
            r#"(?q = {:a "k" ... ?s})"#,
            "(?s = {:x ?b :y (some ?y)})",
        ],
        &[
            r#"({:a "k" ... ?r} = {:a "k" ... ?s})"#,
            "(?s = {:x ?b :y (some ?y)})",
        ],
        &[
            "(?m = [?r])",
            r#"(?q = ["k" ... ?m])"#,
            r#"(?q = ["k" ... ?n])"#,
            "(?n = [{:x ?b :y (some ?y)}])",
        ],
    ] {
        let mut premises = optional.to_vec();
        premises.push("(?t :todo/plain ?r)");
        premises.extend(spread);
        let rows = answers("{:x ?x :y ?y}", &premises).await?;
        assert_eq!(rows, [FIRST], "{spread:?}");
    }
    let mut built = optional.to_vec();
    built.extend(["(?r = {:x ?x :y (option ?y)})", r#"(?q = {:a "k" ... ?r})"#]);
    assert_eq!(answers("{:x ?x :y (option ?y)}", &built).await?, ALL);
    Ok(())
}

/// Numbers that are the same every run (splitmix64).
struct Dice(u64);

impl Dice {
    fn below(&mut self, bound: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        ((mixed ^ (mixed >> 31)) % bound as u64) as usize
    }

    fn shuffle<T>(&mut self, items: &mut [T]) {
        for at in (1..items.len()).rev() {
            items.swap(at, self.below(at + 1));
        }
    }
}

/// A premise that sets two sides equal, the one or the other first.
fn equal(dice: &mut Dice, one: &str, other: &str) -> String {
    match dice.below(2) {
        0 => format!("({one} = {other})"),
        _ => format!("({other} = {one})"),
    }
}

/// What a value is wrapped in, `_` standing for it: a map or a list that
/// holds it, or one it is spread into, whose keys are then its own too.
const WRAPPERS: [&str; 7] = [
    "{:a _}",
    "[_]",
    r#"{:a "k" :b _}"#,
    r#"["k" _]"#,
    "{:a [_]}",
    r#"{:s0 "k" ... _}"#,
    r#"["k" ... _]"#,
];

/// Up to three wrappers to put a record in, the innermost first: a map is
/// spread into a map, and a list into a list.
fn wrappers(dice: &mut Dice) -> Vec<String> {
    let mut wrappers: Vec<String> = Vec::new();
    for _ in 0..dice.below(4) {
        let list = wrappers.last().is_some_and(|last| last.starts_with('['));
        let wrapper = loop {
            let wrapper = WRAPPERS[dice.below(WRAPPERS.len())];
            if !wrapper.contains("...") || wrapper.starts_with('[') == list {
                break wrapper;
            }
        };
        // Each spread of a map names a key of its own.
        wrappers.push(wrapper.replace(":s0", &format!(":s{}", wrappers.len())));
    }
    wrappers
}

/// `inner` inside `wrappers`, the innermost first. Any level may be held by a
/// variable, one or a chain of them, that a premise in `premises` sets equal
/// to it, and one that is spread is. `name` starts each variable.
fn nested(
    dice: &mut Dice,
    inner: &str,
    wrappers: &[String],
    name: &str,
    premises: &mut Vec<String>,
) -> String {
    let mut value = inner.to_string();
    let mut variables = 0;
    for level in 0..=wrappers.len() {
        let spread = wrappers.get(level).is_some_and(|it| it.contains("..."));
        for _ in 0..dice.below(3).max(usize::from(spread)) {
            let variable = format!("?{name}{variables}");
            variables += 1;
            premises.push(equal(dice, &variable, &value));
            value = variable;
        }
        if let Some(wrapper) = wrappers.get(level) {
            value = wrapper.replace('_', &value);
        }
    }
    value
}

/// A record reached through other records, through lists, through records and
/// lists it is spread into, through the two sides of one `=` and through
/// chains of them is read, as it is where a
/// pattern stands beside it: it has to hold the member. The same premises
/// where nothing gives the record build it, and keep every row.
#[dialog_common::test]
async fn it_requires_a_member_however_deep_the_record_is_reached() -> Result<()> {
    let mut dice = Dice(1262);
    for program in 0..240 {
        let given = program % 2 == 0;
        let mut premises = match dice.below(2) {
            0 => vec![
                "(?t :todo/title ?x)".into(),
                "(?t :todo/flag (option ?y))".into(),
            ],
            _ => vec!["(?t :app.c/opt {:x ?x :y (option ?y)})".to_string()],
        };
        if given {
            premises.push("(?t :todo/raw ?r)".into());
        }
        let wrappers = wrappers(&mut dice);
        let whole = nested(&mut dice, "?r", &wrappers, "p", &mut premises);
        let pattern = if given {
            "{:x ?a :y (some ?y) :in ?i}"
        } else {
            "{:x ?x :y (option ?y)}"
        };
        let parts = nested(&mut dice, pattern, &wrappers, "q", &mut premises);
        premises.push(equal(&mut dice, &whole, &parts));
        dice.shuffle(&mut premises);
        let body = premises.join(" ");

        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        notebook.submit(TODOS).await?;
        notebook
            .submit(
                "(rule (deduce (?t :app.c/opt {:x ?x :y (option ?y)}))
                   (?t :todo/title ?x) (?t :todo/flag (option ?y)))",
            )
            .await?;
        let concluded = if given {
            "{:x ?x :y ?y}"
        } else {
            "{:x ?x :y (option ?y)}"
        };
        notebook
            .submit(&format!(
                "(rule (deduce (?t :app.c/read {concluded})) {body})"
            ))
            .await?;
        let mut rows = notebook.submit("(select (?t :app.c/read ?v))").await?.0;
        rows.sort();
        let expected: &[&str] = if given { &[FIRST] } else { &ALL };
        let rows: Vec<_> = rows
            .iter()
            .map(|row| row.replace(":app.c/", ":c/"))
            .collect();
        assert_eq!(rows, expected, "{body}");
    }
    Ok(())
}

/// The record is a concept's no claim is written for, whose member may be
/// missing: a reader that asks for the member leaves the subject out, in
/// every order of its premises and whichever concept is defined first.
#[dialog_common::test]
async fn it_requires_the_member_of_a_concept_with_no_claim() -> Result<()> {
    let concept = "(rule (deduce (?t :app.c/oth {:x ?x :y (option ?y)}))
           (?t :todo/title ?x) (?t :todo/other (option ?y)))";
    let premises = [
        "(?t :todo/title ?x)",
        "(?t :todo/flag (option ?y))",
        "(?t :app.c/oth {:y (some ?y)})",
    ];
    for order in [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ] {
        let when = order.map(|at: usize| premises[at]).join(" ");
        let reader = format!("(rule (deduce (?t :app.c/read {{:x ?x :y ?y}})) {when})");
        for documents in [
            vec![format!("{concept} {reader}")],
            vec![format!("{reader} {concept}")],
            vec![concept.to_string(), reader.clone()],
        ] {
            let mut notebook = Notebook::open().await?;
            notebook
                .submit(
                    r#"(concept :todo/title :the xyz.todo/title :as text)
                       (concept :todo/flag :the xyz.todo/flag :as text)
                       (concept :todo/other :the xyz.todo/other :as text)
                       (assert (t:1 :todo/title "has both"))
                       (assert (t:1 :todo/flag "f"))
                       (assert (t:1 :todo/other "f"))
                       (assert (t:2 :todo/title "has none"))
                       (assert (t:3 :todo/title "has a flag"))
                       (assert (t:3 :todo/flag "f"))"#,
                )
                .await?;
            for document in &documents {
                notebook.submit(document).await?;
            }
            assert_eq!(
                notebook.submit("(select (?t :app.c/read ?v))").await?.0,
                [r#"(t:1 :app.c/read {:x "has both" :y "f"})"#],
                "{documents:?}"
            );
        }
    }
    Ok(())
}
