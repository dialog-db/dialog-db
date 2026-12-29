//! `(some ?x)` takes a value that may be missing and skips what has none, where
//! `(option ?x)` keeps it without the value. What is skipped is the smallest
//! thing the mark stands in: the values one aggregate is made of, a row, an
//! `(option …)` part, one fact of an effect, a condition, else the match. A
//! plain variable that may be missing is refused in all of them.

use anyhow::Result;
use dialog_corpus::{Changes, Statement as _};
use dialog_notation::Error;
use dialog_notation::apply::Writer;
use dialog_repository::helpers::arrive;

#[path = "support/optional.rs"]
mod support;
use support::{
    ANY, CONCEPTS, Case, FACTS, ITEM, LIST, Program, ROWS, answers, filled, refusals, unrefused,
};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(not(target_arch = "wasm32"))]
#[path = "support/filesystem.rs"]
mod filesystem;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A head, a record or a list that says `(some ?x)` skips the match.
const MATCHES: &[Case] = &[
    Case {
        rule: "(rule (deduce (?i :item/any %note)) ITEM)",
        select: ANY,
        answers: [
            &[r#"(i:1 :item/any "oat")"#],
            &[
                r#"(i:1 :item/any "oat")"#,
                r#"(i:2 :item/any "free range")"#,
            ],
            &[],
        ],
    },
    Case {
        rule: "(rule (deduce (?i :item/any {:name ?name :note %note})) ITEM)",
        select: ANY,
        answers: [
            &[r#"(i:1 :item/any {:name "Milk" :note "oat"})"#],
            &[
                r#"(i:1 :item/any {:name "Milk" :note "oat"})"#,
                r#"(i:2 :item/any {:name "Eggs" :note "free range"})"#,
            ],
            &[],
        ],
    },
    // The match, not only the record or the list inside.
    Case {
        rule: "(rule (deduce (?i :item/any {:name ?name :in {:note %note}})) ITEM)",
        select: ANY,
        answers: [
            &[r#"(i:1 :item/any {:in {:note "oat"} :name "Milk"})"#],
            &[
                r#"(i:1 :item/any {:in {:note "oat"} :name "Milk"})"#,
                r#"(i:2 :item/any {:in {:note "free range"} :name "Eggs"})"#,
            ],
            &[],
        ],
    },
    // In a list anywhere, since none is ever left out before the others.
    Case {
        rule: "(rule (deduce (?i :item/any [%note ?name])) ITEM)",
        select: ANY,
        answers: [
            &[r#"(i:1 :item/any ["oat" "Milk"])"#],
            &[
                r#"(i:1 :item/any ["oat" "Milk"])"#,
                r#"(i:2 :item/any ["free range" "Eggs"])"#,
            ],
            &[],
        ],
    },
    // One an equality builds.
    Case {
        rule: "(rule (deduce (?i :item/any ?both)) ITEM (?both = {:name ?name :note %note}))",
        select: ANY,
        answers: [
            &[r#"(i:1 :item/any {:name "Milk" :note "oat"})"#],
            &[
                r#"(i:1 :item/any {:name "Milk" :note "oat"})"#,
                r#"(i:2 :item/any {:name "Eggs" :note "free range"})"#,
            ],
            &[],
        ],
    },
    // The page, and only the part inside an `(option …)`.
    Case {
        rule: "(view/html (?i :item/view [:p ?name [:b %note]]) ITEM)",
        select: "(select (?i :item/view {:html ?x}))",
        answers: [
            &[r#"(i:1 :item/view {:html [:p "Milk" [:b "oat"]]})"#],
            &[
                r#"(i:1 :item/view {:html [:p "Milk" [:b "oat"]]})"#,
                r#"(i:2 :item/view {:html [:p "Eggs" [:b "free range"]]})"#,
            ],
            &[],
        ],
    },
    Case {
        rule: "(view/html (?i :item/view [:p ?name (option [:b %note])]) ITEM)",
        select: "(select (?i :item/view {:html ?x}))",
        answers: [
            &[
                r#"(i:1 :item/view {:html [:p "Milk" [:b "oat"]]})"#,
                r#"(i:2 :item/view {:html [:p "Eggs"]})"#,
            ],
            &[
                r#"(i:1 :item/view {:html [:p "Milk" [:b "oat"]]})"#,
                r#"(i:2 :item/view {:html [:p "Eggs" [:b "free range"]]})"#,
            ],
            &[
                r#"(i:1 :item/view {:html [:p "Milk"]})"#,
                r#"(i:2 :item/view {:html [:p "Eggs"]})"#,
            ],
        ],
    },
];

/// A formula, a comparison and another condition hold only where there is a
/// value, and a plain `?x` elsewhere is right after one. `unless` holds where
/// there is none.
const CONDITIONS: &[Case] = &[
    Case {
        rule: "(rule (deduce (?i :item/any {:name ?name :long ?n})) ITEM (%note text-length ?n))",
        select: ANY,
        answers: [
            &[r#"(i:1 :item/any {:long 3 :name "Milk"})"#],
            &[
                r#"(i:1 :item/any {:long 3 :name "Milk"})"#,
                r#"(i:2 :item/any {:long 10 :name "Eggs"})"#,
            ],
            &[],
        ],
    },
    Case {
        rule: "(rule (deduce (?i :item/any {:name ?name :note ?note})) ITEM (%note = \"oat\"))",
        select: ANY,
        answers: [
            &[r#"(i:1 :item/any {:name "Milk" :note "oat"})"#],
            &[r#"(i:1 :item/any {:name "Milk" :note "oat"})"#],
            &[],
        ],
    },
    Case {
        rule: "(rule (deduce (?i :item/any ?size)) ITEM (?i :item/size %size))",
        select: ANY,
        answers: [
            &["(i:1 :item/any 2)"],
            &["(i:1 :item/any 2)", "(i:2 :item/any 12)"],
            &[],
        ],
    },
    // Another condition, which reads it as its value or its subject.
    Case {
        rule: "(rule (deduce (?i :item/tag \"oat\")) (?i :item/name \"Eggs\")) \
               (rule (deduce (?i :item/any (max ?other))) ITEM (?j :item/tag %note) (?j :item/name ?other))",
        select: ANY,
        answers: [
            &[r#"(i:1 :item/any "Eggs")"#],
            &[r#"(i:1 :item/any "Eggs")"#],
            &[],
        ],
    },
    Case {
        rule: "(concept :item/pal :the demo.item/pal :as (option entity)) \
               (rule (deduce (?i :item/pal i:2)) (?i :item/note \"oat\")) \
               (rule (deduce (?i :item/any ?other)) ITEM (?i :item/pal (option ?pal)) \
                ((some ?pal) :item/name ?other))",
        select: ANY,
        answers: [
            &[r#"(i:1 :item/any "Eggs")"#],
            &[r#"(i:1 :item/any "Eggs")"#],
            &[],
        ],
    },
    Case {
        rule: "(rule (deduce (?i :item/any ?name)) ITEM (unless (%note = \"oat\")))",
        select: ANY,
        answers: [
            &[r#"(i:2 :item/any "Eggs")"#],
            &[r#"(i:2 :item/any "Eggs")"#],
            &[r#"(i:1 :item/any "Milk")"#, r#"(i:2 :item/any "Eggs")"#],
        ],
    },
];

/// An aggregate and a row skip the values that are missing, and nothing else in
/// the same rule does. What gathers has `0`, `#{}` or `[]` where there is none;
/// a `max` has no value.
const GATHERED: &[Case] = &[
    Case {
        rule: "(rule (deduce (?l :list/all (count %note))) ROWS)",
        select: LIST,
        answers: [
            &["(l:1 :list/all 1)"],
            &["(l:1 :list/all 2)"],
            &["(l:1 :list/all 0)"],
        ],
    },
    // With `(option ?x)` a missing value is one value more, however many miss it.
    Case {
        rule: "(rule (deduce (?l :list/all (count (option ?note)))) ROWS)",
        select: LIST,
        answers: [
            &["(l:1 :list/all 2)"],
            &["(l:1 :list/all 2)"],
            &["(l:1 :list/all 1)"],
        ],
    },
    Case {
        rule: "(rule (deduce (?l :list/all (count [?name %note]))) ROWS)",
        select: LIST,
        answers: [
            &["(l:1 :list/all 1)"],
            &["(l:1 :list/all 2)"],
            &["(l:1 :list/all 0)"],
        ],
    },
    Case {
        rule: "(rule (deduce (?l :list/all (count [?name (option ?note)]))) ROWS)",
        select: LIST,
        answers: [
            &["(l:1 :list/all 2)"],
            &["(l:1 :list/all 2)"],
            &["(l:1 :list/all 2)"],
        ],
    },
    Case {
        rule: "(rule (deduce (?l :list/all (distinct %note))) ROWS)",
        select: LIST,
        answers: [
            &[r#"(l:1 :list/all #{"oat"})"#],
            &[r#"(l:1 :list/all #{"free range" "oat"})"#],
            &["(l:1 :list/all #{})"],
        ],
    },
    Case {
        rule: "(rule (deduce (?l :list/all (distinct {:name ?name :note %note}))) ROWS)",
        select: LIST,
        answers: [
            &[r#"(l:1 :list/all #{{:name "Milk" :note "oat"}})"#],
            &[r#"(l:1 :list/all #{{:name "Milk" :note "oat"} {:name "Eggs" :note "free range"}})"#],
            &["(l:1 :list/all #{})"],
        ],
    },
    Case {
        rule: "(rule (deduce (?l :list/all (max %size))) ROWS)",
        select: LIST,
        answers: [&["(l:1 :list/all 2)"], &["(l:1 :list/all 12)"], &[]],
    },
    Case {
        rule: "(rule (deduce (?l :list/all (min %size))) ROWS)",
        select: LIST,
        answers: [&["(l:1 :list/all 2)"], &["(l:1 :list/all 2)"], &[]],
    },
    // Each aggregate of a record skips for itself.
    Case {
        rule: "(rule (deduce (?l :list/all {:all (count ?i) :any (count (option ?note)) \
               :noted (count %note) :pairs (count [?name %note]) :sized (count %size)})) ROWS)",
        select: LIST,
        answers: [
            &["(l:1 :list/all {:all 2 :any 2 :noted 1 :pairs 1 :sized 1})"],
            &["(l:1 :list/all {:all 2 :any 2 :noted 2 :pairs 2 :sized 2})"],
            &["(l:1 :list/all {:all 2 :any 1 :noted 0 :pairs 0 :sized 0})"],
        ],
    },
    Case {
        rule: "(rule (deduce (?l :list/all {:name ?t :rows [... (distinct %note)]})) ROWS)",
        select: LIST,
        answers: [
            &[r#"(l:1 :list/all {:name "Groceries" :rows ["oat"]})"#],
            &[r#"(l:1 :list/all {:name "Groceries" :rows ["free range" "oat"]})"#],
            &[r#"(l:1 :list/all {:name "Groceries" :rows []})"#],
        ],
    },
    // One gather passes over the row the other shows without the note.
    Case {
        rule: "(rule (deduce (?l :list/all {:all [... {?name [?name (option ?note)]}] \
               :noted [... {?name [?name %note]}]})) ROWS)",
        select: LIST,
        answers: [
            &[r#"(l:1 :list/all {:all [["Eggs"] ["Milk" "oat"]] :noted [["Milk" "oat"]]})"#],
            &[
                r#"(l:1 :list/all {:all [["Eggs" "free range"] ["Milk" "oat"]] :noted [["Eggs" "free range"] ["Milk" "oat"]]})"#,
            ],
            &[r#"(l:1 :list/all {:all [["Eggs"] ["Milk"]] :noted []})"#],
        ],
    },
    // What orders the rows may be what is missing.
    Case {
        rule: "(rule (deduce (?l :list/all {:name ?t :rows [... {%size ?name}]})) ROWS)",
        select: LIST,
        answers: [
            &[r#"(l:1 :list/all {:name "Groceries" :rows ["Milk"]})"#],
            &[r#"(l:1 :list/all {:name "Groceries" :rows ["Milk" "Eggs"]})"#],
            &[r#"(l:1 :list/all {:name "Groceries" :rows []})"#],
        ],
    },
    Case {
        rule: "(view/html (?l :list/view [:ul ... (distinct [:li ?name [:b %note]])]) ROWS)",
        select: "(select (?l :list/view {:html ?x}))",
        answers: [
            &[r#"(l:1 :list/view {:html [:ul [:li "Milk" [:b "oat"]]]})"#],
            &[
                r#"(l:1 :list/view {:html [:ul [:li "Eggs" [:b "free range"]] [:li "Milk" [:b "oat"]]]})"#,
            ],
            &["(l:1 :list/view {:html [:ul]})"],
        ],
    },
];

/// A part of a list is read as a member of a record is, wherever the list is.
const PARTS: &[Case] = &[
    Case {
        rule: "(concept :item/pair :the demo.item/pair :as any) \
               (rule (deduce (?i :item/pair [?name (option ?note)])) ITEM) \
               (rule (deduce (?i :item/any %note)) (?i :item/pair [_ (option ?note)]))",
        select: ANY,
        answers: [
            &[r#"(i:1 :item/any "oat")"#],
            &[
                r#"(i:1 :item/any "oat")"#,
                r#"(i:2 :item/any "free range")"#,
            ],
            &[],
        ],
    },
    Case {
        rule: "(concept :item/pair :the demo.item/pair :as any) \
               (rule (deduce (?i :item/pair {:in [?name (option ?note)]})) ITEM) \
               (rule (deduce (?i :item/any %note)) (?i :item/pair {:in [_ (option ?note)]}))",
        select: ANY,
        answers: [
            &[r#"(i:1 :item/any "oat")"#],
            &[
                r#"(i:1 :item/any "oat")"#,
                r#"(i:2 :item/any "free range")"#,
            ],
            &[],
        ],
    },
    Case {
        rule: "(concept :item/pair :the demo.item/pair :as any) \
               (rule (deduce (?i :item/pair [{:name ?name :note (option ?note)}])) ITEM) \
               (rule (deduce (?i :item/any %note)) (?i :item/pair [{:name _ :note (option ?note)}]))",
        select: ANY,
        answers: [
            &[r#"(i:1 :item/any "oat")"#],
            &[
                r#"(i:1 :item/any "oat")"#,
                r#"(i:2 :item/any "free range")"#,
            ],
            &[],
        ],
    },
];

fn cases() -> impl Iterator<Item = &'static Case> {
    let matches = MATCHES.iter().chain(PARTS);
    matches.chain(CONDITIONS).chain(GATHERED)
}

#[dialog_common::test]
async fn it_skips_what_is_missing() -> Result<()> {
    for case in cases() {
        let notebook = Notebook::open().await?;
        answers(&notebook.branch, &notebook.operator, case, "some").await?;
    }
    Ok(())
}

/// The same on the filesystem. A web page has none of its own; there the
/// provider is the one `it_skips_what_is_missing` runs on.
#[cfg(not(target_arch = "wasm32"))]
#[tokio::test]
async fn it_skips_what_is_missing_on_the_filesystem() -> Result<()> {
    for case in [&MATCHES[1], &CONDITIONS[0], &GATHERED[2], &GATHERED[10]] {
        let root = tempfile::tempdir()?;
        let (session, branch) = filesystem::branch(root.path()).await?;
        answers(&branch, &session, case, "some").await?;
    }
    Ok(())
}

/// A plain variable that may be missing is refused in each of the places, for
/// that reason, and names what to write there.
#[dialog_common::test]
fn it_refuses_a_plain_variable_and_says_what_to_write() -> Result<()> {
    let mut wrong = Vec::new();
    for case in cases() {
        let rule = filled(case.rule, None);
        // `?size` alone is one condition that reads it as there.
        if !rule.contains('?') || case.rule.contains("(?i :item/size %size)") {
            continue;
        }
        // A plain one in what `(option FORM)` marks is what that leaves out.
        if !case.rule.contains('%') || case.rule.contains("(option [:b %note])") {
            continue;
        }
        let found = refusals(&rule)?;
        let named = found.iter().any(|error| {
            let said = error.to_string();
            said.contains("(some ?note)") || said.contains("(some ?size)")
        });
        if !named {
            wrong.push(format!("{rule}: {found:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// `coalesce` takes the value with `(option ?x)`, since it says what stands
/// where there is none, and no other formula takes one so marked. What a `max`
/// or a `min` goes by is there.
#[dialog_common::test]
fn it_takes_an_optional_input_in_coalesce_only() -> Result<()> {
    const GIVEN: &str = "(rule (deduce (?i :item/any {:name ?name :out ?out})) ITEM";
    for (condition, taken) in [
        (
            "({:source (option ?note) :fallback \"-\"} coalesce ?out)",
            true,
        ),
        (
            "({:source (some ?note) :fallback \"-\"} coalesce ?out)",
            true,
        ),
        ("({:source ?note :fallback \"-\"} coalesce ?out)", false),
        ("((some ?note) text-length ?out)", true),
        ("((option ?note) text-length ?out)", false),
        ("(?note text-length ?out)", false),
    ] {
        let rule = filled(&format!("{GIVEN} {condition})"), None);
        let found = refusals(&rule)?;
        assert_eq!(found.is_empty(), taken, "{rule}: {found:?}");
    }
    let rule = filled(
        "(rule (deduce (?l :list/all (max (option ?size)))) ROWS)",
        None,
    );
    let found = refusals(&rule)?;
    assert!(
        matches!(&found[..], [error] if error.to_string().contains("(max (some ?size))")),
        "{found:?}"
    );
    Ok(())
}

/// An effect leaves out the one fact `(some ?x)` stands in and makes the others.
#[dialog_common::test]
async fn it_skips_one_fact_of_an_effect() -> Result<()> {
    const GO: &str = "(rule (_ :item/go! {:item ?i}) (?i :item/name ?name) \
                      (?i :item/note (option ?note)) \
                      (assert (?i :item/told ?name)) (assert (?i :item/tag %note)))";
    let found = refusals(&filled(GO, None))?;
    assert!(
        matches!(&found[..], [Error::WritesUnmarked(_)]),
        "{found:?}"
    );
    let mut notebook = Notebook::open().await?;
    notebook.submit(CONCEPTS).await?;
    notebook.submit(FACTS).await?;
    notebook.submit(&filled(GO, Some("some"))).await?;
    notebook.submit("(:item/go! {:item i:1})").await?;
    notebook.submit("(:item/go! {:item i:2})").await?;
    let told = notebook.submit("(select (?i :item/told ?name))").await?;
    assert_eq!(
        told.0,
        [r#"(i:1 :item/told "Milk")"#, r#"(i:2 :item/told "Eggs")"#]
    );
    let tagged = notebook.submit("(select (?i :item/tag ?tag))").await?;
    assert_eq!(tagged.0, [r#"(i:1 :item/tag "oat")"#]);
    Ok(())
}

/// The same where the value is a part of a list, in a list, in one a record has
/// and in a record of a list.
#[dialog_common::test]
async fn it_skips_a_fact_that_says_a_part_of_a_list() -> Result<()> {
    for (one, other, read) in [
        ("[1 \"oat\"]", "[1]", "[_ (option ?note)]"),
        ("{:in [1 \"oat\"]}", "{:in [1]}", "{:in [_ (option ?note)]}"),
        (
            "[{:n 1 :t \"oat\"}]",
            "[{:n 1}]",
            "[{:n _ :t (option ?note)}]",
        ),
    ] {
        let go = format!(
            "(rule (_ :item/go! {{:item ?i}}) (?i :item/name ?name) (?i :item/any {read}) \
             (assert (?i :item/told ?name)) (assert (?i :item/tag %note)))"
        );
        let found = refusals(&filled(&go, None))?;
        assert!(
            matches!(&found[..], [Error::WritesUnmarked(_)]),
            "{read}: {found:?}"
        );
        let mut notebook = Notebook::open().await?;
        notebook.submit(CONCEPTS).await?;
        notebook.submit(FACTS).await?;
        let lists = format!("(assert (i:1 :item/any {one})) (assert (i:2 :item/any {other}))");
        notebook.submit(&lists).await?;
        notebook.submit(&filled(&go, Some("some"))).await?;
        notebook.submit("(:item/go! {:item i:1})").await?;
        notebook.submit("(:item/go! {:item i:2})").await?;
        let told = notebook.submit("(select (?i :item/told ?name))").await?;
        assert_eq!(told.0.len(), 2, "{read}: {:?}", told.0);
        let tagged = notebook.submit("(select (?i :item/tag ?tag))").await?;
        assert_eq!(tagged.0, [r#"(i:1 :item/tag "oat")"#], "{read}");
    }
    Ok(())
}

/// A part of a list is there only where those before it are, so a condition that
/// asks for the last asks for each.
#[dialog_common::test]
async fn it_reads_the_parts_before_one_that_is_there() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CONCEPTS).await?;
    notebook
        .submit(
            "(assert (i:1 :item/any [1 \"a\" \"b\"])) (assert (i:2 :item/any [1 \"a\"])) \
             (assert (i:3 :item/any [1]))",
        )
        .await?;
    notebook
        .submit(
            "(rule (deduce (?i :item/tag (some ?last))) \
             (?i :item/any [_ (option ?first) (option ?last)]))",
        )
        .await?;
    let tagged = notebook.submit("(select (?i :item/tag ?tag))").await?;
    assert_eq!(tagged.0, [r#"(i:1 :item/tag "b")"#]);
    Ok(())
}

/// The rules the branch holds, each with its entity, as they are shown.
async fn shown<E: Writer>(program: &Program<'_, E>) -> Result<Vec<String>> {
    let rows = program.rows("(select (?def :syntax ?form))").await?;
    Ok(rows
        .into_iter()
        .filter(|row| !row.contains(" :syntax '(concept "))
        .collect())
}

/// The form a row of [`shown`] holds.
fn form(row: &str) -> &str {
    let (_, form) = row.split_once(" :syntax '").expect("a form");
    form.strip_suffix(')').expect("a row")
}

/// What is stored is shown with the mark, and saved as it is shown it is the
/// same rule under the same entity. The exception is a rule whose rows are in
/// the order of what may be missing, which is shown as a refusal.
#[dialog_common::test]
async fn it_shows_the_mark_and_takes_what_it_shows() -> Result<()> {
    let mut wrong = Vec::new();
    for case in cases() {
        let rule = filled(case.rule, Some("some"));
        let notebook = Notebook::open().await?;
        let mut author = Program::open(&notebook.branch, &notebook.operator).await?;
        author.write(&rule).await?;
        let stored = shown(&author).await?;
        assert!(!stored.is_empty(), "{rule}");
        if case.rule.contains("{%size ?name}") {
            assert!(
                stored.iter().any(|row| row.contains("(refusal ")),
                "{rule}: {stored:?}"
            );
            continue;
        }
        // `(option [:b ?note])` leaves the element out by a plain variable too,
        // and is shown so. What equals a constant is read as that constant.
        let marked = rule.contains("(some ")
            && !rule.contains("(option [:b (some ")
            && !rule.contains(r#"?note)) ((some ?note) = "oat")"#);
        if marked && !stored.iter().any(|row| row.contains("(some ")) {
            wrong.push(format!("{rule} is shown as {stored:?}"));
        }
        let notebook = Notebook::open().await?;
        let mut second = Program::open(&notebook.branch, &notebook.operator).await?;
        // A concept the case declares for itself comes first.
        if let Some((concept, _)) = rule.split_once("entity)) ") {
            second.write(&format!("{concept}entity))")).await?;
        }
        let forms: Vec<_> = stored.iter().map(|row| form(row)).collect();
        match second.write(&forms.join("\n")).await {
            Ok(()) => {
                let again = shown(&second).await?;
                if again != stored {
                    wrong.push(format!("{rule}: {stored:?} is saved as {again:?}"));
                }
            }
            Err(error) => wrong.push(format!("{rule}: {error:#}")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A rule an older release stored with a plain variable, where that skipped
/// what `(some ?x)` skips, is that rule: writing it with the mark stores
/// nothing, and it answers as it did.
#[dialog_common::test]
async fn it_stores_what_a_plain_variable_was_stored_as() -> Result<()> {
    for (rule, select, expected) in [
        (
            format!("(rule (deduce (?i :item/any ?n)) {ITEM} (%note text-length ?n))"),
            ANY,
            "(i:1 :item/any 3)",
        ),
        (
            format!("(rule (deduce (?i :item/any [?name %note])) {ITEM})"),
            ANY,
            r#"(i:1 :item/any ["Milk" "oat"])"#,
        ),
        (
            format!("(rule (deduce (?l :list/all (count %note))) {ROWS})"),
            LIST,
            "(l:1 :list/all 1)",
        ),
        (
            format!("(rule (deduce (?l :list/all [... (distinct %note)])) {ROWS})"),
            LIST,
            r#"(l:1 :list/all ["oat"])"#,
        ),
    ] {
        let notebook = Notebook::open().await?;
        let (branch, env) = (&notebook.branch, &notebook.operator);
        let mut reader = Program::open(branch, env).await?;
        reader.write(FACTS).await?;
        let mut changes = Changes::new();
        for stored in unrefused(&filled(&rule, None))? {
            stored.assert(&mut changes);
        }
        arrive(branch, env, changes).await?;
        let arrived = shown(&reader).await?;
        // A list of a set is made by two rules, and is shown as a refusal.
        let set = rule.contains("[... (distinct ");
        assert!(
            arrived
                .iter()
                .any(|row| row.contains(if set { "(refusal " } else { "(some " })),
            "{rule}: {arrived:?}"
        );
        assert_eq!(reader.rows(select).await?, [expected], "{rule}");
        reader.write(&filled(&rule, Some("some"))).await?;
        let written = shown(&reader).await?;
        match set {
            // The rule that makes the set is known once it is written here.
            true => {
                let [one, other] = [&written, &arrived].map(|rows| {
                    let entity = |row: &String| row.split(" :syntax ").next().map(str::to_string);
                    rows.iter().map(entity).collect::<Vec<_>>()
                });
                assert_eq!(one, other, "{rule}");
            }
            false => assert_eq!(written, arrived, "{rule}"),
        }
        assert_eq!(reader.rows(select).await?, [expected], "{rule}");
    }
    Ok(())
}

/// A macro's pattern takes a form that has a key or one that leaves it out, so
/// there is nothing to skip: `(some ?x)` is refused there and names both ways to
/// write it. A use passes the mark on, and so does what the macro makes.
#[dialog_common::test]
async fn it_marks_a_macros_forms_and_not_its_pattern() -> Result<()> {
    const PATTERN: &str = "(rule (deduce (?f :syntax-expansion* `(assert (?i :item/tag ?tag)))) \
                           (?f :syntax-form `(app/tag ?i {:tag TAG})))";
    let mut notebook = Notebook::open().await?;
    notebook.submit(CONCEPTS).await?;
    notebook.submit(FACTS).await?;
    let marked = PATTERN.replace("TAG", "(some ?tag)");
    let said = match notebook.submit(&marked).await {
        Ok(_) => anyhow::bail!("{marked} is taken"),
        Err(error) => format!("{error:#}"),
    };
    assert!(
        said.contains("`:tag ?tag`") && said.contains("`:tag (option ?tag)`"),
        "{said}"
    );
    notebook.submit(&PATTERN.replace("TAG", "?tag")).await?;
    notebook
        .submit(
            "(rule (deduce (?f :syntax-expansion* `(rule (deduce (?i :item/any ?value)) \
             (?i :item/name _) (?i :item/note (option ?note))))) \
             (?f :syntax-form `(app/copy ?i ?note ?value)))",
        )
        .await?;
    notebook
        .submit("(app/copy ?i ?note {:note (some ?note)})")
        .await?;
    assert_eq!(
        notebook.submit(ANY).await?.0,
        [r#"(i:1 :item/any {:note "oat"})"#]
    );
    Ok(())
}

/// The word is the notation's: no rule or claim has it for its name.
#[dialog_common::test]
fn it_keeps_the_word() -> Result<()> {
    for text in [
        "(rule (deduce (?x some ?y)) (?x text-length ?y))",
        "(rule (deduce (?f :syntax-expansion* `(assert (i:1 :item/tag ?tag)))) \
         (?f :syntax-form `(some ?tag)))",
    ] {
        assert!(!refusals(text)?.is_empty(), "{text}");
    }
    Ok(())
}
