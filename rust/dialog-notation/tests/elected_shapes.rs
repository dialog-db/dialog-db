//! A map, a tuple or a list written into a read says what the read elects
//! among, as a constant does: the values that would match it if each value
//! written in it were a blank of its type, and each variable one of the type
//! it has in the rule (#1753). So a value of another shape hides none, and
//! one of the shape that differs in a value does.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::live::{Live, Standing};
use dialog_repository::Download;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "(claim (:c/go any) :xyz.c/go)
    (claim (:k/e any) :xyz.k/e) (claim (:k/x any) :xyz.k/x)
    (claim (:k/w integer) :xyz.k/w)
    (assert (w:1 :k/w 5))";

/// A value a cell holds, one written after it, a read of the cell, and
/// whether it holds.
type Case = (&'static str, &'static str, &'static [&'static str], bool);

/// Two relations concluded from each other.
const CYCLE: &str = "(deduce (?x :k/e ?v) (?x :k/x ?v)) (deduce (?x :k/x ?v) (?x :k/e ?v))";

/// The same read, spelled each way a shape can be.
const TUPLES: &[&str] = &[
    "(?t :k/e [4 5])",
    "(?t :k/e [4 ?x])",
    "(?t :k/e [4 _])",
    "(?t :k/e [4 (integer ?x)])",
    "(?t :k/e ?v) (?v = [4 5])",
    "(?t :k/e ?v) (?v = [4 ?x])",
    "(?t :k/e ?v) (?v = ?w) (?w = [4 ?x])",
    "(?t :k/e [4 ?x]) (_ :k/w ?x)",
];
const MAPS: &[&str] = &[
    "(?t :k/e {:k 4})",
    "(?t :k/e {:k (integer ?x)})",
    "(?t :k/e ?v) (?v = {:k (natural ?x)})",
];
/// A claim of a type is read by its type, whatever the shape leaves open.
const TYPED: &[&str] = &["(?t :k/e [4 (integer ?x)])", "(?t :k/e [4 ?x]) (_ :k/w ?x)"];

const CASES: &[Case] = &[
    // Another kind of value.
    ("[4 5]", "4", TUPLES, true),
    ("[4 5]", "\"a\"", TUPLES, true),
    ("[4 5]", ":a", TUPLES, true),
    ("[4 5]", "{:k 4}", TUPLES, true),
    ("{:k 4}", "4", MAPS, true),
    ("{:k 4}", "[4 5]", MAPS, true),
    // Members of other types, another length and other keys.
    ("[4 5]", "[\"a\" 5]", TUPLES, true),
    ("[4 5]", "[4 5 6]", TUPLES, true),
    ("[4 5]", "[4]", TUPLES, true),
    ("[4 5]", "[]", TUPLES, true),
    ("[4 5]", "[4 \"a\"]", TYPED, true),
    ("{:k 4}", "{:k \"a\"}", MAPS, true),
    ("{:k 4}", "{:k 4 :j 2}", MAPS, true),
    ("{:k 4}", "{:j 4}", MAPS, true),
    // The shape, with other values in it.
    ("[4 5]", "[6 5]", TUPLES, false),
    ("{:k 4}", "{:k 5}", &["(?t :k/e {:k 4})"], false),
    // The newest value.
    ("4", "[4 5]", TUPLES, true),
    ("[6 5]", "[4 5]", TUPLES, true),
    ("\"a\"", "{:k 4}", MAPS, true),
    // A rest takes any longer value of the shape, so one stands and hides.
    (
        "[4 5]",
        "[\"a\"]",
        &["(?t :k/e [4 ... ?r])", "(?t :k/e [4 ... _])"],
        true,
    ),
    (
        "[4 5]",
        "[6 7 8]",
        &["(?t :k/e [4 ... ?r])", "(?t :k/e [4 ... _])"],
        false,
    ),
    ("{:k 4 :j 1}", "{:j 1}", &["(?t :k/e {:k ?x ... ?r})"], true),
    ("{:k 4}", "{:k 5 :j 1}", &["(?t :k/e {:k 4 ... _})"], false),
    // That a variable stands twice is no type.
    ("[1 1]", "[1 2]", &["(?t :k/e [?x ?x])"], false),
    ("[1 1]", "[1 2 3]", &["(?t :k/e [?x ?x])"], true),
    // A shape within one.
    (
        "[1 [2 3]]",
        "[1 [2 \"a\"]]",
        &["(?t :k/e [1 [2 (integer ?x)]])", "(?t :k/e [1 [2 3]])"],
        true,
    ),
    (
        "[1 [2 3]]",
        "[1 2]",
        &["(?t :k/e [1 ?v]) (?v = [2 ?x])", "(?t :k/e [1 [_ _]])"],
        true,
    ),
];

/// Declares a rule, a concept, two effects and an `induce` that hold `read`,
/// named by `at`, and gives a select of what each concludes.
fn forms(read: &str, at: usize) -> (String, Vec<String>) {
    let mut text = String::new();
    let mut selects = vec![format!("(select {read})")];
    for form in ["rule", "effect", "head", "induce"] {
        text += &format!("(claim (:out/{form}{at}* any) :xyz.out/{form}{at})");
        selects.push(format!("(select (?t :out/{form}{at}* ?v))"));
    }
    text += &format!(
        "(deduce (?t :out/rule{at}* true) {read})
         (concept (?t :c/v{at} {{:g ?g}}) (?t :c/go ?g) {read})
         (effect {read} @name :app/h{at} (assert (?t :out/head{at}* true)))
         (effect (?t :c/go ?g) @name :app/e{at} {read} (assert (?t :out/effect{at}* true)))
         (induce {{:when #{{(?t :c/go ?g) {read}}} :assert #{{(?t :out/induce{at}* true)}}}})"
    );
    selects.push(format!("(select (?t :c/v{at} {{:g ?g}}))"));
    (text, selects)
}

/// Every case, in every form, over values that are stored, and over ones a
/// rule concludes: asked once both are written, and live as they are, where
/// they are written and where they are pulled.
#[dialog_common::test]
async fn it_elects_among_the_values_of_a_shape_in_every_form() -> Result<()> {
    let mut wrong = Vec::new();
    for (first, second, reads, expected) in CASES {
        for (rule, from, to) in [
            ("", "k/e", "k/e"),
            ("(deduce (?x :k/e ?v) (?x :k/x ?v))", "k/e", "k/e"),
            ("(deduce (?x :k/e ?v) (?x :k/x ?v))", "k/x", "k/e"),
            ("(deduce (?x :k/e ?v) (?x :k/x ?v))", "k/e", "k/x"),
            (CYCLE, "k/e", "k/e"),
            (CYCLE, "k/x", "k/e"),
        ] {
            let mut text = format!("{CLAIMS} {rule}");
            let mut selects = Vec::new();
            for (at, read) in reads.iter().enumerate() {
                let (declared, asked) = forms(read, at);
                text += &declared;
                selects.extend(asked.into_iter().map(|select| (*read, select)));
            }
            let (mut here, mut there) = Notebook::open_two().await?;
            here.submit(&text).await?;
            let pull = async |there: &mut Notebook, here: &Notebook| -> Result<()> {
                there
                    .branch
                    .pull(Download::MinimalRanges)
                    .from(&here.branch)
                    .perform(&there.operator)
                    .await?;
                there.branch.refresh(&there.operator).await?;
                Ok(())
            };
            pull(&mut there, &here).await?;
            there.submit(&text).await?;
            let mut kept: [Vec<(Standing, usize)>; 2] = [Vec::new(), Vec::new()];
            for (notebook, kept) in [&mut here, &mut there].into_iter().zip(&mut kept) {
                for (_, select) in &selects {
                    let query = notebook.select(select)?;
                    kept.push((Live::new(notebook.branch.clone()).standing(&query)?, 0));
                }
            }
            // A write of a map, a tuple or a list replaces what the writer
            // sees of any of them, so each value is written where the other
            // is not seen yet: the second later, by the count of its
            // replica's commits.
            for turn in 0..3 {
                match turn {
                    0 => {
                        here.submit(&format!("(assert (t:1 :{from} {first}))"))
                            .await?;
                        for count in 0..4 {
                            there
                                .submit(&format!("(assert (w:2 :k/w {count}))"))
                                .await?;
                        }
                        there
                            .submit(&format!("(assert (t:1 :{to} {second}))"))
                            .await?;
                    }
                    1 => {
                        pull(&mut here, &there).await?;
                        pull(&mut there, &here).await?;
                    }
                    _ => {
                        here.submit("(assert (t:1 :c/go 1))").await?;
                        pull(&mut there, &here).await?;
                    }
                }
                for (notebook, kept) in [&mut here, &mut there].into_iter().zip(&mut kept) {
                    for (standing, rows) in kept {
                        if let Some(answers) = standing.poll(&notebook.operator).await? {
                            *rows = answers.len();
                        }
                    }
                }
            }
            for (place, (notebook, kept)) in
                [&mut here, &mut there].into_iter().zip(&kept).enumerate()
            {
                for ((read, select), (_, live)) in selects.iter().zip(kept) {
                    // An effect and an `induce` wrote while the first value
                    // was the newest, so only what they missed is wrong.
                    let wrote = ["effect", "head", "induce"]
                        .iter()
                        .any(|form| select.contains(&format!(":out/{form}")));
                    let anew = notebook.submit(select).await?.0.len();
                    if (anew > 0) != *expected && !(wrote && anew > 0) {
                        wrong.push(format!(
                            "{first} in {from}, then {second} in {to}, rule {rule}, place {place}, \
                             {read}, {select}: {anew}",
                        ));
                    }
                    if *live != anew {
                        wrong.push(format!(
                            "{first} then {second}, place {place}, {select}: anew {anew}, live {live}"
                        ));
                    }
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// `(max …)` and `(min …)` pick among the values of the shape too, and a
/// read of one layer or of each picks in it.
#[dialog_common::test]
async fn it_picks_among_the_values_of_a_shape() -> Result<()> {
    let mut wrong = Vec::new();
    let pick = |pick: &str, is: &str, layer: &str| {
        format!("(select ({layer} claim/{pick} {{:the :xyz.k/m :of ?t :is {is}}}))")
    };
    for (values, reads) in [
        // Every number is before every tuple, and text after them.
        (["4", "[4 5]", "\"a\""], &["[4 5]", "[4 ?x]"][..]),
        (["[\"a\" 1]", "[4 5]", "[1 2 3]"], &["[4 5]", "[4 ?x]"]),
        (["1", "{:k 4}", "true"], &["{:k 4}", "{:k (integer ?x)}"]),
    ] {
        for turn in 0..3 {
            for layer in ["memory", "session"] {
                let mut notebook = Notebook::open().await?;
                notebook.submit("(claim (:k/m* any) :xyz.k/m)").await?;
                for at in 0..3 {
                    let value = values[(at + turn) % 3];
                    notebook
                        .submit(&format!("(assert (t:1 :k/m* {value} :in :{layer}))"))
                        .await?;
                }
                for is in reads {
                    for by in ["max", "min", "many"] {
                        let select = pick(by, is, &format!(":{layer}"));
                        let rows = notebook.submit(&select).await?.0;
                        if rows.len() != 1 {
                            wrong.push(format!("{values:?} from {turn}, {select}: {rows:?}"));
                        }
                    }
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// Under `unless` a variable equal to a shape elects as it does outside: what
/// it negates is the read that would answer. So `[4 ?x]` of a rule in which
/// `?x` is an integer passes over a newer `[4 "a"]`.
#[dialog_common::test]
async fn it_elects_among_the_values_of_a_shape_under_unless() -> Result<()> {
    let mut wrong = Vec::new();
    for (first, second, shape, holds) in [
        ("[4 5]", "4", "[4 5]", true),
        ("[4 5]", "4", "[4 ?x]", true),
        ("[4 5]", "[4 5 6]", "[4 5]", true),
        ("[4 5]", "[4 5 6]", "[4 ?x]", true),
        ("[4 5]", "[4 \"a\"]", "[4 ?x]", true),
        ("[4 5]", "[6 5]", "[4 5]", false),
        ("[4 5]", "[6 5]", "[4 ?x]", false),
        ("{:k 5}", "{:k 5 :j 1}", "{:k ?x}", true),
        ("{:k 5}", "{:k 5 :j 1}", "{:k 5}", true),
    ] {
        let within = shape.replace("?x", "(integer _)");
        for rule in ["", "(deduce (?x :k/e ?v) (?x :k/x ?v))", CYCLE] {
            let (mut here, mut there) = Notebook::open_two().await?;
            let declared = here
                    .submit(&format!(
                        "{CLAIMS} {rule} (claim (:o/r* any) :xyz.o/r) (claim (:o/n* any) :xyz.o/n)
                 (deduce (?t :o/n* true) (?t :c/go ?n) (_ :k/w ?x) (?v = {shape}) (unless (?t :k/e ?v)))
                 (deduce (?t :o/r* true) (?t :c/go ?n) (_ :k/w ?x) (?v = {shape}) (?t :k/e ?v))
                 (assert (t:1 :c/go 1))"
                    ))
                    .await;
            if let Err(error) = declared {
                wrong.push(format!("{shape}: {error:#}"));
                continue;
            }
            for (to, from) in [(&there, &here)] {
                to.branch
                    .pull(Download::MinimalRanges)
                    .from(&from.branch)
                    .perform(&to.operator)
                    .await?;
                to.branch.refresh(&to.operator).await?;
            }
            here.submit(&format!("(assert (t:1 :k/e {first}))")).await?;
            for count in 0..4 {
                there
                    .submit(&format!(
                        "(claim (:c/go any) :xyz.c/go) (claim (:k/e any) :xyz.k/e)
                             (assert (w:2 :c/go {count}))"
                    ))
                    .await?;
            }
            there
                .submit(&format!("(assert (t:1 :k/e {second}))"))
                .await?;
            here.branch
                .pull(Download::MinimalRanges)
                .from(&there.branch)
                .perform(&here.operator)
                .await?;
            here.branch.refresh(&here.operator).await?;
            // A select takes the shape written in the negated read itself.
            let within = format!("(select (?t :c/go ?n) (?t :c/go 1) (unless (?t :k/e {within})))");
            for (select, holds) in [
                ("(select (t:1 :o/r* ?v))", holds),
                ("(select (t:1 :o/n* ?v))", !holds),
                (within.as_str(), !holds),
            ] {
                let rows = here.submit(select).await?.0;
                if rows.is_empty() == holds {
                    wrong.push(format!(
                        "{first} then {second}, {shape}, rule {rule}, {select}: {rows:?}"
                    ));
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}
