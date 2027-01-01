//! A map, a tuple or a list written into a read says what the read elects
//! among, as a constant does: the values that would match it if each value
//! written in it were a blank of its type, and each variable one of the type
//! it has in the rule (#1753). So a value of another shape hides none, and
//! one of the shape that differs in a value does.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::live::{Live, Standing};
use dialog_notation::{Analyzer, Step};
use dialog_repository::Download;

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "(concept :c/go :the xyz.c/go :as any)
    (concept :k/e :the xyz.k/e :as any) (concept :k/x :the xyz.k/x :as any)
    (concept :k/w :the xyz.k/w :as integer) (concept :k/y :the xyz.k/y :as any)
    (assert (w:1 :k/w 5))";

/// A value a cell holds, one written after it, a read of the cell, and
/// whether it holds.
type Case = (&'static str, &'static str, &'static [&'static str], bool);

/// A rule that copies `:k/x` into `:k/e`.
const COPIES: &str = "(rule (deduce (?x :k/e ?v)) (?x :k/x ?v))";
/// Two relations concluded from each other.
const CYCLE: &str =
    "(rule (deduce (?x :k/e ?v)) (?x :k/x ?v)) (rule (deduce (?x :k/x ?v)) (?x :k/e ?v))";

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
const SETS: &[&str] = &[
    "(?t :k/e #{4 5})",
    "(?t :k/e #{4 ... ?r})",
    "(?t :k/e ?v) (?v = #{4 5})",
    "(?t :k/e ?v) (?v = #{4 ... _})",
];
const RUNS: &[&str] = &[
    "(?t :k/e [... {:a ?x}])",
    "(?t :k/e [... {:a _}])",
    "(?t :k/e ?v) (?v = [... {:a ?x}])",
    "(?t :k/e ?v) (?v = [{:a 4} ... {:a ?x}])",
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
    // A set is one of the sets, whatever they hold.
    ("#{4 5}", "4", SETS, true),
    ("#{4 5}", "[4 5]", SETS, true),
    ("#{4 5}", "#{6}", SETS, false),
    ("#{4 5}", "#{\"a\"}", SETS, false),
    (
        "{:k #{4 5}}",
        "{:k 4}",
        &["(?t :k/e {:k #{4 ... ?r}})"],
        true,
    ),
    (
        "{:k #{4 5}}",
        "{:k #{6}}",
        &["(?t :k/e {:k #{4 ... ?r}})"],
        false,
    ),
    // Each item of a run is matched, and what the run took of them is a
    // tuple, which is the type of no item.
    ("[{:a 4} {:a 5}]", "4", RUNS, true),
    ("[{:a 4} {:a 5}]", "[{:a 4} 7]", RUNS, true),
    (
        "[{:a 4}]",
        "[{:a \"b\"}]",
        &["(?t :k/e [... {:a 4}])"],
        true,
    ),
    ("[{:a 4}]", "[{:a 5}]", &["(?t :k/e [... {:a 4}])"], false),
    ("[4 5 6]", "[4 5 \"a\"]", &["(?t :k/e [4 ... _ 6])"], true),
    ("[4 5 6]", "[4 5 7]", &["(?t :k/e [4 ... _ 6])"], false),
];

/// Declares a rule, a concept, two effects and an `induce` that hold `read`,
/// named by `at`, and gives a select of what each concludes. The effect that
/// `read` alone fires is left out where `read` names a second relation, since
/// an effect that reads several names a command.
fn forms(read: &str, at: usize) -> (String, Vec<String>) {
    let mut text = String::new();
    let mut selects = vec![asking(read)];
    let alone = !read.contains(":k/w");
    for form in ["rule", "effect", "head", "induce"] {
        if form == "head" && !alone {
            continue;
        }
        text += &format!("(concept :out/{form}{at} :the xyz.out/{form}{at} :as any)");
        selects.push(format!("(select (?t :out/{form}{at}* ?v))"));
    }
    text += &format!(
        "(concept :c/v{at} :the xyz.c/v{at} :as {{:g any}})
         (rule (deduce (?t :out/rule{at}* true)) {read})
         (rule (deduce (?t :c/v{at} {{:g ?g}})) (?t :c/go ?g) {read})
         (rule (?t :c/go! ?g) @name :app/e{at} {read} (assert (?t :out/effect{at}* true)))
         (induce {{:when #{{(?t :c/go ?g) {read}
                             (unless (?t :out/induce{at}* true))}} :assert #{{(?t :out/induce{at}* true)}}}})"
    );
    if alone {
        text += &format!(
            "(rule {read} @name :app/h{at} (unless (?t :out/head{at}* true))
              (assert (?t :out/head{at}* true)))"
        );
    }
    selects.push(format!("(select (?t :c/v{at} {{:g ?g}}))"));
    (text, selects)
}

/// Every case, in every form: asked once both values are written, and live as
/// they are, where they are written and where they are pulled. The first value
/// is written into `from` and the second into `to`, beside `rule`.
///
/// Each arrangement is a test of its own, since all of them together take a
/// browser longer than one test may run.
async fn elects_in_every_form(rule: &str, from: &str, to: &str) -> Result<()> {
    // Relations concluded from each other hand on the value they are read to
    // hold, the second, and nothing hands `:k/e` the first: a copy answers as
    // one that holds the second alone. So it does off a ring (#2769).
    let handed_on = rule == CYCLE && from != to;
    let mut wrong = Vec::new();
    for (first, second, reads, expected) in CASES {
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
                    here.submit("(assert (t:1 :c/go 1)) (assert (t:1 :c/go! 1))")
                        .await?;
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
        for (place, (notebook, kept)) in [&mut here, &mut there].into_iter().zip(&kept).enumerate()
        {
            if handed_on {
                notebook
                    .submit(&format!("(assert (t:1 :k/y {second}))"))
                    .await?;
            }
            for ((read, select), (_, live)) in selects.iter().zip(kept) {
                let mut expected = *expected;
                if handed_on {
                    // What was given the first value still finds it.
                    let given = read.replace(":k/e", &format!(":{from}"));
                    let given = notebook.submit(&format!("(select [?t] {given})")).await?.0;
                    if given.is_empty() == expected {
                        wrong.push(format!("{first} then {second}, {given:?} of {from}"));
                    }
                    let alone = read.replace(":k/e", ":k/y");
                    let alone = notebook.submit(&format!("(select [?t] {alone})")).await?.0;
                    expected = !alone.is_empty();
                }
                // An effect and an `induce` wrote while the first value
                // was the newest, so only what they missed is wrong.
                let wrote = ["effect", "head", "induce"]
                    .iter()
                    .any(|form| select.contains(&format!(":out/{form}")));
                let anew = notebook.submit(select).await?.0.len();
                if (anew > 0) != expected && !(wrote && anew > 0) {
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
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// The values are stored, and no rule is about them.
#[dialog_common::test]
async fn it_elects_among_stored_values_of_a_shape_in_every_form() -> Result<()> {
    elects_in_every_form("", "k/e", "k/e").await
}

/// The values are stored, in a relation a rule concludes too.
#[dialog_common::test]
async fn it_elects_among_stored_values_beside_a_rule_in_every_form() -> Result<()> {
    elects_in_every_form(COPIES, "k/e", "k/e").await
}

/// The first value is one a rule concludes, the second is stored.
#[dialog_common::test]
async fn it_elects_a_stored_value_after_a_concluded_one_in_every_form() -> Result<()> {
    elects_in_every_form(COPIES, "k/x", "k/e").await
}

/// The first value is stored, the second is one a rule concludes.
#[dialog_common::test]
async fn it_elects_a_concluded_value_after_a_stored_one_in_every_form() -> Result<()> {
    elects_in_every_form(COPIES, "k/e", "k/x").await
}

/// The values are stored, in a relation of a ring of rules.
#[dialog_common::test]
async fn it_elects_among_stored_values_in_a_ring_of_rules_in_every_form() -> Result<()> {
    elects_in_every_form(CYCLE, "k/e", "k/e").await
}

/// The first value is one a ring of rules concludes, the second is stored: the
/// ring hands the second on, and the first stays where it was given.
#[dialog_common::test]
async fn it_elects_a_stored_value_after_one_of_a_ring_in_every_form() -> Result<()> {
    elects_in_every_form(CYCLE, "k/x", "k/e").await
}

/// `(max …)` and `(min …)` pick among the values of the shape too, and a
/// read of one layer or of each picks in it.
#[dialog_common::test]
async fn it_picks_among_the_values_of_a_shape() -> Result<()> {
    let mut wrong = Vec::new();
    let pick = |pick: &str, is: &str, layer: &str| {
        format!("(select ({layer} claim-{pick} {{:the :xyz.k/m :of ?t :is {is}}}))")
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
                notebook
                    .submit("(concept :k/m :the xyz.k/m :as any)")
                    .await?;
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
        for rule in ["", "(rule (deduce (?x :k/e ?v)) (?x :k/x ?v))", CYCLE] {
            let (mut here, mut there) = Notebook::open_two().await?;
            let declared = here
                    .submit(&format!(
                        "{CLAIMS} {rule} (concept :o/r :the xyz.o/r :as any) (concept :o/n :the xyz.o/n :as any)
                 (deduce {{:when #{{(?t :c/go ?n) (_ :k/w ?x) (?v = {shape}) (unless (?t :k/e ?v))}} :assert #{{(?t :o/n* true)}}}})
                 (deduce {{:when #{{(?t :c/go ?n) (_ :k/w ?x) (?v = {shape}) (?t :k/e ?v)}} :assert #{{(?t :o/r* true)}}}})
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
                        "(concept :c/go :the xyz.c/go :as any) (concept :k/e :the xyz.k/e :as any)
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
            let within =
                format!("(select [?t ?n] (?t :c/go ?n) (?t :c/go 1) (unless (?t :k/e {within})))");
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

/// A rule no local writer can write, as a peer's arrives: each `?v` is equal
/// to two maps that hold the next, so what each value has to match doubles at
/// every level. It answers, and so does what does not read it. A rule that
/// took twice the time at each level would not end here.
#[dialog_common::test]
async fn it_answers_a_peers_rule_that_uses_each_shape_twice() -> Result<()> {
    const LEVELS: usize = 32;
    let claims = "(concept :x/p :the xyz.x/p :as any) (concept :o/v :the xyz.o/v :as any)
        (concept :k/e :the xyz.k/e :as any)";
    let ties: String = (0..LEVELS)
        .map(|at| format!("(?v{at} = {{:a ?v{} :k0 _ ... _}})", at + 1))
        .collect();
    let written = format!("{claims} (rule (deduce (?x :o/v* ?v{LEVELS})) (?x :x/p* ?v0) {ties})");
    let checked = check(&Analyzer::new()?, &written);
    let rule = checked.steps().iter().find_map(|step| match step {
        Step::Deduce(rule) => Some(rule.rule.clone()),
        _ => None,
    });
    let Some(rule) = rule else {
        anyhow::bail!("no rule compiled: {:?}", checked.refusals().next());
    };
    let mut body = serde_json::to_value(&rule)?;
    let mut doubled = 0;
    double(&mut body, &mut doubled);
    assert_eq!(doubled, LEVELS, "each tie is there twice: {body}");
    let peers: dialog_query::DeductiveRule = serde_json::from_value(body)?;

    let mut notebook = Notebook::open().await?;
    notebook.submit(claims).await?;
    let mut changes = dialog_corpus::Changes::new();
    {
        use dialog_corpus::Statement as _;
        peers.assert(&mut changes);
    }
    dialog_repository::arrive(&notebook.branch, &notebook.operator, changes).await?;
    notebook.branch.refresh(&notebook.operator).await?;
    let nest = |inmost: &str| {
        (0..LEVELS).fold(inmost.to_string(), |held, _| {
            format!("{{:a {held} :k0 0 :k1 1}}")
        })
    };
    notebook
        .submit(&format!(
            "(assert (x:1 :x/p* {})) (assert (x:2 :x/p* {{:a 1 :k0 0 :k1 1}})) (assert (x:3 :k/e 3))",
            nest("7")
        ))
        .await?;
    let rows = notebook.submit("(select (?x :o/v* ?v))").await?.0;
    assert_eq!(rows, ["(x:1 :o/v* 7)"], "{rows:?}");
    let rows = notebook.submit("(select (?x :k/e ?v))").await?.0;
    assert_eq!(rows, ["(x:3 :k/e 3)"], "{rows:?}");
    Ok(())
}

/// Puts beside each premise that names the key `k0` the same one naming `k1`,
/// and counts them.
fn double(body: &mut serde_json::Value, doubled: &mut usize) {
    match body {
        serde_json::Value::Array(items) if items.len() > 1 => {
            let twins: Vec<_> = items
                .iter()
                .map(ToString::to_string)
                .filter(|item| item.contains("k0"))
                .filter_map(|item| serde_json::from_str(&item.replace("k0", "k1")).ok())
                .collect();
            *doubled += twins.len();
            items.extend(twins);
        }
        serde_json::Value::Array(items) => items.iter_mut().for_each(|item| double(item, doubled)),
        serde_json::Value::Object(fields) => {
            fields.values_mut().for_each(|field| double(field, doubled))
        }
        _ => {}
    }
}
