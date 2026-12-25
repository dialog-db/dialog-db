//! A number that several premises read as several number types is one
//! number of each, whether one variable is read by all of them or `=` ties
//! two, directly or along a chain. It is written wherever a value of one of
//! those types is, and what is accepted is stored and answers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Fact, Relation, Selector, Value};
use dialog_notation::{Analyzer, Error, check};
use futures_util::TryStreamExt as _;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// What `?n` and what is tied to it are read as.
const READ: [&str; 8] = [
    "natural",
    "natural8",
    "natural32",
    "integer",
    "integer8",
    "integer32",
    "float",
    "float32",
];

/// What `?n` is written into.
const WRITTEN: [&str; 6] = [
    "natural", "natural8", "integer", "integer8", "float", "float32",
];

/// A claim of each type for a read and for a write, `c:1`, which holds 3 as
/// every type, and `c:2`, which holds another number as each.
fn document() -> String {
    let mut text = String::from(
        "(claim (:c/label text) :mt.c/label)
         (assert (c:1 :c/label \"one\")) (assert (c:2 :c/label \"two\"))",
    );
    for (at, read) in READ.iter().enumerate() {
        let point = if read.starts_with("float") { ".0" } else { "" };
        text.push_str(&format!(
            " (claim (:c/{read} {read}) :mt.c/{read})
              (assert (c:1 :c/{read} 3{point})) (assert (c:2 :c/{read} {at}{point}))"
        ));
    }
    for written in WRITTEN {
        text.push_str(&format!(
            " (claim (:o/{written} {written}) :mt.o/{written})
              (claim (:send/{written} {{:x {written}}}) :mt.send/{written})"
        ));
    }
    text
}

/// The premises that read one number as `a`, by `?n`, and as `b`: by `?n`
/// too, by a variable tied to it, and by one a chain ties to it.
fn premises(a: &str, b: &str) -> [String; 3] {
    [
        format!("(?c :c/{a} ?n) (?c :c/{b} ?n)"),
        format!("(?c :c/{a} ?n) (?c :c/{b} ?b) (?n = ?b)"),
        format!("(?c :c/{a} ?n) (?n = ?m) (?m = ?b) (?c :c/{b} ?b)"),
    ]
}

/// Whether a select or a page writes a number read as both `a` and `b` into
/// `into`: where one of the two holds no more than `into` does.
fn is_written(a: &str, b: &str, into: &str) -> bool {
    let holds: &[&str] = match into {
        "natural" => &["natural", "natural8", "natural32"],
        "natural8" => &["natural8"],
        "integer" => &[
            "natural",
            "natural8",
            "natural32",
            "integer",
            "integer8",
            "integer32",
        ],
        "integer8" => &["integer8"],
        "float" => &["float", "float32"],
        "float32" => &["float32"],
        other => panic!("no {other} is written here"),
    };
    holds.contains(&a) || holds.contains(&b)
}

/// Whether a rule concludes such a number into `into`: as [`is_written`], but
/// one read as a `float32` only where `into` holds both, as the engine rounds
/// what it joins with a `float32` (#1142).
fn is_concluded(a: &str, b: &str, into: &str) -> bool {
    match a == "float32" || b == "float32" {
        true => into == "float" && a.starts_with("float") && b.starts_with("float"),
        false => is_written(a, b, into),
    }
}

/// Between a rule and the commands that run it, in what [`answered`] submits.
const SENT: &str = "%sent%";

/// An `induce` that writes `?n` of `premises` into `:ind/k<at>`, a claim of
/// `into`, and the command that runs it, sent for each subject.
fn induce(at: &str, into: &str, premises: &str) -> String {
    format!(
        "(claim (:ind/k{at} {into}) :mt.ind/k{at})
         (claim (:go/k{at} {{:c entity}}) :mt.go/k{at})
         (induce {{:when #{{(_ :go/k{at}! {{:c ?c}}) {premises}}} :assert #{{(?c :ind/k{at} ?n)}}}})
         {SENT}(:go/k{at}! {{:c c:1}}) (:go/k{at}! {{:c c:2}}) (:go/k{at}! {{:c c:3}})"
    )
}

/// The values stored under `the`, as they are and not as a claim reads them.
async fn stored(notebook: &Notebook, the: &str) -> Result<Vec<Value>> {
    let facts: Vec<Fact> = notebook
        .branch
        .claims()
        .select(Selector::new().the(the.parse::<Relation>()?))
        .to_owned()
        .perform(&notebook.operator)
        .await?
        .try_collect()
        .await?;
    Ok(facts.into_iter().map(|fact| fact.is).collect())
}

/// Submits `definition`, if any, and then `select`: the rows, or `None`
/// where either is refused as a value of the wrong type.
async fn answered(
    notebook: &mut Notebook,
    definition: &str,
    select: &str,
) -> Result<Option<Vec<String>>> {
    // A command is sent once the rule it runs is stored.
    let definition = definition.split(SENT);
    let mut rows = Vec::new();
    for text in definition.chain([select]) {
        match notebook.submit(text).await {
            Ok((found, _)) => rows = found,
            Err(error) => {
                return match error.downcast_ref::<Error>() {
                    Some(Error::Mistyped(_)) => Ok(None),
                    _ => Err(error.context(text.to_string())),
                };
            }
        }
    }
    Ok(Some(rows))
}

/// Every pair of number types, in every form, into every type: by a select's
/// head, by a page's event and by a stored rule. What is accepted answers
/// the one number that is of both, as the type it is written into writes it (a
/// page writes a whole float with no point), and the subject whose numbers differ answers nothing.
async fn written_scenario(form: usize) -> Result<()> {
    let mut failed = Vec::new();
    let mut at = 0;
    for a in READ {
        // Few definitions to one branch, as each submit reads all of them.
        let mut notebook = Notebook::open().await?;
        notebook.submit(&document()).await?;
        for b in READ.into_iter().filter(|b| *b != a) {
            let premises = &premises(a, b)[form];
            for into in WRITTEN {
                at += 1;
                let three = match into.starts_with("float") {
                    true => "3.0",
                    false => "3",
                };
                let cases = [
                    (
                        String::new(),
                        format!("(select (?c :o/{into} (max ?n)) {premises})"),
                        format!("(c:1 :o/{into} {three})"),
                    ),
                    (
                        format!(
                            "(claim (:page/k{at} {{:html any}}) :mt.page/k{at})
                             (view/html (?c :page/k{at}
                                 [:button {{:onclick (:send/{into}! {{:x ?n}})}} ?l])
                               (?c :c/label ?l) {premises})"
                        ),
                        format!("(select (?c :page/k{at} ?h))"),
                        format!(
                            "(c:1 :page/k{at} {{:html [:button {{:onclick \
                             (:send/{into}! {{:x 3}})}} \"one\"]}})"
                        ),
                    ),
                    (
                        format!(
                            "(claim (:rule/k{at}* {into}) :mt.rule/k{at})
                             (concept (?c :rule/k{at}* ?n) {premises})"
                        ),
                        format!("(select (?c :rule/k{at}* ?v))"),
                        format!("(c:1 :rule/k{at}* {three})"),
                    ),
                    (
                        induce(&at.to_string(), into, premises),
                        format!("(select (?c :ind/k{at} ?v))"),
                        format!("(c:1 :ind/k{at} {three})"),
                    ),
                ];
                for (kind, (definition, select, row)) in cases.into_iter().enumerate() {
                    let written = match kind {
                        2 | 3 => is_concluded(a, b, into),
                        _ => is_written(a, b, into),
                    };
                    let expected = written.then(|| vec![row]);
                    let found = answered(&mut notebook, &definition, &select).await?;
                    if kind == 3 && written {
                        let held = stored(&notebook, &format!("mt.ind/k{at}")).await?;
                        // What an assert of 3 into a claim of this type stores.
                        let asserted = stored(&notebook, &format!("mt.c/{into}")).await?;
                        if held.len() != 1 || !asserted.contains(&held[0]) {
                            failed.push(format!("{definition} stores {held:?}"));
                        }
                    }
                    if found != expected {
                        failed.push(format!(
                            "{premises} by {definition} {select}: {found:?}, not {expected:?}"
                        ));
                    }
                }
            }
        }
    }
    assert!(failed.is_empty(), "{}", failed.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_writes_a_number_one_variable_reads_as_two_types() -> Result<()> {
    written_scenario(0).await
}

#[dialog_common::test]
async fn it_writes_a_number_tied_to_one_of_another_type() -> Result<()> {
    written_scenario(1).await
}

#[dialog_common::test]
async fn it_writes_a_number_tied_along_a_chain_to_one_of_another_type() -> Result<()> {
    written_scenario(2).await
}

/// A `float32` and a number of another type are one where a `float32` holds
/// it, and only that number is written, never the nearest one: `0.1` and
/// 16777217 match no `float32`. A rule, which would conclude the nearest
/// (#1142), is refused where a select and a page are taken.
#[dialog_common::test]
async fn it_never_writes_the_nearest_float32() -> Result<()> {
    for (kind, into, facts, one, sent) in [
        (
            "float",
            "float32",
            "(assert (c:1 :c/a 0.5)) (assert (c:1 :c/g 0.5))
             (assert (c:2 :c/a 0.1)) (assert (c:2 :c/g 0.1))
             (assert (c:3 :c/a 16777217.0)) (assert (c:3 :c/g 16777216.0))",
            "0.5",
            "0.5",
        ),
        (
            "natural",
            "natural",
            "(assert (c:1 :c/a 3)) (assert (c:1 :c/g 3.0))
             (assert (c:3 :c/a 16777217)) (assert (c:3 :c/g 16777216.0))",
            "3",
            "3",
        ),
        // Written into the float it is tied to, a whole number is that float.
        (
            "natural",
            "float32",
            "(assert (c:1 :c/a 3)) (assert (c:1 :c/g 3.0))
             (assert (c:3 :c/a 16777217)) (assert (c:3 :c/g 16777216.0))",
            "3.0",
            "3",
        ),
        (
            "integer32",
            "integer",
            "(assert (c:1 :c/a -3)) (assert (c:1 :c/g -3.0))
             (assert (c:3 :c/a 16777217)) (assert (c:3 :c/g 16777216.0))",
            "-3",
            "-3",
        ),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook
            .submit(&format!(
                "(claim (:c/a {kind}) :mt.c/a) (claim (:c/g float32) :mt.c/g)
                 (claim (:o/x {into}) :mt.o/x) (claim (:r/x* {into}) :mt.r/x)
                 (claim (:send/x {{:x {into}}}) :mt.send/x) {facts}"
            ))
            .await?;
        for (at, premises) in [
            "(?c :c/a ?n) (?c :c/g ?n)",
            "(?c :c/g ?n) (?c :c/a ?n)",
            "(?c :c/a ?n) (?c :c/g ?b) (?n = ?b)",
            "(?c :c/g ?n) (?c :c/a ?b) (?n = ?b)",
            "(?c :c/a ?n) (?n = ?m) (?m = ?b) (?c :c/g ?b)",
        ]
        .into_iter()
        .enumerate()
        {
            let select = format!("(select (?c :o/x (max ?n)) {premises})");
            let rows = answered(&mut notebook, "", &select).await?;
            assert_eq!(rows, Some(vec![format!("(c:1 :o/x {one})")]), "{select}");
            let page = format!(
                "(claim (:page/k{at} {{:html any}}) :mt.page/k{at})
                 (view/html (?c :page/k{at} [:button {{:onclick (:send/x! {{:x ?n}})}} \"b\"])
                   {premises})"
            );
            let select = format!("(select (?c :page/k{at} ?h))");
            let rows = answered(&mut notebook, &page, &select).await?;
            let row = format!(
                "(c:1 :page/k{at} {{:html [:button {{:onclick (:send/x! {{:x {sent}}})}} \"b\"]}})"
            );
            assert_eq!(rows, Some(vec![row]), "{page}");
            let rule = format!("(concept (?c :r/x* ?n) {premises})");
            let rows = answered(&mut notebook, &rule, "(select (?c :r/x* ?v))").await?;
            assert_eq!(rows, None, "{rule}");
            let rule = induce(&at.to_string(), into, premises);
            let select = format!("(select (?c :ind/k{at} ?v))");
            let rows = answered(&mut notebook, &rule, &select).await?;
            assert_eq!(rows, None, "{rule}");
        }
    }
    Ok(())
}

/// A float compared with a whole number, and not tied to it, is written as
/// the float it is, by a select, a page and a rule.
#[dialog_common::test]
async fn it_writes_a_float_compared_with_a_whole_number() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(&document()).await?;
    let premises = "(?c :c/float ?n) (?c :c/integer ?b) (?n <= ?b) (?n >= ?b)";
    let sized = "(?c :c/natural ?n) (?c :c/float32 ?b) (?n <= ?b) (?n >= ?b)";
    for (definition, select, row) in [
        (
            String::new(),
            format!("(select (?c :o/float (max ?n)) {premises})"),
            "(c:1 :o/float 3.0)",
        ),
        (
            format!(
                "(claim (:page/k {{:html any}}) :mt.page/k)
                 (view/html (?c :page/k [:button {{:onclick (:send/float! {{:x ?n}})}} \"b\"])
                   {premises})"
            ),
            "(select (?c :page/k ?h))".to_string(),
            "(c:1 :page/k {:html [:button {:onclick (:send/float! {:x 3})} \"b\"]})",
        ),
        (
            format!("(claim (:rule/k* float) :mt.rule/k) (concept (?c :rule/k* ?n) {premises})"),
            "(select (?c :rule/k* ?v))".to_string(),
            "(c:1 :rule/k* 3.0)",
        ),
        (
            induce("0", "float", premises),
            "(select (?c :ind/k0 ?v))".to_string(),
            "(c:1 :ind/k0 3.0)",
        ),
        // The way left to a rule where a tie to a `float32` is refused.
        (
            induce("1", "natural", sized),
            "(select (?c :ind/k1 ?v))".to_string(),
            "(c:1 :ind/k1 3)",
        ),
    ] {
        let rows = answered(&mut notebook, &definition, &select).await?;
        assert_eq!(rows, Some(vec![row.to_string()]), "{definition} {select}");
    }
    Ok(())
}

/// A `float` and a whole number are one where they are equal exactly, near
/// 2^53 too, where a `float` begins to round, by a select and by both kinds
/// of rule, in either order and into either type.
#[dialog_common::test]
async fn it_never_writes_the_nearest_float() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            "(claim (:c/n natural) :mt.c/n) (claim (:c/f float) :mt.c/f)
             (claim (:o/natural natural) :mt.o/natural) (claim (:o/float float) :mt.o/float)
             (assert (c:1 :c/n 9007199254740992)) (assert (c:1 :c/f 9007199254740992.0))
             (assert (c:2 :c/n 9007199254740993)) (assert (c:2 :c/f 9007199254740992.0))",
        )
        .await?;
    let mut at = 0;
    for (into, one) in [
        ("natural", "9007199254740992"),
        ("float", "9007199254740992.0"),
    ] {
        for premises in [
            "(?c :c/n ?n) (?c :c/f ?n)",
            "(?c :c/f ?n) (?c :c/n ?n)",
            "(?c :c/n ?n) (?c :c/f ?b) (?n = ?b)",
            "(?c :c/f ?n) (?c :c/n ?b) (?b = ?n)",
        ] {
            at += 1;
            for (definition, select, row) in [
                (
                    String::new(),
                    format!("(select (?c :o/{into} (max ?n)) {premises})"),
                    format!("(c:1 :o/{into} {one})"),
                ),
                (
                    format!(
                        "(claim (:rule/k{at}* {into}) :mt.rule/k{at})
                         (concept (?c :rule/k{at}* ?n) {premises})"
                    ),
                    format!("(select (?c :rule/k{at}* ?v))"),
                    format!("(c:1 :rule/k{at}* {one})"),
                ),
                (
                    induce(&at.to_string(), into, premises),
                    format!("(select (?c :ind/k{at} ?v))"),
                    format!("(c:1 :ind/k{at} {one})"),
                ),
            ] {
                let rows = answered(&mut notebook, &definition, &select).await?;
                assert_eq!(rows, Some(vec![row]), "{definition} {select}");
            }
        }
    }
    Ok(())
}

/// A write of a value read through a concept is taken, with a warning where
/// the definitions known here bind it as a float or an integer and its claim
/// takes naturals, whether the two are tied by `=` or are one variable, and
/// in any order of the premises.
#[dialog_common::test]
fn it_warns_of_another_number_read_through_a_concept_into_a_natural() -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    let claims =
        "(claim (:u/f float) :mt.u/f) (claim (:u/i integer) :mt.u/i) (claim (:u/n natural) :mt.u/n)
        (claim (:u/out* natural) :mt.u/out) (claim (:u/real* float) :mt.u/real)
        (concept (?p :u/c ?x) (?p :u/f ?x)) (concept (?p :u/d ?x) (?p :u/i ?x))
        (concept (?p :u/e ?x) (?p :u/n ?x))";
    let claimed = check(&analyzer, claims);
    assert_eq!(claimed.refusals().count(), 0);
    analyzer.applied(&claimed);
    for (form, bound) in [
        ("(concept (?p :u/out* ?x) (?p :u/c ?x))", "float"),
        ("(concept (?p :u/out* ?n) (?p :u/c ?x) (?n = ?x))", "float"),
        ("(concept (?p :u/out* ?n) (?x = ?n) (?p :u/c ?x))", "float"),
        ("(concept (?p :u/out* ?n) (?p :u/e ?x) (?n = ?x))", ""),
        ("(concept (?p :u/real* ?n) (?p :u/c ?x) (?n = ?x))", ""),
        (
            "(concept (?p :u/out* ?n) (?p :u/d ?x) (?n = ?x))",
            "integer",
        ),
    ] {
        let checked = check(&analyzer, form);
        assert_eq!(checked.refusals().count(), 0, "{form}");
        let said: Vec<&str> = checked
            .diagnostics()
            .iter()
            .map(|said| said.message.as_str())
            .collect();
        assert_eq!(
            said.len(),
            usize::from(!bound.is_empty()),
            "{form}: {said:?}"
        );
        assert!(
            said.iter()
                .all(|said| said.contains(&format!("known here bind as {bound}"))
                    && said.contains("which may be another number")),
            "{form}: {said:?}"
        );
    }
    Ok(())
}
