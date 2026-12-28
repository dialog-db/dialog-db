//! A number that several premises read as several number types is one
//! number of each, whether one variable is read by all of them or `=` ties
//! two, directly or along a chain. It is written wherever a value of one of
//! those types is, and what is accepted is stored and answers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Fact, Relation, Selector, Value};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error};
use futures_util::TryStreamExt as _;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// What `?n` and what is tied to it are read as.
const READ: [&str; 7] = [
    "natural",
    "natural8",
    "natural32",
    "integer",
    "integer8",
    "integer32",
    "float",
];

/// What `?n` is written into.
const WRITTEN: [&str; 5] = ["natural", "natural8", "integer", "integer8", "float"];

/// A claim of each type for a read and for a write, `c:1`, which holds 3 as
/// every type, and `c:2`, which holds another number as each.
fn document() -> String {
    let mut text = String::from(
        "(concept :c/label :the mt.c/label :as text)
         (assert (c:1 :c/label \"one\")) (assert (c:2 :c/label \"two\"))",
    );
    for (at, read) in READ.iter().enumerate() {
        let point = if read.starts_with("float") { ".0" } else { "" };
        text.push_str(&format!(
            " (concept :c/{read} :the mt.c/{read} :as {read})
              (assert (c:1 :c/{read} 3{point})) (assert (c:2 :c/{read} {at}{point}))"
        ));
    }
    for written in WRITTEN {
        text.push_str(&format!(
            " (concept :o/{written} :the mt.o/{written} :as {written})
              (concept :send/{written} :the mt.send/{written} :as {{:x {written}}})"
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

/// Whether a select, a page or a rule writes a number read as both `a` and
/// `b` into `into`: where one of the two holds no more than `into` does.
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
        "float" => &["float"],
        other => panic!("no {other} is written here"),
    };
    holds.contains(&a) || holds.contains(&b)
}

/// Between a rule and the commands that run it, in what [`answered`] submits.
const SENT: &str = "%sent%";

/// An `induce` that writes `?n` of `premises` into `:ind/k<at>`, a claim of
/// `into`, and the command that runs it, sent for each subject.
fn induce(at: &str, into: &str, premises: &str) -> String {
    format!(
        "(concept :ind/k{at} :the mt.ind/k{at} :as {into})
         (concept :go/k{at} :the mt.go/k{at} :as {{:c entity}})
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
                            "(concept :page/k{at} :the mt.page/k{at} :as {{:html any}})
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
                            "(concept :rule/k{at} :the mt.rule/k{at} :as {into})
                             (rule (deduce (?c :rule/k{at}* ?n)) {premises})"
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
                    let written = is_written(a, b, into);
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

/// A `float` and a number of another type are one where they are the same
/// number, and only that number is written, never the nearest one: no `float`
/// is 9007199254740993, and `0.1` is not the `0.1` a single float holds. A
/// rule concludes what a select and a page write (#1142).
#[dialog_common::test]
async fn it_never_writes_the_nearest_float() -> Result<()> {
    for (kind, into, facts, one, sent) in [
        (
            "float",
            "float",
            "(assert (c:1 :c/a 0.5)) (assert (c:1 :c/g 0.5))
             (assert (c:2 :c/a 0.1)) (assert (c:2 :c/g 0.10000000149011612))
             (assert (c:3 :c/a 9007199254740994.0)) (assert (c:3 :c/g 9007199254740992.0))",
            "0.5",
            "0.5",
        ),
        (
            "natural",
            "natural",
            "(assert (c:1 :c/a 3)) (assert (c:1 :c/g 3.0))
             (assert (c:3 :c/a 9007199254740993)) (assert (c:3 :c/g 9007199254740992.0))",
            "3",
            "3",
        ),
        // Written into the float it is tied to, a whole number is that float.
        (
            "natural",
            "float",
            "(assert (c:1 :c/a 3)) (assert (c:1 :c/g 3.0))
             (assert (c:3 :c/a 9007199254740993)) (assert (c:3 :c/g 9007199254740992.0))",
            "3.0",
            "3",
        ),
        (
            "integer32",
            "integer",
            "(assert (c:1 :c/a -3)) (assert (c:1 :c/g -3.0))
             (assert (c:3 :c/a 2147483647)) (assert (c:3 :c/g 2147483648.0))",
            "-3",
            "-3",
        ),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook
            .submit(&format!(
                "(concept :c/a :the mt.c/a :as {kind}) (concept :c/g :the mt.c/g :as float)
                 (concept :o/x :the mt.o/x :as {into}) (concept :r/x :the mt.r/x :as {into})
                 (concept :send/x :the mt.send/x :as {{:x {into}}}) {facts}"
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
                "(concept :page/k{at} :the mt.page/k{at} :as {{:html any}})
                 (view/html (?c :page/k{at} [:button {{:onclick (:send/x! {{:x ?n}})}} \"b\"])
                   {premises})"
            );
            let select = format!("(select (?c :page/k{at} ?h))");
            let rows = answered(&mut notebook, &page, &select).await?;
            let row = format!(
                "(c:1 :page/k{at} {{:html [:button {{:onclick (:send/x! {{:x {sent}}})}} \"b\"]}})"
            );
            assert_eq!(rows, Some(vec![row]), "{page}");
            let rule = format!("(rule (deduce (?c :r/x* ?n)) {premises})");
            let rows = answered(&mut notebook, &rule, "(select (?c :r/x* ?v))").await?;
            assert_eq!(rows, Some(vec![format!("(c:1 :r/x* {one})")]), "{rule}");
            let rule = induce(&at.to_string(), into, premises);
            let select = format!("(select (?c :ind/k{at} ?v))");
            let rows = answered(&mut notebook, &rule, &select).await?;
            assert_eq!(
                rows,
                Some(vec![format!("(c:1 :ind/k{at} {one})")]),
                "{rule}"
            );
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
    let sized = "(?c :c/natural ?n) (?c :c/float ?b) (?n <= ?b) (?n >= ?b)";
    for (definition, select, row) in [
        (
            String::new(),
            format!("(select (?c :o/float (max ?n)) {premises})"),
            "(c:1 :o/float 3.0)",
        ),
        (
            format!(
                "(concept :page/k :the mt.page/k :as {{:html any}})
                 (view/html (?c :page/k [:button {{:onclick (:send/float! {{:x ?n}})}} \"b\"])
                   {premises})"
            ),
            "(select (?c :page/k ?h))".to_string(),
            "(c:1 :page/k {:html [:button {:onclick (:send/float! {:x 3})} \"b\"]})",
        ),
        (
            format!(
                "(concept :rule/k :the mt.rule/k :as float) (rule (deduce (?c :rule/k* ?n)) {premises})"
            ),
            "(select (?c :rule/k* ?v))".to_string(),
            "(c:1 :rule/k* 3.0)",
        ),
        (
            induce("0", "float", premises),
            "(select (?c :ind/k0 ?v))".to_string(),
            "(c:1 :ind/k0 3.0)",
        ),
        // The way left to a rule where a tie to a `float` is refused.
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
async fn it_writes_the_float_a_whole_number_is_exactly() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            "(concept :c/n :the mt.c/n :as natural) (concept :c/f :the mt.c/f :as float)
             (concept :o/natural :the mt.o/natural :as natural) (concept :o/float :the mt.o/float :as float)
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
                        "(concept :rule/k{at} :the mt.rule/k{at} :as {into})
                         (rule (deduce (?c :rule/k{at}* ?n)) {premises})"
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
        "(concept :u/f :the mt.u/f :as float) (concept :u/i :the mt.u/i :as integer) (concept :u/n :the mt.u/n :as natural)
        (concept :u/out :the mt.u/out :as natural) (concept :u/real :the mt.u/real :as float)
        (rule (deduce (?p :app.u/c ?x)) (?p :u/f ?x)) (rule (deduce (?p :app.u/d ?x)) (?p :u/i ?x))
        (rule (deduce (?p :app.u/e ?x)) (?p :u/n ?x))";
    let claimed = check(&analyzer, claims);
    assert_eq!(claimed.refusals().count(), 0);
    analyzer.applied(&claimed);
    for (form, bound) in [
        ("(rule (deduce (?p :u/out* ?x)) (?p :app.u/c ?x))", "float"),
        (
            "(rule (deduce (?p :u/out* ?n)) (?p :app.u/c ?x) (?n = ?x))",
            "float",
        ),
        (
            "(rule (deduce (?p :u/out* ?n)) (?x = ?n) (?p :app.u/c ?x))",
            "float",
        ),
        (
            "(rule (deduce (?p :u/out* ?n)) (?p :app.u/e ?x) (?n = ?x))",
            "",
        ),
        (
            "(rule (deduce (?p :u/real* ?n)) (?p :app.u/c ?x) (?n = ?x))",
            "",
        ),
        (
            "(rule (deduce (?p :u/out* ?n)) (?p :app.u/d ?x) (?n = ?x))",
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
