//! A number that several premises read as several number types is one
//! number of each, whether one variable is read by all of them or `=` ties
//! two, directly or along a chain. It is written wherever a value of one of
//! those types is, and what is accepted is stored and answers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::Error;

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

/// Whether a number read as both `a` and `b` is written into `into`: a float
/// type takes one two floats read, and no other; any other type takes one
/// where a whole number type it is read as holds no more than it does.
fn is_written(a: &str, b: &str, into: &str) -> bool {
    let is_float = |kind: &str| kind.starts_with("float");
    if is_float(into) {
        return is_float(a) && is_float(b);
    }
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
        other => panic!("no {other} is written here"),
    };
    holds.contains(&a) || holds.contains(&b)
}

/// Whether a rule concludes a number read as both `a` and `b` into `into`: as
/// [`is_written`], but one read as a `float32` only into a `float` that a
/// `float` is read as too, as the engine rounds what it joins with a
/// `float32` (#1142).
fn is_concluded(a: &str, b: &str, into: &str) -> bool {
    is_written(a, b, into) && ((a != "float32" && b != "float32") || into == "float")
}

/// Submits `definition`, if any, and then `select`: the rows, or `None`
/// where either is refused as a value of the wrong type, which a rule says
/// of a whole number into a float as not supported yet.
async fn answered(
    notebook: &mut Notebook,
    definition: &str,
    select: &str,
) -> Result<Option<Vec<String>>> {
    for text in [definition, select] {
        match notebook.submit(text).await {
            Ok((rows, _)) if text == select => return Ok(Some(rows)),
            Ok(_) => {}
            Err(error) => {
                return match error.downcast_ref::<Error>() {
                    Some(Error::Mistyped(_)) => Ok(None),
                    Some(Error::Unsupported(why)) if why.contains("is not widened yet") => Ok(None),
                    _ => Err(error.context(text.to_string())),
                };
            }
        }
    }
    Ok(None)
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
                             (deduce (?c :rule/k{at}* ?n) {premises})"
                        ),
                        format!("(select (?c :rule/k{at}* ?v))"),
                        format!("(c:1 :rule/k{at}* {three})"),
                    ),
                ];
                for (kind, (definition, select, row)) in cases.into_iter().enumerate() {
                    let written = match kind {
                        2 => is_concluded(a, b, into),
                        _ => is_written(a, b, into),
                    };
                    let expected = written.then(|| vec![row]);
                    let found = answered(&mut notebook, &definition, &select).await?;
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
    for (kind, into, facts, one) in [
        (
            "float",
            "float32",
            "(assert (c:1 :c/a 0.5)) (assert (c:1 :c/g 0.5))
             (assert (c:2 :c/a 0.1)) (assert (c:2 :c/g 0.1))
             (assert (c:3 :c/a 16777217.0)) (assert (c:3 :c/g 16777216.0))",
            "0.5",
        ),
        (
            "natural",
            "natural",
            "(assert (c:1 :c/a 3)) (assert (c:1 :c/g 3.0))
             (assert (c:3 :c/a 16777217)) (assert (c:3 :c/g 16777216.0))",
            "3",
        ),
        (
            "integer32",
            "integer",
            "(assert (c:1 :c/a -3)) (assert (c:1 :c/g -3.0))
             (assert (c:3 :c/a 16777217)) (assert (c:3 :c/g 16777216.0))",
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
                "(c:1 :page/k{at} {{:html [:button {{:onclick (:send/x! {{:x {one}}})}} \"b\"]}})"
            );
            assert_eq!(rows, Some(vec![row]), "{page}");
            let rule = format!("(deduce (?c :r/x* ?n) {premises})");
            let rows = answered(&mut notebook, &rule, "(select (?c :r/x* ?v))").await?;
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
            format!("(claim (:rule/k* float) :mt.rule/k) (deduce (?c :rule/k* ?n) {premises})"),
            "(select (?c :rule/k* ?v))".to_string(),
            "(c:1 :rule/k* 3.0)",
        ),
    ] {
        let rows = answered(&mut notebook, &definition, &select).await?;
        assert_eq!(rows, Some(vec![row.to_string()]), "{definition} {select}");
    }
    Ok(())
}
