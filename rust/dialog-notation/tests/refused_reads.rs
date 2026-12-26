//! A body refused for how its facts read a value is refused in the same
//! words in every order of its premises, and with any names but for the
//! names (#1585).

use std::collections::{BTreeMap, BTreeSet};

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error};

#[path = "support/spellings.rs"]
mod spellings;
use spellings::{renamed, spellings};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = r#"
    (claim (:w/n natural) :app.w/n)
    (claim (:w/n8 natural8) :app.w/n8)
    (claim (:w/i integer) :app.w/i)
    (claim (:w/f float) :app.w/f)
    (claim (:w/t text) :app.w/t)
    (claim (:w/b boolean) :app.w/b)
    (claim (:w/a entity) :app.w/a)
    (claim (:w/any any) :app.w/any)
    (claim (:w/r {:n natural :t text}) :app.w/r)
    (claim (:out/x entity) :app.out/x)"#;

/// What `document` is refused with.
fn refused(analyzer: &Analyzer, document: &str) -> BTreeSet<String> {
    check(analyzer, document)
        .refusals()
        .map(|said| said.refusal.as_ref().expect("an error").to_string())
        .collect()
}

fn analyzer() -> Result<Analyzer> {
    let mut analyzer = Analyzer::new()?;
    let claims = check(&analyzer, CLAIMS);
    assert_eq!(claims.refusals().next(), None);
    analyzer.applied(&claims);
    Ok(analyzer)
}

/// What each spelling of `form` with `premises` at its `%` is refused with,
/// each variable by the name it has in `premises`.
fn said(analyzer: &Analyzer, form: &str, premises: &[&str]) -> Vec<(bool, BTreeSet<String>)> {
    spellings(form, premises)
        .into_iter()
        .map(|(document, names)| {
            let back = names.into_iter().map(|(name, other)| (other, name));
            (document, back.collect::<BTreeMap<String, String>>())
        })
        // A select's first part is what it asks for, and neither an equality
        // nor a formula is.
        .filter(|(document, back)| {
            let written = renamed(document, back);
            ![
                "(select (?x =",
                "(select (?y =",
                "(select (?z =",
                "(select ({",
            ]
            .iter()
            .any(|start| written.starts_with(start))
        })
        .map(|(document, back)| {
            let plain = back.is_empty();
            let errors = refused(analyzer, &document);
            assert!(!errors.is_empty(), "{document}");
            let errors = errors.iter().map(|error| renamed(error, &back));
            (plain, errors.collect())
        })
        .collect()
}

const FORMS: [&str; 2] = ["(select %)", "(deduce (?p :out/x ?p) %)"];

/// The two reads a refusal names, and the types it lists, are the same in
/// every order and with other names.
#[dialog_common::test]
fn it_refuses_several_reads_in_the_same_words() -> Result<()> {
    let analyzer = analyzer()?;
    let bodies: &[&[&str]] = &[
        // Reads that may be missing.
        &[
            "(?p :w/n (option ?x))",
            "(?p :w/i (option ?x))",
            "(?p :w/t (option ?x))",
            "(?x = 4)",
            "(?x = \"t\")",
        ],
        &[
            "(?p :w/n (option ?x))",
            "(?p :w/i (option ?x))",
            "(?p :w/t (option ?x))",
            "(?x :w/a _)",
        ],
        &["(?p :w/n (option ?x))", "(?p :w/i ?x)", "(?q :w/f ?x)"],
        // Reads of types no value is of.
        &["(?p :w/n ?x)", "(?q :w/t ?x)"],
        &[
            "(?p :w/n ?x)",
            "(?q :w/n ?x)",
            "(?r :w/t ?x)",
            "(?p :w/b ?x)",
        ],
        &["(?p :w/t ?x)", "(?q :w/t ?x)", "(?q :w/n ?x)"],
        &["(?p :w/n (natural8 ?x))", "(?q :w/t ?x)", "(?q :w/a ?x)"],
        &["(?p :w/r {:n ?x :t ?y})", "(?x = ?y)"],
        // Two values, one in a chain longer than the other.
        &[
            "(?p :w/n ?x)",
            "(?q :w/t ?x)",
            "(?r :w/n ?y)",
            "(?s :w/t ?y)",
            "(?s :w/a ?r)",
        ],
        // Variables an `=` ties.
        &["(?p :w/n ?x)", "(?q :w/t ?y)", "(?x = ?y)"],
        &[
            "(?p :w/n ?x)",
            "(?p :w/i ?y)",
            "(?p :w/f ?z)",
            "(?x = ?y)",
            "(?y = ?z)",
            "(?z = 4)",
        ],
        &["(?p :w/n ?x)", "(?q :w/i ?y)", "(?x = ?y)", "(?y = 4.5)"],
        // A number tied to reads of several types, or to one without it.
        &["(?p :w/any ?x)", "(?p :w/n ?x)", "(?p :w/i ?x)", "(?x = 4)"],
        &[
            "(?p :w/n ?x)",
            "(?q :w/n ?y)",
            "(?q :w/n8 ?y)",
            "(?x = ?y)",
            "(?y = -4)",
        ],
        // A formula's result, and a constant.
        &[
            "(?p :w/n ?x)",
            "({:of ?n :with 1} math/sum ?y)",
            "(?p :w/i ?n)",
            "(?q :w/t ?y)",
            "(?q :w/b ?y)",
        ],
        &["(?p :w/t ?x)", "(?x = 4)", "(?q :w/b ?x)"],
        // Two variables told apart by which side of a read is `_`.
        &[
            "(_ :w/a ?a)",
            "(?b :w/a _)",
            "(?a :w/t ?x)",
            "(?b :w/t ?x)",
            "(?p :w/n ?x)",
        ],
        // Variables tied to two constants.
        &["(?p :w/t ?y)", "(?x = ?y)", "(?y = \"t\")", "(?y = 1.5)"],
    ];
    for premises in bodies {
        for form in FORMS {
            let said: BTreeSet<_> = said(&analyzer, form, premises)
                .into_iter()
                .map(|(_, errors)| errors)
                .collect();
            assert_eq!(said.len(), 1, "{form} {premises:?}: {said:#?}");
        }
    }
    Ok(())
}

/// Where a body is the same with two of its variables swapped, nothing but
/// their names tells the two reads apart: they are named the same in every
/// order.
#[dialog_common::test]
fn it_names_reads_nothing_tells_apart_in_one_order() -> Result<()> {
    let analyzer = analyzer()?;
    let bodies: [&[&str]; 2] = [
        &["(?p :w/r {:n ?x})", "(?q :w/t ?x)", "(?r :w/t ?x)"],
        &["(?x :w/n ?y)", "(?y :w/n ?x)"],
    ];
    for premises in bodies {
        for form in FORMS {
            let said: BTreeSet<_> = said(&analyzer, form, premises).into_iter().collect();
            assert_eq!(said.len(), 2, "{form} {premises:?}: {said:#?}");
        }
    }
    Ok(())
}

/// A read of what may be missing as if it never were is refused at the
/// premise as written and in its words, though an equality ties its variable
/// to another: in a definition as in a select, whatever the order (#1919).
#[dialog_common::test]
fn it_refuses_a_tied_read_where_it_is_written() -> Result<()> {
    let mut analyzer = analyzer()?;
    let claims = check(
        &analyzer,
        "(claim (:w/nick (option text)) :app.w/nick) (claim (:w/pet (option text)) :app.w/pet)
         (claim (:out/n natural) :app.out/n)",
    );
    assert_eq!(claims.refusals().next(), None);
    analyzer.applied(&claims);
    let nick = "(?e :w/nick ?a)";
    for (premises, reads) in [
        (
            ["(?e :w/n ?n)", nick, "(?e :w/t ?b)", "(?a = ?b)"],
            &[nick][..],
        ),
        (
            ["(?e :w/n ?n)", nick, "(?e :w/pet ?b)", "(?a = ?b)"],
            &[nick, "(?e :w/pet ?b)"],
        ),
        (["(?e :w/n ?n)", nick, "(?e :w/t ?b)", "(?b = ?a)"], &[nick]),
        (
            ["(?e :w/n ?n)", nick, "(?e :w/t _)", "(?a = \"x\")"],
            &[nick],
        ),
    ] {
        for form in [
            "(select %)",
            "(deduce (?e :out/n ?n) %)",
            "(concept (?e :row/r* {:n ?n}) %)",
        ] {
            let mut read = 0;
            for (document, names) in spellings(form, &premises) {
                let back: BTreeMap<String, String> = names
                    .into_iter()
                    .map(|(name, other)| (other, name))
                    .collect();
                // A select's first part is what it asks for, and no equality
                // is.
                if renamed(&document, &back).starts_with("(select (?a =")
                    || renamed(&document, &back).starts_with("(select (?b =")
                {
                    continue;
                }
                read += 1;
                let checked = check(&analyzer, &document);
                let mut said: Vec<String> = Vec::new();
                for refused in checked.refusals() {
                    let Some(Error::ReadUnmarked(unmarked)) = &refused.refusal else {
                        panic!("{document}: {refused:?}");
                    };
                    let at = refused.form.as_ref().expect("a premise").to_string();
                    assert_eq!(at, unmarked.premise, "{document}");
                    said.push(renamed(&at, &back));
                }
                said.sort();
                assert_eq!(said, reads, "{document}");
            }
            assert!(read > 20, "{form}: {read}");
        }
    }
    Ok(())
}
