//! What `=` ties, formulas and folds bind a variable to is what all of
//! them give it, whatever order the premises are written in and whatever
//! their variables are named (#1202). A variable tied to two values holds
//! what one read of both does, so a tie and a read are checked alike.
//! Every program here is checked in every order of its premises, as
//! written and with each variable renamed so that their alphabetical
//! order reverses.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeMap;

use anyhow::{Result, anyhow, bail};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[path = "support/spellings.rs"]
mod spellings;
use spellings::{orders, renamed, spellings};

/// A relation of one value and a relation a select or a rule writes, of
/// each type, and a command of a page that takes one.
const TYPES: [(&str, &str); 8] = [
    ("n", "natural"),
    ("i", "integer"),
    ("f", "float"),
    ("g", "natural16"),
    ("m", "natural8"),
    ("t", "text"),
    ("b", "boolean"),
    ("a", "any"),
];

fn claims() -> String {
    let mut claims = String::from(
        "(concept :app/button :the xyz.app/button :as {:html any}) (concept :c/label :the xyz.c/label :as text)
         (concept :c/s :the xyz.c/s :as text)",
    );
    for (name, kind) in TYPES {
        claims.push_str(&format!(
            " (concept :c/{name} :the xyz.c/{name} :as {kind})
             (concept :out/{name} :the xyz.out/{name} :as {kind})
             (concept :send/{name} :the xyz.send/{name} :as {{:x {kind}}})"
        ));
    }
    claims
}

/// An analyzer that knows [`claims`].
fn analyzer() -> Result<Analyzer> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&analyzer, &claims());
    analyzer.applied(&checked);
    let refusals: Vec<_> = checked.refusals().collect();
    assert!(refusals.is_empty(), "{refusals:?}");
    Ok(analyzer)
}

/// A select folding `?n` into `:out/<out>`, its premises at `%`.
fn fold(out: &str) -> String {
    format!("(select (?c :out/{out} (max ?n)) %)")
}

/// A view whose button sends `?n` to `:send/<out>`.
fn send(out: &str) -> String {
    format!(
        "(view/html (?c :app/button [:button {{:onclick (:send/{out}! {{:x ?n}})}} ?label])
           (?c :c/label ?label) %)"
    )
}

/// A select of `?n`'s premises, which computes with it.
const SELECT: &str = "(select (?c :c/label ?label) %)";

/// What the check refuses `document` with, and what it says; `None`
/// where it is accepted.
fn refusal(analyzer: &Analyzer, document: &str) -> Result<Option<(Error, String)>> {
    let checked = check(analyzer, document);
    let Some(found) = checked.refusals().next() else {
        return Ok(None);
    };
    let error = found
        .refusal
        .clone()
        .ok_or_else(|| anyhow!("{document}: {found:?}"))?;
    Ok(Some((error, found.message.clone())))
}

/// What every spelling of `form` over `premises` is refused with, one
/// message for all, the variables' names aside; `None` where every one is
/// accepted.
fn alike(analyzer: &Analyzer, form: &str, premises: &[&str]) -> Result<Option<(Error, String)>> {
    let mut first: Option<Option<(Error, String)>> = None;
    for (document, names) in spellings(form, premises) {
        let found = refusal(analyzer, &document)?;
        let as_written: BTreeMap<String, String> =
            names.iter().map(|(a, b)| (b.clone(), a.clone())).collect();
        let said = found
            .as_ref()
            .map(|(_, message)| renamed(message, &as_written));
        let Some(first) = &first else {
            first = Some(found);
            continue;
        };
        assert_eq!(
            said.as_ref(),
            first.as_ref().map(|(_, message)| message),
            "{document}"
        );
    }
    first.ok_or_else(|| anyhow!("{form} has no spelling"))
}

/// Asserts every spelling is refused as [`Error::Mistyped`], naming
/// `write`, the form refused, and `bound`, what it is said to hold.
fn assert_mistyped(
    analyzer: &Analyzer,
    form: &str,
    premises: &[&str],
    write: &str,
    bound: &str,
) -> Result<()> {
    let found = alike(analyzer, form, premises)?;
    assert!(
        matches!(&found, Some((Error::Mistyped(misfit), _))
            if misfit.write == write && misfit.bound == bound),
        "{form} {premises:?}: {found:?}"
    );
    Ok(())
}

/// Asserts every spelling is refused as [`Error::Unsupported`], saying
/// `said`.
fn assert_unsupported(
    analyzer: &Analyzer,
    form: &str,
    premises: &[&str],
    said: &str,
) -> Result<()> {
    let found = alike(analyzer, form, premises)?;
    assert!(
        matches!(&found, Some((Error::Unsupported(why), _)) if why.contains(said)),
        "{form} {premises:?}: {found:?}"
    );
    Ok(())
}

/// Asserts every spelling is accepted.
fn assert_accepted(analyzer: &Analyzer, form: &str, premises: &[&str]) -> Result<()> {
    let found = alike(analyzer, form, premises)?;
    assert!(found.is_none(), "{form} {premises:?}: {found:?}");
    Ok(())
}

/// A head fold of a variable tied to two values is refused where its claim
/// does not hold a value of both, naming the head and the type it does not
/// hold, and accepted where it does.
#[dialog_common::test]
fn it_checks_a_head_fold_by_everything_its_variable_is_tied_to() -> Result<()> {
    let analyzer = analyzer()?;
    let tied = |a: &str, b: &str| {
        [
            format!("(?c :c/{a} ?a)"),
            format!("(?c :c/{b} ?b)"),
            "(?n = ?a)".to_string(),
            "(?n = ?b)".to_string(),
        ]
    };
    for (a, b, out, bound) in [
        ("t", "b", "i", Some("boolean")),
        ("i", "b", "i", Some("boolean")),
        ("n", "f", "f", None),
        ("n", "i", "f", Some("natural")),
        // A number both hold is one a `natural16` holds.
        ("f", "g", "g", None),
        ("n", "i", "n", None),
        ("n", "i", "i", None),
        ("i", "f", "i", None),
    ] {
        let premises = tied(a, b);
        let premises: Vec<&str> = premises.iter().map(String::as_str).collect();
        match bound {
            Some(bound) => assert_mistyped(
                &analyzer,
                &fold(out),
                &premises,
                &format!("(?c :out/{out} (max ?n))"),
                bound,
            )?,
            None => assert_accepted(&analyzer, &fold(out), &premises)?,
        }
    }
    Ok(())
}

/// What a page's event sends of a tied variable is checked as a fold is,
/// a number written out among what ties it as well: `5` fits a float and
/// the integer it is tied to does not.
#[dialog_common::test]
fn it_checks_a_send_by_everything_its_variable_is_tied_to() -> Result<()> {
    let analyzer = analyzer()?;
    let naturals = ["(?c :c/n ?a)", "(?c :c/i ?b)", "(?n = ?a)", "(?n = ?b)"];
    assert_accepted(&analyzer, &send("n"), &naturals)?;
    assert_accepted(&analyzer, &send("i"), &naturals)?;
    assert_mistyped(
        &analyzer,
        &send("f"),
        &naturals,
        ":onclick (:send/f! {:x ?n})",
        "natural",
    )?;
    let written = ["(?c :c/i ?a)", "(?n = ?a)", "(?n = 5)"];
    assert_mistyped(
        &analyzer,
        &send("f"),
        &written,
        ":onclick (:send/f! {:x ?n})",
        "integer",
    )?;
    assert_accepted(&analyzer, &send("i"), &written)
}

/// A variable tied to values of two types is checked as one variable two
/// facts read as those types, for every two types: one variant and one
/// kind named, or both accepted.
#[dialog_common::test]
fn it_checks_a_tie_and_a_direct_read_alike() -> Result<()> {
    let analyzer = analyzer()?;
    for (at, (a, _)) in TYPES.iter().enumerate() {
        for (b, _) in &TYPES[at + 1..] {
            let read = [format!("(?c :c/{a} ?n)"), format!("(?c :c/{b} ?n)")];
            let tied = [
                format!("(?c :c/{a} ?a)"),
                format!("(?c :c/{b} ?b)"),
                "(?n = ?a)".to_string(),
                "(?n = ?b)".to_string(),
            ];
            // A claim of any value takes no fold.
            for out in ["n", "i", "f", "g", "t"] {
                let mut found = Vec::new();
                for premises in [&read[..], &tied[..]] {
                    let premises: Vec<&str> = premises.iter().map(String::as_str).collect();
                    found.push(alike(&analyzer, &fold(out), &premises)?);
                }
                assert_eq!(
                    found[0].as_ref().map(|(_, message)| message),
                    found[1].as_ref().map(|(_, message)| message),
                    "{a} and {b} into {out}"
                );
            }
        }
    }
    Ok(())
}

/// Arithmetic of a variable tied to values of two number types stays
/// refused as arithmetic of no one number type, naming the arithmetic,
/// never as a misfit of a type nothing declares.
#[dialog_common::test]
fn it_refuses_arithmetic_of_a_variable_tied_to_two_number_types_as_unsupported() -> Result<()> {
    let analyzer = analyzer()?;
    for (a, b, said) in [
        (
            "i",
            "g",
            "reads ?n as integer and natural16, no one number type",
        ),
        (
            "n",
            "i",
            "reads ?n as integer and natural, no one number type",
        ),
        ("a", "i", "reads ?n as any and integer, no one number type"),
    ] {
        let premises = [
            format!("(?c :c/{a} ?a)"),
            format!("(?c :c/{b} ?b)"),
            "(?n = ?a)".to_string(),
            "(?n = ?b)".to_string(),
            "({:of ?n :with 1} math-sum ?r)".to_string(),
        ];
        let premises: Vec<&str> = premises.iter().map(String::as_str).collect();
        assert_unsupported(
            &analyzer,
            SELECT,
            &premises,
            &format!("({{:of ?n :with 1}} math-sum ?r) {said}"),
        )?;
    }
    // Where one of them is no number, the arithmetic is refused for it.
    assert_mistyped(
        &analyzer,
        SELECT,
        &[
            "(?c :c/i ?a)",
            "(?c :c/t ?b)",
            "(?n = ?a)",
            "(?n = ?b)",
            "({:of ?n :with 1} math-sum ?r)",
        ],
        "({:of ?n :with 1} math-sum ?r)",
        "text",
    )
}

/// A value bound to no type a claim writes is checked beside the types it
/// is tied to, and neither is picked: a quotient is a float, so where a
/// text is tied to it no field holds both, whichever is written first.
#[dialog_common::test]
fn it_never_picks_the_bound_that_fits_of_two() -> Result<()> {
    let analyzer = analyzer()?;
    let quotient = "({:of ?q :by 2} math-quotient ?n)";
    assert_accepted(&analyzer, &fold("f"), &["(?c :c/n ?q)", quotient])?;
    let premises = |read: &'static str| ["(?c :c/n ?q)", quotient, read, "(?n = ?a)"];
    for (out, read, bound) in [
        ("f", "(?c :c/t ?a)", "text"),
        ("t", "(?c :c/t ?a)", "float"),
        ("i", "(?c :c/f ?a)", "float"),
    ] {
        for form in [fold(out), send(out)] {
            let write = match form.starts_with("(select") {
                true => format!("(?c :out/{out} (max ?n))"),
                false => format!(":onclick (:send/{out}! {{:x ?n}})"),
            };
            assert_mistyped(&analyzer, &form, &premises(read), &write, bound)?;
        }
    }
    assert_accepted(&analyzer, &fold("f"), &premises("(?c :c/f ?a)"))
}

/// A variable is checked by all that ties bind its class to, at whatever
/// distance and where it is itself read (#1288): `?b`, two ties from `?n`,
/// says what `?n` holds as `?a`, one tie from it, does. So a chain is
/// checked as one variable read as both types, for every two types.
#[dialog_common::test]
fn it_checks_a_chain_of_ties_as_a_direct_read() -> Result<()> {
    let analyzer = analyzer()?;
    let chain = [
        "(?c :c/f ?a)",
        "(?c :c/i ?b)",
        "(?n = ?a)",
        "(?n = ?m)",
        "(?m = ?b)",
    ];
    for out in ["f", "i"] {
        assert_accepted(&analyzer, &fold(out), &chain)?;
        assert_accepted(&analyzer, &send(out), &chain)?;
    }
    assert_mistyped(
        &analyzer,
        &fold("n"),
        &chain,
        "(?c :out/n (max ?n))",
        "integer",
    )?;
    // Read itself as an integer and tied to a natural, it is a natural.
    let read = ["(?c :c/i ?n)", "(?c :c/n ?a)", "(?n = ?a)"];
    assert_accepted(&analyzer, &send("i"), &read)?;
    assert_accepted(&analyzer, &send("n"), &read)?;
    assert_accepted(&analyzer, &fold("n"), &read)?;
    for (at, (a, _)) in TYPES.iter().enumerate() {
        for (b, _) in &TYPES[at + 1..] {
            let direct = format!("(?c :c/{a} ?n) (?c :c/{b} ?n)");
            let far = format!("(?c :c/{a} ?n) (?n = ?m) (?m = ?l) (?l = ?b) (?c :c/{b} ?b)");
            for out in ["n", "i", "f", "g", "t"] {
                for form in [fold(out), send(out)] {
                    let said = |premises: &str| -> Result<Option<String>> {
                        let found = refusal(&analyzer, &form.replace('%', premises))?;
                        Ok(found.map(|(_, message)| message))
                    };
                    assert_eq!(said(&direct)?, said(&far)?, "{a} and {b}: {form}");
                }
            }
        }
    }
    Ok(())
}

/// A count read as a number of another type, or tied to one, by one `=` or
/// by more, is taken: the two may be one number (#1440).
#[dialog_common::test]
fn it_takes_a_count_tied_to_a_number_of_any_type() -> Result<()> {
    let analyzer = analyzer()?;
    let deduce = "(rule (deduce (?c :out/i ?n)) %)".to_string();
    for premises in [
        &["(?c :c/s* ?each)", "(?n = (count ?each))", "(?c :c/i ?n)"][..],
        &[
            "(?c :c/s* ?each)",
            "(?n = (count ?each))",
            "(?c :c/i ?b)",
            "(?n = ?b)",
        ],
    ] {
        for form in [&deduce, &send("n")] {
            assert_accepted(&analyzer, form, premises)?;
        }
    }
    let any = "(rule (deduce (?c :out/a ?n)) %)".to_string();
    for read in [
        "(?c :c/n ?b)",
        "(?c :c/i ?b)",
        "(?c :c/f ?b)",
        "(?c :c/g ?b)",
        "(?c :c/m ?b)",
        "(?c :c/a (integer ?b))",
    ] {
        let chain = [
            "(?c :c/s* ?each)",
            "(?a = (count ?each))",
            "(?n = ?a)",
            read,
            "(?n = ?b)",
        ];
        for form in [&any, &send("a")] {
            assert_accepted(&analyzer, form, &chain)?;
        }
    }
    Ok(())
}

/// A view that ties a count along a chain to a number of another type shows
/// it where the two are one number and nowhere else. `computed_numbers` asks
/// the same of a select, a rule and an effect.
#[dialog_common::test]
async fn it_shows_a_count_tied_to_another_number_along_a_chain() -> Result<()> {
    let facts = "(assert (x:1 :c/label \"one\")) (assert (x:2 :c/label \"two\"))
        (assert (x:1 :c/s* \"p\")) (assert (x:1 :c/s* \"q\")) (assert (x:1 :c/s* \"r\"))
        (assert (x:2 :c/s* \"p\"))
        (assert (x:1 :c/i 3)) (assert (x:1 :c/g 3.0)) (assert (x:1 :c/a 3))
        (assert (x:2 :c/i 3)) (assert (x:2 :c/g 3.0)) (assert (x:2 :c/a 3))";
    let chain = "(?c :c/label ?l) (?c :c/s* ?each) (?a = (count ?each)) (?n = ?a) (?n = ?b)";
    for read in ["(?c :c/i ?b)", "(?c :c/g ?b)", "(?c :c/a (integer ?b))"] {
        let mut notebook = Notebook::open_with(dialog_html::policies()).await?;
        notebook.submit(&format!("{} {facts}", claims())).await?;
        notebook
            .submit(&format!(
                "(view/html (?c :app/button [:p ?n]) {chain} {read})"
            ))
            .await?;
        let (rows, _) = notebook.submit("(select (?c :app/button ?h))").await?;
        assert_eq!(rows, ["(x:1 :app/button {:html [:p 3]})"], "{read}");
    }
    Ok(())
}

/// A refusal of arithmetic lists the types a term is read as in one
/// order, whatever order the reads of it, or the ties to them, are
/// written in.
#[dialog_common::test]
fn it_lists_the_types_of_a_term_in_one_order() -> Result<()> {
    let analyzer = analyzer()?;
    let sum = "({:of ?n :with 1} math-sum ?r)";
    let said =
        "({:of ?n :with 1} math-sum ?r) reads ?n as natural and natural16, no one number type";
    for premises in [
        &["(?c :c/n ?n)", "(?c :c/g ?n)", sum][..],
        &["(?c :c/g ?n)", "(?c :c/n ?n)", "(?c :c/a ?n)", sum],
        &["(?c :c/g ?n)", "(?c :c/n ?a)", "(?n = ?a)", sum],
        &[
            "(?c :c/g ?n)",
            "(?c :c/n ?b)",
            "(?n = ?a)",
            "(?b = ?a)",
            sum,
        ],
    ] {
        assert_unsupported(&analyzer, SELECT, premises, said)?;
    }
    Ok(())
}

/// Two formulas that make one variable, of two number types, are refused
/// for one of them that no order and no name chooses: the one of the
/// least form, or, where both are of one form, the least by what is read,
/// said of both with no variable named.
#[dialog_common::test]
fn it_refuses_two_sums_making_one_variable_alike() -> Result<()> {
    let analyzer = analyzer()?;
    assert_unsupported(
        &analyzer,
        SELECT,
        &[
            "(?c :c/n ?a)",
            "(?c :c/i ?b)",
            "({:of ?a :with 1} math-sum ?r)",
            "({:of ?b :with 1} math-sum ?r)",
        ],
        "({:of ?b :with 1} math-sum ?r) reads ?b as integer and ?r as natural",
    )?;
    assert_unsupported(
        &analyzer,
        SELECT,
        &[
            "(?c :c/n ?a)",
            "(?c :c/i ?b)",
            "({:of ?a :with 1} math-sum ?r)",
            "({:of ?b :times 2} math-product ?r)",
        ],
        "({:of ?b :times 2} math-product ?r) reads ?b as integer and ?r as natural",
    )?;
    // Nothing but their names tells these two apart.
    assert_unsupported(
        &analyzer,
        SELECT,
        &[
            "(?c :c/n ?a)",
            "(?c :c/n ?b)",
            "(?c :c/g ?d)",
            "({:of ?a :times ?d} math-product ?r)",
            "({:of ?b :times ?d} math-product ?s)",
        ],
        "each of 2 premises of the form `({:of ? :times ?} math-product ?)` reads ? as natural \
         and ? as natural16",
    )?;
    assert_mistyped(
        &analyzer,
        SELECT,
        &[
            "(?c :c/t ?a)",
            "(?c :c/t ?b)",
            "({:of ?a :with 1} math-sum ?r)",
            "({:of ?b :with 1} math-sum ?s)",
        ],
        "each of 2 premises of the form `({:of ? :with 1} math-sum ?)`",
        "text",
    )
}

/// What two sums make, tied to one variable, is what both do: a natural
/// sum and an integer one are a natural, which a claim of naturals takes
/// and one of integers does not, as of the natural sum alone.
#[dialog_common::test]
fn it_takes_what_two_sums_tied_to_one_variable_make_as_both() -> Result<()> {
    let analyzer = analyzer()?;
    let premises = [
        "(?c :c/n ?a) (?c :c/i ?b)",
        "({:of ?a :with 1} math-sum ?r)",
        "({:of ?b :with 1} math-sum ?s)",
        "(?n = ?r)",
        "(?n = ?s)",
    ];
    assert_accepted(&analyzer, &send("n"), &premises)?;
    assert_unsupported(
        &analyzer,
        &send("i"),
        &premises,
        ":onclick (:send/i! {:x ?n}) writes ?n, which arithmetic makes as natural, into a \
         field of integer",
    )
}

/// A program accepted in every order answers the same in every order.
#[dialog_common::test]
async fn it_answers_an_accepted_tie_alike_in_every_order() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let facts = "(assert (x:1 :c/n 3)) (assert (x:1 :c/i 3)) (assert (x:1 :c/f 3.0))
         (assert (x:2 :c/n 2)) (assert (x:2 :c/i -2)) (assert (x:2 :c/f 2.5))
         (assert (x:3 :c/n 7)) (assert (x:3 :c/i 7)) (assert (x:3 :c/f 7.5))
         (assert (x:4 :c/i -4)) (assert (x:4 :c/f -4.0))";
    let (_, said) = notebook.submit(&format!("{} {facts}", claims())).await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    for (a, b, out, expected) in [
        ("n", "i", "n", vec!["(x:1 :out/n 3)", "(x:3 :out/n 7)"]),
        ("n", "i", "i", vec!["(x:1 :out/i 3)", "(x:3 :out/i 7)"]),
        ("i", "f", "i", vec!["(x:1 :out/i 3)", "(x:4 :out/i -4)"]),
    ] {
        let premises = [
            format!("(?c :c/{a} ?a)"),
            format!("(?c :c/{b} ?b)"),
            "(?n = ?a)".to_string(),
            "(?n = ?b)".to_string(),
        ];
        let far = [
            format!("(?c :c/{a} ?n)"),
            format!("(?c :c/{b} ?b)"),
            "(?n = ?m)".to_string(),
            "(?m = ?b)".to_string(),
        ];
        let every = [&premises, &far].map(|premises| {
            let premises: Vec<&str> = premises.iter().map(String::as_str).collect();
            spellings(&fold(out), &premises)
        });
        for (select, _) in every.into_iter().flatten() {
            let (mut rows, said) = notebook.submit(&select).await?;
            assert!(
                said.iter().all(|said| said.refusal.is_none()),
                "{select}: {said:?}"
            );
            rows.sort();
            assert_eq!(rows, expected, "{select}");
        }
    }
    Ok(())
}

/// What a sum makes and a text the same variable is tied to: refused by
/// Dialog-DB, at the first cell of the sum by name, so the number types
/// it says are those the sum may make in every order and every process.
#[dialog_common::test]
fn it_says_one_conflict_of_a_sum_tied_to_a_text() -> Result<()> {
    let analyzer = analyzer()?;
    let mut said = Vec::new();
    for read in ["(?c :c/i ?b)", "(?c :c/n ?b)", "(?c :c/f ?b)"] {
        let premises = [read, "({:of ?b :with 1} math-sum ?n)", "(?n = \"a\")"];
        let found = alike(&analyzer, "(rule (deduce (?c :out/t ?n)) %)", &premises)?;
        let Some((Error::Refused(_), message)) = found else {
            bail!("{read}: {found:?}");
        };
        said.push(message);
    }
    said.dedup();
    assert_eq!(said.len(), 1, "{said:?}");
    Ok(())
}

/// An equality with a list is checked alike whichever side is first.
#[dialog_common::test]
fn it_checks_an_equality_with_a_list_alike_on_either_side() -> Result<()> {
    let analyzer = analyzer()?;
    for tie in ["(?x = [1 2])", "([1 2] = ?x)"] {
        let tied = [tie, "(?c :c/n ?n)"];
        assert_accepted(&analyzer, &fold("n"), &tied)?;
        let summed = [tie, "({:of ?x :with 1} math-sum ?n)", "(?c :c/n ?m)"];
        assert_mistyped(
            &analyzer,
            &fold("i"),
            &summed,
            "({:of ?x :with 1} math-sum ?n)",
            "a list",
        )?;
    }
    Ok(())
}

/// A variable tied to hundreds of values, and arithmetic of it, is
/// checked promptly: what it holds is kept once of each type, and what is
/// written out is taken once of each kind. The limit is coarse.
#[dialog_common::test]
fn it_checks_a_variable_of_hundreds_of_ties_promptly() -> Result<()> {
    let analyzer = analyzer()?;
    let mut premises = vec!["({:of ?n :with ?m} math-sum ?r)".to_string()];
    for at in 0..200 {
        let (kind, _) = TYPES[at % TYPES.len()];
        premises.push(format!("(?c :c/{kind} ?a{at}) (?n = ?a{at}) (?m = ?a{at})"));
    }
    let started = dialog_common::time::Instant::now();
    let found = refusal(&analyzer, &SELECT.replace('%', &premises.join(" ")))?;
    assert!(matches!(found, Some((Error::Mistyped(_), _))), "{found:?}");
    assert!(started.elapsed().as_secs() < 10, "{:?}", started.elapsed());
    Ok(())
}

/// What gives a variable, `%`, a value of one type: a claim's read, a
/// formula, arithmetic, a count, and a value written out.
const GIVEN: [(&str, &str); 10] = [
    ("natural", "(?c :c/n %)"),
    ("text", "(?c :c/t %)"),
    ("boolean", "(?c :c/b %)"),
    ("natural", "(?c :c/label ?p) (?p text-length %)"),
    ("text", "(?c :c/label ?q) (?q text-upper-case %)"),
    ("natural", "(?c :c/n ?r) ({:of ?r :with 1} math-sum %)"),
    (
        "natural",
        "(?c :c/label _) (?c :c/s* ?each) (% = (count ?each))",
    ),
    ("text", "(% = \"a\")"),
    ("natural", "(% = 1)"),
    ("boolean", "(% = true)"),
];

/// Two values of types no value is both of are refused where `=` ties
/// them, whatever gives each its value (#1288): two claims, a claim and a
/// formula, arithmetic, a count or a value written out, or two of those.
/// Such premises match nothing. Two of one type are taken.
#[dialog_common::test]
fn it_refuses_a_tie_of_types_no_value_is_both_of() -> Result<()> {
    let analyzer = analyzer()?;
    let mut wrong = Vec::new();
    for (at, (a, gives_a)) in GIVEN.iter().enumerate() {
        for (b, gives_b) in &GIVEN[at + 1..] {
            let (gives_a, gives_b) = (gives_a.replace('%', "?a"), gives_b.replace('%', "?b"));
            // One value written twice is no program of interest here.
            if a == b && gives_a.starts_with("(?a =") {
                continue;
            }
            for premises in [
                format!("{gives_a} {gives_b} (?n = ?a) (?n = ?b)"),
                format!("(?n = ?b) {gives_b} (?n = ?a) {gives_a}"),
            ] {
                for form in ["(rule (deduce (?c :out/a ?n)) %)", SELECT, &send("a")] {
                    let document = form.replace('%', &premises);
                    let found = refusal(&analyzer, &document)?;
                    let fits = match &found {
                        None => a == b,
                        Some((Error::Refused(_), _)) => a != b,
                        Some(_) => false,
                    };
                    if !fits {
                        wrong.push(format!("{a} and {b}: {document}: {found:?}"));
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

/// A count tied to a value no count is says how to mend the premise it
/// names: a read's claim may be declared another type, and what a formula or
/// a value written out gives is of no claim.
#[dialog_common::test]
fn it_says_to_declare_a_claim_only_of_a_read() -> Result<()> {
    let analyzer = analyzer()?;
    for (gives, premise, declares) in [
        ("(?c :c/t ?n)", "(?c :c/t ?n)", true),
        (
            "(?c :c/label ?p) ({:first ?p :second ?p} text-concatenate ?n)",
            "text-concatenate ?n) gives it as text",
            false,
        ),
        ("(?n = \"a\")", "(?n = \"a\") gives it as text", false),
    ] {
        let document = SELECT.replace(
            '%',
            &format!("(?c :c/s* ?each) (?n = (count ?each)) {gives}"),
        );
        let found = refusal(&analyzer, &document)?;
        assert!(
            matches!(&found, Some((Error::Refused(why), _))
                if why.contains(premise)
                    && why.contains("declare that concept's type `natural`") == declares
                    && why.contains("read the count into a variable of its own")),
            "{gives}: {found:?}"
        );
    }
    Ok(())
}

/// No such refusal rests on which definitions a concept has, or on one of
/// several claims of a name (#1288): a type known only from a definition
/// refuses nothing, however the read is tied to a count, a formula or a
/// value written out, since a definition of another type may come later. A
/// claim written for the concept is one to refuse by.
#[dialog_common::test]
fn it_refuses_a_tie_by_written_claims_alone() -> Result<()> {
    let concept = "(rule (deduce (?c :k/made {:v ?v})) (?c :c/t ?v))";
    let ties = [
        "(?c :k/made {:v ?a}) (?c :c/s* ?each) (?b = (count ?each)) (?a = ?b)",
        "(?c :k/made {:v ?a}) (?c :c/s* ?each) (?a = (count ?each))",
        "(?c :k/made {:v ?a}) (?c :c/label ?p) (?p text-length ?b) (?a = ?b)",
        "(?c :k/made {:v ?a}) (?a = 1)",
    ];
    for (claim, refused) in [
        ("", false),
        ("(concept :k/made :the xyz.k/made :as {:v text})", true),
        ("(concept :k/made :the xyz.k/made :as {:v natural})", false),
    ] {
        // A concept whose body gives a text fits no claim of a natural, so
        // there the claim stands alone.
        let defined = match claim.contains("natural") {
            true => claim.to_string(),
            false => format!("{claim} {concept}"),
        };
        for premises in ties {
            let document = format!("{defined} (rule (deduce (?c :out/a ?a)) {premises})");
            // Without a claim the concept is named in full.
            let document = match claim.is_empty() {
                true => document.replace(":k/made", ":app.k/made"),
                false => document,
            };
            let found = refusal(&analyzer()?, &document)?;
            assert!(
                match &found {
                    None => !refused,
                    Some((Error::Refused(_), _)) => refused,
                    Some(_) => false,
                },
                "{document}: {found:?}"
            );
        }
    }
    Ok(())
}

/// Two claims of one name for attributes of two types: a text and a
/// natural.
const TWO: [&str; 2] = [
    "(concept :d/x :the one.d/x :as text)",
    "(concept :d/x :the two.d/x :as natural)",
];

/// Of a name with two claims a tie is checked by the one the read means,
/// `(?c :d/x (natural ?a))`, whichever claim came first (#1288). A read
/// that does not say which is refused as ambiguous, whatever it is tied to.
#[dialog_common::test]
fn it_refuses_a_tie_alike_whichever_claim_came_first() -> Result<()> {
    let ties = [
        "(?c :d/x ?a) (?c :c/s* ?each) (?a = (count ?each))",
        "(?c :d/x ?a) (?c :c/s* ?each) (?b = (count ?each)) (?a = ?b)",
        "(?c :d/x ?a) (?c :c/label ?p) (?p text-length ?b) (?a = ?b)",
        "(?c :d/x ?a) (?a = 1)",
    ];
    for premises in ties {
        let mut found = Vec::new();
        for claims in [
            TWO[0].to_string(),
            TWO[1].to_string(),
            TWO.join(" "),
            [TWO[1], TWO[0]].join(" "),
        ] {
            let document = format!("{claims} (rule (deduce (?c :out/a ?a)) {premises})");
            found.push(refusal(&analyzer()?, &document)?);
        }
        assert!(
            matches!(&found[0], Some((Error::Refused(_), _))),
            "{premises}, a text: {:?}",
            found[0]
        );
        assert!(found[1].is_none(), "{premises}, a natural: {:?}", found[1]);
        // Of both, the read says which it means, and is refused for that
        // alone.
        for both in &found[2..] {
            assert!(
                matches!(both, Some((Error::Several(_, fits, _), _)) if fits.len() == 2),
                "{premises}, both: {both:?}"
            );
        }
        for claims in [TWO.join(" "), [TWO[1], TWO[0]].join(" ")] {
            for (kind, refused) in [("text", true), ("natural", false)] {
                let premises = premises.replace(":d/x ?a", &format!(":d/x ({kind} ?a)"));
                let document = format!("{claims} (rule (deduce (?c :out/a ?a)) {premises})");
                let found = refusal(&analyzer()?, &document)?;
                assert!(
                    match &found {
                        None => !refused,
                        Some((Error::Refused(_), _)) => refused,
                        Some(_) => false,
                    },
                    "{document}: {found:?}"
                );
            }
        }
    }
    Ok(())
}

/// A rule accepted over one claim answers as it did once a peer's claim of
/// the same name, for an attribute of another type, has arrived with facts
/// of its own (#1288).
#[dialog_common::test]
async fn it_keeps_an_accepted_tie_once_a_peers_claim_arrives() -> Result<()> {
    let (mut here, mut there) = Notebook::open_two().await?;
    let shared = "(concept :c/tag :the xyz.c/tag :as text) (concept :out/a :the xyz.out/a :as any)";
    here.submit(&format!("{shared} {}", TWO[1])).await?;
    here.submit(
        "(rule (deduce (?c :out/a* ?b)) (?c :d/x ?a) (?c :c/tag* ?each) (?b = (count ?each)) (?a = ?b))
         (assert (c:1 :c/tag* \"p\")) (assert (c:1 :c/tag* \"q\")) (assert (c:1 :d/x 2))
         (assert (c:2 :c/tag* \"p\")) (assert (c:2 :d/x 2))",
    )
    .await?;
    let ask = "(select (?c :out/a* ?a))";
    let (before, _) = here.submit(ask).await?;
    assert_eq!(before.len(), 1, "{before:?}");

    there.submit(&format!("{shared} {}", TWO[0])).await?;
    there.submit("(assert (c:3 :d/x \"two\"))").await?;
    here.branch
        .set_upstream(&there.branch)
        .perform(&here.operator)
        .await?;
    here.branch
        .pull(dialog_repository::Download::MinimalRanges)
        .perform(&here.operator)
        .await?;
    here.branch.refresh(&here.operator).await?;
    // What the peer wrote is here, read by a name of this side's own.
    let (arrived, _) = here
        .submit("(concept :e/x :the one.d/x :as text) (select (?c :e/x ?x))")
        .await?;
    assert_eq!(arrived.len(), 1, "{arrived:?}");
    let (after, _) = here.submit(ask).await?;
    assert_eq!(after, before);
    Ok(())
}

/// A value read as two types is refused in the same words whatever the
/// order of the premises, by a type its reads name, a formula or a value
/// written out, in a rule and in a select.
#[dialog_common::test]
fn it_says_the_same_of_two_types_in_any_order() -> Result<()> {
    let claims = "(concept :w/any :the mt.w/any :as any) (concept :w/text :the mt.w/text :as text)
         (concept :w/one :the mt.w/one :as keyword) (concept :w/n :the mt.w/n :as natural)
         (concept :w/out :the mt.w/out :as any)";
    for body in [
        ["(?t :w/any (text ?v))", "(?v = :done)", "(?t :w/one ?k)"],
        ["(?t :w/text ?v)", "(?v = ?w)", "(?t :w/one ?w)"],
        ["(?t :w/text ?v)", "(?t :w/one ?v)", "(?t :w/n ?v)"],
        [
            "(?t :w/n ?n)",
            "({:of ?n :by 1} math-sum ?v)",
            "(?t :w/text ?v)",
        ],
    ] {
        for form in [
            "(rule (deduce (?t :w/out* ?v)) BODY)",
            "(select (?t :w/any ?z) BODY)",
        ] {
            let mut said = std::collections::BTreeSet::new();
            for [a, b, c] in [
                [0, 1, 2],
                [0, 2, 1],
                [1, 0, 2],
                [1, 2, 0],
                [2, 0, 1],
                [2, 1, 0],
            ] {
                let premises = [body[a], body[b], body[c]].join(" ");
                let text = form.replace("BODY", &premises);
                let mut analyzer = dialog_notation::Analyzer::new()?;
                let claimed = dialog_notation::compiler::check(&analyzer, claims);
                analyzer.applied(&claimed);
                let checked = dialog_notation::compiler::check(&analyzer, &text);
                let refused = checked.refusals().next().map(|said| said.refusal.clone());
                match refused {
                    Some(Some(Error::Refused(why))) => said.insert(why),
                    other => panic!("{text}: {other:?}"),
                };
            }
            assert_eq!(said.len(), 1, "{form} {body:?}: {said:#?}");
        }
    }
    Ok(())
}

/// Programs of #1251, whose verdict followed the written order: a number
/// that is a float and the length of a text or an integer, compared,
/// divided and written. Each is accepted in every order or refused in
/// every order with one message, whichever premise the select reports.
#[dialog_common::test]
fn it_gives_one_verdict_of_a_number_read_as_two_types() -> Result<()> {
    let analyzer = analyzer()?;
    let form = "(select %)";
    let mixed = [
        "(?c :c/label ?z)",
        "(?n = 1.5)",
        "(?c :c/i ?a)",
        "({:of ?a :with 1} math-sum ?b)",
        "(?n = ?b)",
        "({:of ?n :with 1} math-sum ?r)",
    ];
    let mut said = std::collections::BTreeSet::new();
    for (document, names) in spellings(form, &mixed) {
        // The first part of a select is a fact it reports.
        if !document.starts_with("(select (?") || document.starts_with("(select (?n =") {
            continue;
        }
        let as_written: BTreeMap<String, String> =
            names.iter().map(|(a, b)| (b.clone(), a.clone())).collect();
        if renamed(&document, &as_written).starts_with("(select (?n =") {
            continue;
        }
        let found = refusal(&analyzer, &document)?;
        let Some((Error::Unsupported(_), message)) = found else {
            bail!("{document}: {found:?}");
        };
        said.insert(renamed(&message, &as_written));
    }
    assert_eq!(said.len(), 1, "{said:#?}");
    assert!(
        said.iter()
            .all(|said| said.contains("({:of ?a :with 1} math-sum ?b) reads 1.5 as integer")),
        "{said:?}"
    );

    assert_accepted(
        &analyzer,
        SELECT,
        &[
            "(?c :c/f ?a)",
            "(?n = ?a)",
            "(?c :c/t ?b)",
            "(?b text-length ?n)",
            "({:of ?n :by 2} math-quotient ?r)",
        ],
    )?;
    // A length is a natural beside a read of `any` too, and no float.
    assert_mistyped(
        &analyzer,
        "(rule (deduce (?c :out/f ?n)) %)",
        &["(?c :c/a ?n)", "(?c :c/t ?a)", "(?a text-length ?n)"],
        "(?c :out/f ?n)",
        "natural",
    )
}

/// The names an author gives, where they are those Dialog-DB is given for
/// what a select reports, `c0` and `c1`, the other way round: the refusal
/// says the variable the author wrote.
#[dialog_common::test]
fn it_names_a_variable_called_as_a_column_is() -> Result<()> {
    let analyzer = analyzer()?;
    let mixed = [
        "(?c5 :c/label ?c1)",
        "(?c2 = 1.5)",
        "(?c5 :c/i ?c0)",
        "({:of ?c0 :with 1} math-sum ?c3)",
        "(?c2 = ?c3)",
        "({:of ?c2 :with 1} math-sum ?c4)",
    ];
    let mut said = std::collections::BTreeSet::new();
    for order in orders(&mixed) {
        // The first part of a select is a fact it reports.
        if !order[0].starts_with("(?c5 ") {
            continue;
        }
        let document = format!("(select {})", order.join(" "));
        let found = refusal(&analyzer, &document)?;
        let Some((Error::Unsupported(_), message)) = found else {
            bail!("{document}: {found:?}");
        };
        said.insert(message);
    }
    assert_eq!(said.len(), 1, "{said:#?}");
    assert!(
        said.iter()
            .all(|said| said.contains("({:of ?c0 :with 1} math-sum ?c3) reads 1.5 as integer")),
        "{said:?}"
    );
    Ok(())
}

/// Variables tied to constants that are no one value are refused naming
/// all of either, in words that do not follow the order the ties are
/// written in: also where one more tie, or one more constant, is written
/// after the two that clash first.
#[dialog_common::test]
fn it_says_every_constant_of_a_tie_in_one_order() -> Result<()> {
    let analyzer = analyzer()?;
    for (premises, variables, constants) in [
        (
            vec!["(?c :c/f ?n)", "(?n = 5)", "(?n = 1.5)"],
            vec!["?n"],
            "both 1.5 and 5,",
        ),
        (
            vec![
                "(?n = 5)",
                "(?n = ?m)",
                "(?m = 1.5)",
                "(?m = ?d)",
                "(?c :c/f ?d)",
            ],
            vec!["?d", "?m", "?n"],
            "both 1.5 and 5,",
        ),
        (
            vec!["(?n = 5)", "(?n = 6)", "(?n = 7)", "(?c :c/i ?n)"],
            vec!["?n"],
            "5, 6 and 7,",
        ),
        (
            vec![
                "(?n = 5)",
                "(?m = 1.5)",
                "(?n = ?m)",
                "(?n = 7)",
                "(?c :c/f ?n)",
            ],
            vec!["?m", "?n"],
            "1.5, 5 and 7,",
        ),
        // One number, however it is written, is one constant.
        (
            vec!["(?n = 5)", "(?n = 5.0)", "(?n = 6)", "(?c :c/f ?n)"],
            vec!["?n"],
            "both 5 and 6,",
        ),
    ] {
        for (document, names) in spellings(SELECT, &premises) {
            let found = refusal(&analyzer, &document)?;
            let Some((Error::Refused(_), message)) = found else {
                bail!("{document}: {found:?}");
            };
            let back: BTreeMap<String, String> =
                names.iter().map(|(a, b)| (b.clone(), a.clone())).collect();
            let message = renamed(&message, &back);
            let verb = if variables.len() == 1 {
                " is "
            } else {
                " are "
            };
            let Some((named, said)) = message.split_once(verb) else {
                bail!("{document}: {message}");
            };
            // The variables are said by their names, which a renaming moves.
            let mut named: Vec<&str> = named.split(", ").collect();
            named.sort();
            assert_eq!(named, variables, "{document}: {message}");
            assert!(
                said.starts_with(&format!("tied to {constants}")),
                "{document}: {message}"
            );
        }
    }
    Ok(())
}
