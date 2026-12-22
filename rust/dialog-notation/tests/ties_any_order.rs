//! What `=` ties, formulas and folds bind a variable to is what all of
//! them give it, whatever order the premises are written in and whatever
//! their variables are named (#1202). A variable tied to two values holds
//! what one read of both does, so a tie and a read are checked alike.
//! Every program here is checked in every order of its premises, as
//! written and with each variable renamed so that their alphabetical
//! order reverses.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Result, anyhow};
use dialog_notation::{Analyzer, Error, check};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// A relation of one value and a relation a select or a rule writes, of
/// each type, and a command of a page that takes one.
const TYPES: [(&str, &str); 8] = [
    ("n", "natural"),
    ("i", "integer"),
    ("f", "float"),
    ("g", "float32"),
    ("m", "natural8"),
    ("t", "text"),
    ("b", "boolean"),
    ("a", "any"),
];

fn claims() -> String {
    let mut claims = String::from(
        "(claim (:app/button {:html any}) :xyz.app/button) (claim (:c/label text) :xyz.c/label)",
    );
    for (name, kind) in TYPES {
        claims.push_str(&format!(
            " (claim (:c/{name} {kind}) :xyz.c/{name})
             (claim (:out/{name} {kind}) :xyz.out/{name})
             (claim (:send/{name} {{:x {kind}}}) :xyz.send/{name})"
        ));
    }
    claims
}

/// An analyzer that knows [`claims`].
fn analyzer() -> Result<Analyzer> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&mut analyzer, &claims());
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

/// Every order of `premises`.
fn orders(premises: &[&str]) -> Vec<Vec<String>> {
    let Some((first, rest)) = premises.split_first() else {
        return vec![Vec::new()];
    };
    let mut all = Vec::new();
    for order in orders(rest) {
        for at in 0..=order.len() {
            let mut order = order.clone();
            order.insert(at, first.to_string());
            all.push(order);
        }
    }
    all
}

/// `text` with each `?name` in `names` named as `names` says.
fn renamed(text: &str, names: &BTreeMap<String, String>) -> String {
    let mut parts = text.split('?');
    let mut out = parts.next().unwrap_or_default().to_string();
    for part in parts {
        let end = part
            .find(|c: char| !c.is_alphanumeric())
            .unwrap_or(part.len());
        let (name, rest) = part.split_at(end);
        out.push('?');
        out.push_str(names.get(name).map_or(name, String::as_str));
        out.push_str(rest);
    }
    out
}

/// A name for each variable of `text`, in the reverse of their
/// alphabetical order.
fn reversed(text: &str) -> BTreeMap<String, String> {
    let names: BTreeSet<String> = text
        .split('?')
        .skip(1)
        .map(|part| {
            part.chars()
                .take_while(|c| c.is_alphanumeric())
                .collect::<String>()
        })
        .filter(|name| !name.is_empty())
        .collect();
    let count = names.len();
    names
        .into_iter()
        .enumerate()
        .map(|(at, name)| (name, format!("v{:03}", count - at)))
        .collect()
}

/// Each spelling of `form` with `premises` at its `%`: in every order, as
/// written and renamed; beside the names each variable was given.
fn spellings(form: &str, premises: &[&str]) -> Vec<(String, BTreeMap<String, String>)> {
    let mut all = Vec::new();
    for names in [
        BTreeMap::new(),
        reversed(&format!("{form} {}", premises.join(" "))),
    ] {
        for order in orders(premises) {
            let document = form.replace('%', &order.join(" "));
            all.push((renamed(&document, &names), names.clone()));
        }
    }
    all
}

/// What the check refuses `document` with, and what it says; `None`
/// where it is accepted.
fn refusal(analyzer: &Analyzer, document: &str) -> Result<Option<(Error, String)>> {
    let checked = check(&mut analyzer.clone(), document);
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

/// A head fold of a variable tied to two values is refused for what its
/// claim does not hold of either, naming the head, and accepted where the
/// claim holds what both do.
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
        ("n", "f", "f", Some("natural")),
        ("f", "g", "g", Some("float")),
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
            "reads ?n as float32 and integer, no one number type",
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
            "({:of ?n :with 1} math/sum ?r)".to_string(),
        ];
        let premises: Vec<&str> = premises.iter().map(String::as_str).collect();
        assert_unsupported(
            &analyzer,
            SELECT,
            &premises,
            &format!("({{:of ?n :with 1}} math/sum ?r) {said}"),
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
            "({:of ?n :with 1} math/sum ?r)",
        ],
        "({:of ?n :with 1} math/sum ?r)",
        "text",
    )
}

/// A value bound to no type a claim writes is checked beside the types it
/// is tied to, and neither is picked: a quotient takes the size of the
/// float it flows into, and a `float` read tied to it does not fit a
/// `float32`, whichever is written first.
#[dialog_common::test]
fn it_never_picks_the_bound_that_fits_of_two() -> Result<()> {
    let analyzer = analyzer()?;
    let quotient = "({:of ?q :by 2} math/quotient ?n)";
    assert_accepted(&analyzer, &fold("g"), &["(?c :c/n ?q)", quotient])?;
    let premises = ["(?c :c/n ?q)", quotient, "(?c :c/f ?a)", "(?n = ?a)"];
    for form in [fold("g"), send("g")] {
        let write = match form.starts_with("(select") {
            true => "(?c :out/g (max ?n))",
            false => ":onclick (:send/g! {:x ?n})",
        };
        assert_mistyped(&analyzer, &form, &premises, write, "float")?;
    }
    assert_accepted(&analyzer, &fold("f"), &premises)
}

/// A value farther along a chain of ties than another, `?b` two ties from
/// `?n` where `?a` is one, does not say what `?n` holds: whether it should
/// is not decided (#1202). The verdict is one in every order meanwhile,
/// as it is where the variable tied is itself read.
#[dialog_common::test]
fn it_checks_a_chain_of_ties_alike_in_every_order() -> Result<()> {
    let analyzer = analyzer()?;
    let chain = [
        "(?c :c/f ?a)",
        "(?c :c/i ?b)",
        "(?n = ?a)",
        "(?n = ?m)",
        "(?m = ?b)",
    ];
    assert_accepted(&analyzer, &fold("f"), &chain)?;
    assert_accepted(&analyzer, &send("f"), &chain)?;
    let read = ["(?c :c/i ?n)", "(?c :c/n ?a)", "(?n = ?a)"];
    assert_accepted(&analyzer, &send("i"), &read)?;
    assert_mistyped(
        &analyzer,
        &send("n"),
        &read,
        ":onclick (:send/n! {:x ?n})",
        "integer",
    )
}

/// A refusal of arithmetic lists the types a term is read as in one
/// order, whatever order the reads of it, or the ties to them, are
/// written in.
#[dialog_common::test]
fn it_lists_the_types_of_a_term_in_one_order() -> Result<()> {
    let analyzer = analyzer()?;
    let sum = "({:of ?n :with 1} math/sum ?r)";
    let said = "({:of ?n :with 1} math/sum ?r) reads ?n as float and float32, no one number type";
    for premises in [
        &["(?c :c/f ?n)", "(?c :c/g ?n)", sum][..],
        &["(?c :c/g ?n)", "(?c :c/f ?n)", "(?c :c/a ?n)", sum],
        &["(?c :c/g ?n)", "(?c :c/f ?a)", "(?n = ?a)", sum],
        &[
            "(?c :c/g ?n)",
            "(?c :c/f ?b)",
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
            "({:of ?a :with 1} math/sum ?r)",
            "({:of ?b :with 1} math/sum ?r)",
        ],
        "({:of ?b :with 1} math/sum ?r) reads ?b as integer and ?r as natural",
    )?;
    assert_unsupported(
        &analyzer,
        SELECT,
        &[
            "(?c :c/n ?a)",
            "(?c :c/i ?b)",
            "({:of ?a :with 1} math/sum ?r)",
            "({:of ?b :times 2} math/product ?r)",
        ],
        "({:of ?b :times 2} math/product ?r) reads ?b as integer and ?r as natural",
    )?;
    // Nothing but their names tells these two apart.
    assert_unsupported(
        &analyzer,
        SELECT,
        &[
            "(?c :c/f ?a)",
            "(?c :c/f ?b)",
            "(?c :c/g ?d)",
            "({:of ?a :times ?d} math/product ?r)",
            "({:of ?b :times ?d} math/product ?s)",
        ],
        "each of 2 premises of the form `({:of ? :times ?} math/product ?)` reads ? as float \
         and ? as float32",
    )?;
    assert_mistyped(
        &analyzer,
        SELECT,
        &[
            "(?c :c/t ?a)",
            "(?c :c/t ?b)",
            "({:of ?a :with 1} math/sum ?r)",
            "({:of ?b :with 1} math/sum ?s)",
        ],
        "each of 2 premises of the form `({:of ? :with 1} math/sum ?)`",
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
        "({:of ?a :with 1} math/sum ?r)",
        "({:of ?b :with 1} math/sum ?s)",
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
        let premises: Vec<&str> = premises.iter().map(String::as_str).collect();
        for (select, _) in spellings(&fold(out), &premises) {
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

/// A variable tied to hundreds of values, and arithmetic of it, is
/// checked promptly: what it holds is kept once of each type, and what is
/// written out is taken once of each kind. The limit is coarse.
#[dialog_common::test]
fn it_checks_a_variable_of_hundreds_of_ties_promptly() -> Result<()> {
    let analyzer = analyzer()?;
    let mut premises = vec!["({:of ?n :with ?m} math/sum ?r)".to_string()];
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
