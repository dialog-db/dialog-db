//! A form with several problems is refused with each of them, the same ones
//! in every order it is written in (#1191), and with none that only follows
//! from another.

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error};

#[path = "support/spellings.rs"]
mod spellings;
use spellings::orders;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = r#"
    (concept :c/n :the xyz.c/n :as integer)
    (concept :c/m :the xyz.c/m :as integer)
    (concept :c/f :the xyz.c/f :as float)
    (concept :c/t :the xyz.c/t :as text)
    (concept :c/tag :the xyz.c/tag :as entity)
    (concept :c/any :the xyz.c/any :as any)
    (concept :c/score :the xyz.c/score :as integer)
    (concept :out/n :the xyz.out/n :as integer)
    (concept :out/t :the xyz.out/t :as text)
    (concept :c/nick :the xyz.c/nick :as (option text))
    (concept :c/pal :the xyz.c/pal :as (option entity))
    (concept :c/alias :the xyz.c/alias :as (option text))
    (concept :c/card :the xyz.c/card :as {:name text :nick (option text) :age (option integer)})
    (concept :xyz-it/is :the xyz.it/is :as {:n any})
    (concept :app/page :the xyz.app/page :as {:html any})
    (concept :app/save :the xyz.app/save :as {:t text :n integer})
    (concept :it/is :the xyz.it/is :as {:n integer})
    (concept :it/text :the xyz.it/text :as {:t text})
    (concept :it/counts :the xyz.it/counts :as {:n any :all any})"#;

/// What `document` is refused with: each refusal, and the part of the
/// document it is said of, as it is written there.
fn refused(document: &str) -> Result<Vec<(Error, String)>> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let claims = check(&analyzer, CLAIMS);
    assert_eq!(claims.refusals().next(), None);
    analyzer.applied(&claims);
    let checked = check(&analyzer, document);
    Ok(checked
        .refusals()
        .map(|said| {
            let error = said.refusal.clone().expect("a refusal has an error");
            let span = said.span.expect("a refusal of a text has a place");
            let line = document
                .lines()
                .nth(span.start.line as usize)
                .unwrap_or_default();
            (
                error,
                line[span.start.column as usize..span.end.column as usize].to_string(),
            )
        })
        .collect())
}

/// Asserts that `form`, with `premises` at its `%` in every order, is
/// refused of each of `parts`, and of nothing else, for the same reasons.
fn assert_refused(form: &str, premises: &[&str], parts: &[&str]) -> Result<()> {
    let mut first: Option<BTreeSet<(String, String)>> = None;
    for order in orders(premises) {
        let document = form.replace('%', &order.join(" "));
        let found = refused(&document)?;
        let said: BTreeSet<(String, String)> = found
            .iter()
            .map(|(error, part)| (error.to_string(), part.clone()))
            .collect();
        assert_eq!(said.len(), found.len(), "{document}: {found:#?}");
        let of: BTreeSet<&str> = said.iter().map(|(_, part)| part.as_str()).collect();
        // The whole form, where a refusal is of no one part of it.
        let parts = parts.iter().map(|part| match *part == form {
            true => document.as_str(),
            false => part,
        });
        assert_eq!(of, parts.collect(), "{document}: {said:#?}");
        let said: BTreeSet<(String, String)> = said
            .iter()
            .map(|(error, part)| match *part == document {
                true => (error.clone(), form.to_string()),
                false => (error.clone(), part.clone()),
            })
            .collect();
        assert_eq!(&said, first.get_or_insert(said.clone()), "{document}");
    }
    Ok(())
}

/// Each relation no claim declares is said, in a select, a rule and a
/// concept, among its premises, under `unless` and in what it concludes.
#[dialog_common::test]
fn it_says_every_relation_no_claim_declares() -> Result<()> {
    let premises = [
        "(?c :no/a ?x)",
        "(?c :c/t ?t)",
        "(?c :no/b ?y :no/c ?z)",
        "(unless (?c :no/d ?x))",
    ];
    let parts = [":no/a", ":no/b", ":no/c", ":no/d"];
    assert_refused(
        "(query (deduce (my:row :my/row* {:c ?c :n ?n})) (?c :c/n ?n) %)",
        &premises,
        &parts,
    )?;
    assert_refused("(rule (deduce (?c :out/t ?t)) %)", &premises, &parts)?;
    assert_refused("(rule (deduce (?c :it/text {:t ?t})) %)", &premises, &parts)?;
    assert_refused(
        "(deduce {:assert #{(?c :no/e ?t)} :when #{%}})",
        &premises,
        &[&parts[..], &[":no/e"]].concat(),
    )
}

/// Problems of several kinds in one form are each said: a formula there is
/// not, and a value read as two types, which took turns by the order.
#[dialog_common::test]
fn it_says_problems_of_several_kinds() -> Result<()> {
    assert_refused(
        "(query (deduce (my:row :my/row* {:c ?c :h ?h})) (?c :c/n ?h) %)",
        &[
            "(?h != ?n)",
            "(?h :c/tag x:1)",
            "(?c :no/a ?n)",
            "(frobnicate ?c)",
        ],
        &["(?h != ?n)", "(?h :c/tag x:1)", ":no/a", "(frobnicate ?c)"],
    )
}

/// What only follows from a premise that is refused is not said: the
/// variable it would have bound is of no type, and nothing is said of what
/// is written with it.
#[dialog_common::test]
fn it_says_the_cause_alone() -> Result<()> {
    assert_refused(
        "(rule (deduce (?c :out/n ?x)) %)",
        &[
            "(?c :no/a ?x)",
            "(?c :c/t ?t)",
            "({:of ?x :with 1} math-sum ?r)",
        ],
        &[":no/a"],
    )?;
    // Two writes of a value of another type are two problems.
    assert_refused(
        "(induce {:when #{(?c :c/t ?t)} :assert #{%}})",
        &["(?c :out/n ?t)", "(?c :c/n ?t)"],
        &["(?c :out/n ?t)", "(?c :c/n ?t)"],
    )
}

/// Every handler of a view that posts what it may not is said, every field
/// of one that is filled with what it does not hold, and what is wrong
/// with the view's premises beside them.
#[dialog_common::test]
fn it_says_every_handler_of_a_view() -> Result<()> {
    let view = "(view/html (?c :app/page [:div \
        [:button {:onclick (:no/post! {:t ?t})}] \
        [:button {:onclick (:app/save! {:t ?t})}] \
        [:button {:onclick (:app/save! {:t ?n :n ?t})}]]) %)";
    let handlers = [
        "(:no/post! {:t ?t})",
        "(:app/save! {:t ?t})",
        "(:app/save! {:t ?n :n ?t})",
    ];
    assert_refused(view, &["(?c :c/t ?t)", "(?c :c/n ?n)"], &handlers)?;
    assert_eq!(
        refused(&view.replace('%', "(?c :c/t ?t) (?c :c/n ?n)"))?
            .iter()
            .filter(|(error, _)| matches!(error, Error::Mistyped(_)))
            .count(),
        2
    );
    assert_refused(
        view,
        &["(?c :c/t ?t)", "(?c :c/n ?n)", "(?c :no/a ?x)"],
        &[&handlers[..], &[":no/a"]].concat(),
    )
}

/// A refusal of a form that folds, or whose equalities are closed, is said
/// of the part its author wrote, and not of what stands at its place once
/// the form is read.
#[dialog_common::test]
fn it_says_the_part_as_written_of_a_form_read_as_another() -> Result<()> {
    assert_refused(
        "(rule (deduce (?c :it/counts {:n ?n :all ?s})) %)",
        &[
            "(?c :no/name _)",
            "(?c :c/score* ?a)",
            "(?n = (count ?a))",
            "(?c :no/score* ?b)",
            "(?s = (distinct ?b))",
        ],
        &[":no/name", ":no/score*"],
    )?;
    assert_refused(
        "(rule (deduce (?c :out/t ?t)) %)",
        &[
            "(?k = \"a\")",
            "(?c :c/t ?t)",
            "(?c :no/a ?k)",
            "(?c :no/b ?t)",
        ],
        &[":no/a", ":no/b"],
    )
}

/// In a select that also holds an equality, which is closed and left out,
/// a refusal is said of its own part, wherever the equality stands.
#[dialog_common::test]
fn it_says_the_part_as_written_of_a_select_with_an_equality() -> Result<()> {
    assert_refused(
        "(query (deduce (my:row :my/row* {:c ?c :n ?n})) (?c :c/n ?n) %)",
        &[
            "(?m = ?n)",
            "(?c :c/m ?m)",
            "(?c :no/a ?x)",
            "(?c :no/b ?m)",
        ],
        &[":no/a", ":no/b"],
    )?;
    assert_refused(
        "(query (deduce (my:row :my/row* {:c ?c :n ?n :a ?a})) (?c :c/n ?n :c/any {:a ?a}) %)",
        &["(?k = \"a\")", "(?c :c/t ?k)", "(?c :no/a ?x)"],
        &[":no/a"],
    )
}

/// Each variable that equalities tie to several constants is said, in the
/// same words in every order.
#[dialog_common::test]
fn it_says_every_contradiction() -> Result<()> {
    let premises = ["(?a = 1)", "(?a = 2)", "(?b = 3)", "(?b = 4)"];
    for form in [
        "(query (deduce (my:row :my/row* {:c ?c :n ?n})) (?c :c/n ?n) %)",
        "(rule (deduce (?c :out/n ?n)) (?c :c/n ?n) %)",
        "(rule (deduce (?c :xyz-it/is {:n ?n})) (?c :c/n ?n) %)",
    ] {
        for order in orders(&premises) {
            let document = form.replace('%', &order.join(" "));
            let mut said: Vec<String> = refused(&document)?
                .into_iter()
                .map(|(error, _)| error.to_string())
                .collect();
            said.sort();
            assert!(
                matches!(said.as_slice(), [a, b]
                    if a.contains("?a is tied to both 1 and 2")
                        && b.contains("?b is tied to both 3 and 4")),
                "{document}: {said:?}"
            );
        }
    }
    Ok(())
}

/// A value bound to two lists is refused in the same words in every order.
#[dialog_common::test]
fn it_says_a_value_bound_twice_alike() -> Result<()> {
    assert_refused(
        "(query (deduce (my:row :my/row* {:c ?c :t ?t})) (?c :c/t ?t) %)",
        &["(?h = [:h1 ?t])", "(?h = [:h2 ?t])", "(?c :c/n ?n)"],
        &["(query (deduce (my:row :my/row* {:c ?c :t ?t})) (?c :c/t ?t) %)"],
    )
}

/// Each value read as two types no value is of is said, and each sum of
/// numbers of two types, whatever its variables are named.
#[dialog_common::test]
fn it_says_every_value_of_two_types_and_every_mixed_sum() -> Result<()> {
    for (p, q) in [("?p", "?q"), ("?q", "?p")] {
        for form in [
            "(query (deduce (my:row :my/row* {:c ?c :g ?g})) (?c :c/tag ?g) %)",
            "(rule (deduce (?c :c/tag ?g)) (?c :c/tag ?g) %)",
        ] {
            let reads = [
                format!("(?c :c/t {p})"),
                format!("(?c :c/m {p})"),
                format!("(?c :c/t {q})"),
                format!("(?c :c/n {q})"),
            ];
            let reads: Vec<&str> = reads.iter().map(String::as_str).collect();
            for order in orders(&reads) {
                let document = form.replace('%', &order.join(" "));
                let found = refused(&document)?;
                let of = |name: &str| {
                    found
                        .iter()
                        .filter(|(error, _)| error.to_string().contains(name))
                        .count()
                };
                assert_eq!(
                    (found.len(), of(p), of(q)),
                    (2, 1, 1),
                    "{document}: {found:#?}"
                );
            }
        }
        let first = format!("({{:of ?n :with ?f}} math-sum {p})");
        let second = format!("({{:of ?f :times ?n}} math-product {q})");
        assert_refused(
            "(query (deduce (my:row :my/row* {:c ?c :g ?g})) (?c :c/tag ?g) %)",
            &["(?c :c/n ?n)", "(?c :c/f ?f)", &first, &second],
            &[&first, &second],
        )?;
    }
    Ok(())
}

/// Each sized float type of a form is said, and each spelling this release
/// does not build.
#[dialog_common::test]
fn it_says_every_type_and_spelling_not_built() -> Result<()> {
    for form in [
        "(query (deduce (my:row :my/row* {:c ?c :n ?n})) (?c :c/n ?n) %)",
        "(rule (deduce (?c :out/n ?n)) (?c :c/n ?n) %)",
    ] {
        assert_refused(
            form,
            &["(?c :c/any (float32 ?x))", "(?c :c/any (float64 ?y))"],
            &["float32", "float64"],
        )?;
    }
    let premises = ["(?c :c/any ?x :in (max ?l))", "(?c :c/m ?y :in (min ?l))"];
    let mut first = None;
    for order in orders(&premises) {
        let document = format!(
            "(query (deduce (my:row :my/row* [?c ?n])) (?c :c/n ?n) {})",
            order.join(" ")
        );
        let said: BTreeSet<String> = refused(&document)?
            .iter()
            .map(|(error, _)| error.to_string())
            .collect();
        assert_eq!(said.len(), 2, "{document}: {said:#?}");
        assert_eq!(&said, first.get_or_insert(said.clone()), "{document}");
    }
    Ok(())
}

/// Equalities that cannot hold together do not hide what is wrong with a
/// premise beside them.
#[dialog_common::test]
fn it_says_what_stands_beside_a_contradiction() -> Result<()> {
    for form in [
        "(query (deduce (my:row :my/row* {:c ?c :n ?n})) (?c :c/n ?n) %)",
        "(rule (deduce (?c :out/n ?n)) (?c :c/n ?n) %)",
        "(rule (deduce (?c :xyz-it/is {:n ?n})) (?c :c/n ?n) %)",
    ] {
        assert_refused(
            form,
            &["(?a = 1)", "(?a = 2)", "(?c :no/a ?x)", "(?c :c/t 7)"],
            &[form, ":no/a", "7"],
        )?;
    }
    Ok(())
}

/// Two sums of two types that make one variable are one mistake, said at
/// one of them, the same one in every order.
#[dialog_common::test]
fn it_says_two_types_made_of_one_variable_once() -> Result<()> {
    let premises = [
        "(?c :c/n ?n)",
        "(?c :c/f ?f)",
        "({:of ?n :with 1} math-sum ?r)",
        "({:of ?f :with 1} math-sum ?r)",
    ];
    let mut first = None;
    for order in orders(&premises) {
        let document = format!(
            "(query (deduce (my:row :my/row* [?c ?g])) (?c :c/tag ?g) {})",
            order.join(" ")
        );
        let said: Vec<(String, String)> = refused(&document)?
            .into_iter()
            .map(|(error, part)| (error.to_string(), part))
            .collect();
        assert_eq!(said.len(), 1, "{document}: {said:#?}");
        assert_eq!(&said, first.get_or_insert(said.clone()), "{document}");
    }
    Ok(())
}

/// Each read of what may be missing that does not say so is said, beside
/// what is wrong with the premises beside it, and each value written as one
/// that may be missing where there always is one.
#[dialog_common::test]
fn it_says_every_value_that_may_be_missing() -> Result<()> {
    let premises = [
        "(?c :c/nick ?k)",
        "(?c :c/alias ?a)",
        "(?c :no/a ?x)",
        "(?c :c/pal (option ?p))",
    ];
    let parts = ["(?c :c/nick ?k)", "(?c :c/alias ?a)", ":no/a"];
    assert_refused(
        "(query (deduce (my:row :my/row* {:c ?c :n ?n})) (?c :c/n ?n) %)",
        &premises,
        &parts,
    )?;
    assert_refused(
        "(rule (deduce (?c :out/n ?n)) (?c :c/n ?n) %)",
        &premises,
        &parts,
    )?;
    assert_refused(
        "(rule (?c :c/n ?n) @name :app/e % (assert (?c :out/n (option ?n))))",
        &premises,
        &[&parts[..], &["(option ?n)"]].concat(),
    )
}

/// Each member of a record that may be missing and is read as if it never were
/// is said, beside the others of the record.
#[dialog_common::test]
fn it_says_every_member_that_may_be_missing() -> Result<()> {
    let card = "(?c :c/card {:name ?m :nick ?k :age ?a})";
    for form in [
        "(query (deduce (my:row :my/row* {:c ?c :n ?n})) (?c :c/n ?n) %)",
        "(rule (deduce (?c :out/n ?n)) (?c :c/n ?n) %)",
    ] {
        assert_refused(form, &[card, "(?c :no/a ?x)"], &[card, ":no/a"])?;
        let said = refused(&form.replace('%', card))?;
        let missing = |(error, _): &(Error, String)| matches!(error, Error::ReadUnmarked(_));
        assert_eq!(said.len(), 2, "{said:#?}");
        assert!(said.iter().all(missing), "{said:#?}");
    }
    Ok(())
}

/// A pick by the name it had is said with the name it has, where it is read and
/// where it is written.
#[dialog_common::test]
fn it_says_every_pick_by_an_old_name() -> Result<()> {
    let said = refused(
        "(deduce {:when #{(_ claim/one {:the :xyz.t/a :of ?x :is ?a})} \
         :assert #{(_ claim/one {:the :xyz.t/c :of ?x :is ?a})}})",
    )?;
    let renamed = |(error, _): &(Error, String)| matches!(error, Error::UnknownFormula(_, _, instead) if instead.contains("`claim-one`"));
    assert_eq!(said.len(), 2, "{said:#?}");
    assert!(said.iter().all(renamed), "{said:#?}");
    Ok(())
}

/// Each read of what may be missing is said whose subject nothing says, and
/// not one whose subject such a read would have said. Of two that name only
/// each other's subject, each is.
#[dialog_common::test]
fn it_says_every_subject_only_an_optional_read_names() -> Result<()> {
    let form = "(rule (deduce (?c :out/n ?n)) (?c :c/n ?n) %)";
    assert_refused(
        form,
        &[
            "(?a :c/pal (option ?b))",
            "(?b :c/nick (option ?k))",
            "(?d :c/alias (option ?l))",
        ],
        &["(?a :c/pal (option ?b))", "(?d :c/alias (option ?l))"],
    )?;
    let circle = ["(?a :c/pal (option ?b))", "(?b :c/pal (option ?a))"];
    assert_refused(form, &circle, &circle)
}

/// Two reads that name only each other's subject are each said beside a read
/// that follows from neither, and what follows from the two is not.
#[dialog_common::test]
fn it_says_a_circle_of_optional_reads_beside_another_read() -> Result<()> {
    let circle = ["(?a :c/pal (option ?b))", "(?b :c/pal (option ?a))"];
    for form in [
        "(query (deduce (my:row :my/row* {:c ?c :n ?n})) (?c :c/n ?n) %)",
        "(rule (deduce (?c :out/n ?n)) (?c :c/n ?n) %)",
    ] {
        for other in ["(?d :c/alias (option ?l))", "(?d :c/pal (option ?d))"] {
            let each = [&circle[..], &[other]].concat();
            assert_refused(form, &each, &each)?;
        }
        let tail = [&circle[..], &["(?b :c/nick (option ?k))"]].concat();
        assert_refused(form, &tail, &circle)?;
    }
    Ok(())
}

/// A fact that does not read is said beside what else is wrong, in a select
/// as in a rule.
#[dialog_common::test]
fn it_says_a_fact_that_does_not_read_beside_the_others() -> Result<()> {
    assert_refused(
        "(query (deduce (my:row :my/row* {:c ?c :n ?n})) (?c :c/n ?n) %)",
        &[
            "(?c :c/t ?t :c/m)",
            "(?c :c/t ?u :c/n)",
            "(?c :c/nick ?k)",
            "(?c :no/a ?x)",
        ],
        &[":c/m", ":c/n", "(?c :c/nick ?k)", ":no/a"],
    )
}
