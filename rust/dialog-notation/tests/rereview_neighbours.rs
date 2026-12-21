//! The classes the re-review's probes (`legacy_rereview.rs`) stand for,
//! beyond each probe's seed: a number written out where a `float32`
//! stands, wherever it is written and however it is read; a number
//! written out reaching a formula through any variable; a concept's
//! clauses kept for later documents once its rule is retracted; and one
//! variable tied to one number written two ways.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::{Analyzer, Error, Step, check, check_forms};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(claim (:src/n natural) :xyz.src/n)
(claim (:src/i integer) :xyz.src/i)
(claim (:src/f32 float32) :xyz.src/f32)
(claim (:dst/n natural) :xyz.dst/n)
(claim (:dst/f float) :xyz.dst/f)
(claim (:dst/f32 float32) :xyz.dst/f32)
(claim (:dst/any any) :xyz.dst/any)
(claim (:x/rec {:a float32 :b text}) :xyz.x/rec)
(claim (:x/keyed {text float32}) :xyz.x.keyed)
(claim (:x/pair {:a any :b any}) :xyz.x/pair)
(claim (:app/title text) :xyz.app/title)
(claim (:app/page {:html any}) :xyz.app/page)
(claim (:app/f32 {:n float32}) :xyz.app/f32)"#;

fn refusals(document: &str) -> Vec<Error> {
    let mut analyzer = Analyzer::new()
        .expect("an analyzer")
        .with_policies(dialog_html::policies());
    let checked = check(&mut analyzer, &format!("{CLAIMS}\n{document}"));
    checked
        .refusals()
        .filter_map(|said| said.refusal.clone())
        .collect()
}

/// The identities of the rules `document` installs, checked after
/// [`CLAIMS`].
fn identities(document: &str) -> Vec<String> {
    let mut analyzer = Analyzer::new()
        .expect("an analyzer")
        .with_policies(dialog_html::policies());
    let checked = check(&mut analyzer, &format!("{CLAIMS}\n{document}"));
    assert!(
        checked.refusals().next().is_none(),
        "{document}: {:?}",
        checked
            .refusals()
            .map(|said| said.message.clone())
            .collect::<Vec<_>>()
    );
    checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this().to_string()),
            Step::Induce(rule) => Some(rule.this().to_string()),
            _ => None,
        })
        .collect()
}

/// A notebook holding [`CLAIMS`] and then each of `steps`, none refused.
async fn notebook(steps: &[&str]) -> Result<Notebook> {
    let mut notebook = Notebook::open_with(dialog_html::policies()).await?;
    notebook.submit(CLAIMS).await?;
    for step in steps {
        let (_, said) = notebook.submit(step).await?;
        assert!(
            said.iter().all(|said| said.refusal.is_none()),
            "{step}: {said:?}"
        );
    }
    Ok(notebook)
}

/// The reads of a `float32` field holding `16777217` and `0.1` written
/// out, each with what it answers: one row ending so. Every way of
/// reading agrees that the fields hold the nearest `float32`s,
/// `16777216.0` and `0.10000000149011612`: a pattern of the number
/// written in, of its nearest `float32`, or of any number of which it is
/// the nearest `float32`, and a comparison either way round.
const READS: [(&str, &str); 9] = [
    ("(select (?p :dst/f32 16777216))", ":dst/f32 16777216)"),
    ("(select (?p :dst/f32 16777217))", ":dst/f32 16777216.0)"),
    ("(select (?p :dst/f32 16777216.0))", ":dst/f32 16777216.0)"),
    (
        "(select (?p :dst/f32 0.1))",
        ":dst/f32 0.10000000149011612)",
    ),
    (
        "(select (?p :dst/f32 ?v) (?v <= 0.1))",
        ":dst/f32 0.10000000149011612)",
    ),
    (
        "(select (?p :dst/f32 ?v) (0.1 >= ?v))",
        ":dst/f32 0.10000000149011612)",
    ),
    (
        "(select (?p :dst/f32 ?v) (?v = 0.1))",
        ":dst/f32 0.10000000149011612)",
    ),
    (
        "(select (?p :dst/f32 ?v) (?v > 0.1))",
        ":dst/f32 16777216.0)",
    ),
    (
        "(select (?p :dst/f32 ?v) (?v >= 16777217))",
        ":dst/f32 16777216.0)",
    ),
];

/// The nearest-float ruling (the maintainer, 2026-12-15: a literal
/// flowing into a float type takes the nearest value of that type), for
/// every way a number written out reaches a `float32` field: a write, a
/// rule's head, an inductive rule's head and a command's post (a
/// handler's send posts as a command does,
/// `it_posts_a_handlers_float32_literal_as_its_nearest_float32`). What
/// is kept is the nearest `float32`, so every read of [`READS`] finds
/// it, and a read of the field reports it.
#[dialog_common::test]
async fn it_keeps_a_number_written_into_a_float32_field_as_its_nearest_float32_however_written()
-> Result<()> {
    let data = "(assert (e:1 :src/n 1)) (assert (e:2 :src/n 2))";
    for steps in [
        vec!["(assert (x:1 :dst/f32 16777217)) (assert (x:2 :dst/f32 0.1))"],
        vec![
            "(deduce (?p :dst/f32 16777217) (?p :src/n 1))",
            "(deduce (?p :dst/f32 0.1) (?p :src/n 2))",
            data,
        ],
        vec![
            "(induce {:when   #{(?p :src/n 1)}
                      :assert #{(?p :dst/f32 16777217)}})",
            "(induce {:when   #{(?p :src/n 2)}
                      :assert #{(?p :dst/f32 0.1)}})",
            data,
        ],
        vec![
            "(induce {:when   #{(?i :app/f32! {:n ?n})}
                      :assert #{(?i :dst/f32 ?n)}})",
            "(:app/f32! {:n 16777217})",
            "(:app/f32! {:n 0.1})",
        ],
    ] {
        let mut notebook = notebook(&steps).await?;
        let (rows, _) = notebook.submit("(select (?p :dst/f32 ?v))").await?;
        let mut values: Vec<&str> = rows
            .iter()
            .filter_map(|row| row.rsplit_once(":dst/f32 ").map(|(_, value)| value))
            .collect();
        values.sort();
        assert_eq!(
            values,
            ["0.10000000149011612)", "16777216.0)"],
            "{steps:?}: {rows:?}"
        );
        for (read, answer) in READS {
            let (rows, _) = notebook.submit(read).await?;
            assert!(
                matches!(rows.as_slice(), [row] if row.ends_with(answer)),
                "{steps:?} {read}: {rows:?}"
            );
        }
    }
    Ok(())
}

/// A handler's send of a number written out into a `float32` field
/// posts it, and the post keeps the nearest `float32`, as a command
/// posted directly does.
#[dialog_common::test]
async fn it_posts_a_handlers_float32_literal_as_its_nearest_float32() -> Result<()> {
    for (literal, kept, nearest) in [
        (
            "16777217",
            ":dst/f32 16777216.0)",
            "(select (?p :dst/f32 16777216))",
        ),
        (
            "0.1",
            ":dst/f32 0.10000000149011612)",
            "(select (?p :dst/f32 ?v) (?v <= 0.1))",
        ),
    ] {
        let mut notebook = notebook(&[
            "(induce {:when   #{(?i :app/f32! {:n ?n})}
                      :assert #{(?i :dst/f32 ?n)}})",
            &format!(
                "(view/html (?p :app/page [:button {{:onclick (:app/f32! {{:n {literal}}})}} \
                 \"go\"]) (?p :app/title ?t))"
            ),
            "(assert (x:1 :app/title \"t\"))",
        ])
        .await?;
        let mut page = notebook
            .page(
                "(select (x:1 :app/page {:html ?h}))",
                dialog_html::StringHost::default(),
            )
            .await?;
        notebook.frame(&mut page).await?;
        let sent = page
            .html
            .fired(&dialog_html::Fired {
                binding: 0,
                data: Vec::new(),
            })?
            .text()?;
        let (_, said) = notebook.submit(&sent).await?;
        assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
        let (rows, _) = notebook.submit("(select (?p :dst/f32 ?v))").await?;
        assert!(
            matches!(rows.as_slice(), [row] if row.ends_with(kept)),
            "{sent}: {rows:?}"
        );
        for read in [format!("(select (?p :dst/f32 {literal}))"), nearest.into()] {
            let (rows, _) = notebook.submit(&read).await?;
            assert_eq!(rows.len(), 1, "{sent} {read}: {rows:?}");
        }
    }
    Ok(())
}

/// A member of a record and an entry of a keyed collection typed
/// `float32` keep a number written out as its nearest `float32`, and a
/// pattern of the number written in finds it.
#[dialog_common::test]
async fn it_keeps_a_float32_member_or_entry_as_its_nearest_float32() -> Result<()> {
    let mut notebook =
        notebook(&["(assert (x:1 :x/rec {:a 0.1 :b \"t\"})) (assert (x:1 :x/keyed {\"k\" 0.1}))"])
            .await?;
    for read in [
        "(select (?p :x/rec {:a 0.1 :b ?b}))",
        "(select (?p :x/rec {:a ?a :b ?b}))",
        "(select (?p :x/keyed {\"k\" 0.1}))",
        "(select (?p :x/keyed {\"k\" ?v}))",
    ] {
        let (rows, _) = notebook.submit(read).await?;
        assert!(
            matches!(rows.as_slice(), [row] if row.contains("0.10000000149011612")),
            "{read}: {rows:?}"
        );
    }
    Ok(())
}

/// A rule's comparison of a `float32` read with a number written out
/// compares the read with the number's nearest `float32`, in `:when` and
/// under `unless`, so a rule over the value `0.1` written in concludes
/// what a select of it answers.
#[dialog_common::test]
async fn it_compares_a_float32_read_with_a_numbers_nearest_float32_in_a_rule() -> Result<()> {
    let data = "(assert (e:1 :src/n 1)) (assert (e:1 :src/f32 0.1))";
    for rule in [
        "(deduce (?p :dst/n ?x) (?p :src/f32 ?v) (?p :src/n ?x) (?v <= 0.1))",
        "(deduce (?p :dst/n ?x) (?p :src/f32 ?v) (?p :src/n ?x) (0.1 >= ?v))",
        "(deduce (?p :dst/n ?x) (?p :src/n ?x) (?p :src/f32 ?v) (unless (?v > 0.1)))",
    ] {
        let mut notebook = notebook(&[rule, data]).await?;
        let (rows, _) = notebook.submit("(select (?p :dst/n ?v))").await?;
        assert_eq!(rows, ["(e:1 :dst/n 1)"], "{rule}");
    }
    let mut notebook = notebook(&[
        "(induce {:when   #{(?p :src/f32 ?v)
                            (?p :src/n ?x)
                            (?v <= 0.1)}
                  :assert #{(?p :dst/n ?x)}})",
        data,
    ])
    .await?;
    let (rows, _) = notebook.submit("(select (?p :dst/n ?v))").await?;
    assert_eq!(rows, ["(e:1 :dst/n 1)"]);
    Ok(())
}

/// A rule is one rule whichever number written out stands for one value
/// of a `float32`: `16777217` and `16777216.0` in a head, `0.1` and its
/// nearest `float32` in a comparison, and a constant a concept's equality
/// ties to a read of the field and one written in the read. A number past
/// `float32`'s range is still refused at the check.
#[dialog_common::test]
fn it_identifies_a_rule_by_the_float32_its_numbers_are() {
    for (one, other) in [
        (
            "(deduce (?p :dst/f32 16777217) (?p :src/n ?x))",
            "(deduce (?p :dst/f32 16777216.0) (?p :src/n ?x))",
        ),
        (
            "(deduce (?p :dst/n ?x) (?p :src/f32 ?v) (?p :src/n ?x) (?v <= 0.1))",
            "(deduce (?p :dst/n ?x) (?p :src/f32 ?v) (?p :src/n ?x) (?v <= 0.10000000149011612))",
        ),
        (
            "(concept (?p :dst/any ?x) (?p :src/n ?x) (?k = 0.1) (?p :src/f32 ?k))",
            "(concept (?p :dst/any ?x) (?p :src/n ?x) (?p :src/f32 0.10000000149011612))",
        ),
    ] {
        assert_eq!(identities(one), identities(other), "{one} and {other}");
    }
    for refused in [
        "(deduce (?p :dst/f32 1e39) (?p :src/n ?x))",
        "(assert (x:1 :dst/f32 1e39))",
    ] {
        let errors = refusals(refused);
        assert!(
            matches!(errors.as_slice(), [Error::Refused(why)] if why.contains("`1e39` is no float32")),
            "{refused}: {errors:?}"
        );
    }
}

/// Finding 2's class: a number written out that the operands' kind
/// cannot hold reaches arithmetic through a variable however the
/// variable is bound to it: renamed, through a chain of renamings, by an
/// equality written either way round or after the formula, or as what a
/// formula of numbers alone computes, where the engine types such a
/// formula by its operands and not by what it computes, so `0.5 + 0.5`
/// is a float (before, the check accepted it as the number 1 and
/// Dialog-DB refused it, "Type inference failed"); in a `deduce`, an inductive rule,
/// a concept, a select and a view alike. Each is `Error::Mistyped` at the
/// check, naming the kind written and the number's.
#[dialog_common::test]
fn it_refuses_an_inexact_literal_reaching_arithmetic_through_any_variable() {
    let natural = [
        "(?k = 1.5) (?j = ?k) ({:of ?x :with ?j} math/sum ?r)",
        "(?k = 1.5) (?j = ?k) (?m = ?j) ({:of ?x :with ?m} math/sum ?r)",
        "(1.5 = ?k) ({:of ?x :with ?k} math/sum ?r)",
        "({:of ?x :with ?k} math/sum ?r) (?k = 1.5)",
        "({:of 1 :with 0.5} math/sum ?k) ({:of ?x :with ?k} math/sum ?r)",
        "({:of 0.5 :with 0.5} math/sum ?k) ({:of ?x :with ?k} math/sum ?r)",
        "(?j = 0.5) ({:of 2 :with ?j} math/sum ?k) (?m = ?k) ({:of ?x :with ?m} math/sum ?r)",
        "(?k = 1.5) ({:of ?k :times ?x} math/product ?r)",
    ];
    for premises in natural {
        for document in [
            format!("(deduce (?p :dst/any ?r) (?p :src/n ?x) {premises})"),
            format!(
                "(induce {{:when   #{{(?p :src/n ?x)
                                          {premises}}}
                              :assert #{{(?p :dst/any ?r)}}}})"
            ),
            format!("(concept (?p :dst/any ?r) (?p :src/n ?x) {premises})"),
            format!("(select (?p :src/n ?x) {premises})"),
            format!("(view/html (?p :app/page [:h1 ?r]) (?p :src/n ?x) {premises})"),
        ] {
            let refused = refusals(&document);
            assert!(
                matches!(refused.as_slice(), [Error::Mistyped(mistyped)]
                    if mistyped.declared == "natural" && mistyped.bound == "float"),
                "{document}: {refused:?}"
            );
        }
    }
    // A quotient divides floats whatever its operands (the maintainer,
    // 2026-12-15), so `2.5` reaching one is no misfit: what it makes is a
    // float, which `any` holds. It was `Error::Mistyped` while a quotient
    // of naturals divided naturals.
    for document in [
        "(deduce (?p :dst/any ?r) (?p :src/n ?x) (?k = 2.5) ({:of ?x :by ?k} math/quotient ?r))",
        "(select (?p :src/n ?x) (?k = 2.5) ({:of ?x :by ?k} math/quotient ?r))",
    ] {
        let refused = refusals(document);
        assert!(refused.is_empty(), "{document}: {refused:?}");
    }
    for (premises, declared, bound) in [
        (
            "(?p :src/n ?x) (?k = -1) ({:of ?x :with ?k} math/sum ?r)",
            "natural",
            "integer",
        ),
        (
            "(?p :src/i ?x) (?k = 0.5) ({:of ?x :times ?k} math/product ?r)",
            "integer",
            "float",
        ),
    ] {
        let document = format!("(deduce (?p :dst/any ?r) {premises})");
        let refused = refusals(&document);
        assert!(
            matches!(refused.as_slice(), [Error::Mistyped(mistyped)]
                if mistyped.declared == declared && mistyped.bound == bound),
            "{document}: {refused:?}"
        );
    }
}

/// What is accepted runs: a number written out that the operands' kind
/// holds exactly reaches arithmetic through a variable, renamed or not,
/// and the rule concludes what the number written in the formula does.
#[dialog_common::test]
async fn it_adds_an_exact_literal_reaching_arithmetic_through_a_variable() -> Result<()> {
    for (premises, sum) in [
        ("(?k = 1.0) ({:of ?x :with ?k} math/sum ?r)", 4),
        ("(?k = 1) (?j = ?k) ({:of ?x :with ?j} math/sum ?r)", 4),
        (
            "({:of 2 :with 1.0} math/sum ?k) ({:of ?x :with ?k} math/sum ?r)",
            6,
        ),
        (
            "(?j = 1.0) ({:of 2 :with ?j} math/sum ?k) ({:of ?x :with ?k} math/sum ?r)",
            6,
        ),
    ] {
        let rule = format!("(deduce (?p :dst/n ?r) (?p :src/n ?x) {premises})");
        assert!(refusals(&rule).is_empty(), "{rule}: {:?}", refusals(&rule));
        let mut notebook = notebook(&[&rule, "(assert (e:1 :src/n 3))"]).await?;
        let (rows, _) = notebook.submit("(select (?p :dst/n ?v))").await?;
        assert_eq!(rows, [format!("(e:1 :dst/n {sum})")], "{rule}");
    }
    Ok(())
}

/// A refused rule of finding 2's class concludes nothing: the document
/// is refused whole, and nothing is installed.
#[dialog_common::test]
async fn it_concludes_nothing_of_an_inexact_literal_reaching_arithmetic() -> Result<()> {
    let mut notebook = notebook(&[]).await?;
    let rule = "(deduce (?p :dst/n ?r) (?p :src/n ?x) (?k = 1.5) (?j = ?k) \
                ({:of ?x :with ?j} math/sum ?r))";
    let refused = notebook.submit(rule).await;
    let error = refused.expect_err("refused");
    assert!(
        matches!(error.downcast_ref::<Error>(), Some(Error::Mistyped(_))),
        "{error:#}"
    );
    notebook.submit("(assert (e:1 :src/n 3))").await?;
    let (rows, _) = notebook.submit("(select (?p :dst/n ?v))").await?;
    assert!(rows.is_empty(), "{rows:?}");
    Ok(())
}

/// The concept the clauses of which make `(?p :x/pair {:a ?h :b ?h})`
/// hold a list itself, beside a read of its title.
const PAIR: &str =
    "(concept (?p :x/pair {:a ?a :b ?b}) (?p :app/title ?t) (?a = [:w ?b]) (?b = ?t))";

/// The read [`PAIR`]'s clauses refuse.
const CIRCLE: &str = "(select (?p :x/pair {:a ?h :b ?h}))";

/// The rules `checked` installs.
fn installed(checked: &dialog_notation::Checked) -> Vec<String> {
    checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this().to_string()),
            _ => None,
        })
        .collect()
}

fn refused(analyzer: &mut Analyzer, document: &str) -> Vec<Error> {
    check(analyzer, document)
        .refusals()
        .filter_map(|said| said.refusal.clone())
        .collect()
}

/// Finding 3's class: a clause two concepts keep stays while either's
/// rule stands, and goes once both are retracted; a concept whose rule
/// is retracted document by document (`check_forms`) forgets its clause
/// as a whole document does; and a concept defined again after its
/// retraction refuses the read again.
#[dialog_common::test]
fn it_keeps_a_concepts_clause_while_a_rule_of_it_stands() -> Result<()> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    assert!(refused(&mut analyzer, CLAIMS).is_empty());
    let first = check(&mut analyzer, PAIR);
    assert!(first.refusals().next().is_none());
    // The same clause, of a concept of another body.
    let second = check(
        &mut analyzer,
        "(concept (?p :x/pair {:a ?a :b ?b}) (?p :app/title ?t) (?p :src/n ?n) (?a = [:w ?b]) \
         (?b = ?t))",
    );
    assert!(second.refusals().next().is_none());
    let (first, second) = (installed(&first), installed(&second));
    assert!(
        matches!((first.as_slice(), second.as_slice()), ([a], [b]) if a != b),
        "{first:?} {second:?}"
    );
    assert!(
        matches!(
            refused(&mut analyzer.clone(), CIRCLE).as_slice(),
            [Error::Circular(..)]
        ),
        "both stand"
    );
    assert!(refused(&mut analyzer, &format!("(retract {})", first[0])).is_empty());
    assert!(
        matches!(
            refused(&mut analyzer.clone(), CIRCLE).as_slice(),
            [Error::Circular(..)]
        ),
        "the second stands"
    );
    assert!(refused(&mut analyzer, &format!("(retract {})", second[0])).is_empty());
    let after = refused(&mut analyzer.clone(), CIRCLE);
    assert!(after.is_empty(), "both retracted: {after:?}");
    // Defined again, its clause refuses the read again.
    assert!(refused(&mut analyzer, PAIR).is_empty());
    assert!(
        matches!(
            refused(&mut analyzer.clone(), CIRCLE).as_slice(),
            [Error::Circular(..)]
        ),
        "defined again"
    );

    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    assert!(
        check_forms(&mut analyzer, CLAIMS)
            .refusals()
            .next()
            .is_none()
    );
    let defined = check_forms(&mut analyzer, PAIR);
    assert!(defined.refusals().next().is_none());
    let rules = installed(&defined);
    assert_eq!(rules.len(), 1, "{rules:?}");
    let forms = |analyzer: &mut Analyzer, document: &str| -> Vec<Error> {
        check_forms(analyzer, document)
            .refusals()
            .filter_map(|said| said.refusal.clone())
            .collect()
    };
    assert!(
        matches!(
            forms(&mut analyzer.clone(), CIRCLE).as_slice(),
            [Error::Circular(..)]
        ),
        "form by form"
    );
    assert!(forms(&mut analyzer, &format!("(retract {})", rules[0])).is_empty());
    let after = forms(&mut analyzer, CIRCLE);
    assert!(after.is_empty(), "retracted form by form: {after:?}");
    Ok(())
}

/// Finding 3 through a branch: a concept's rule retracted by a document
/// submitted to a notebook no longer refuses a read of the concept, and
/// the read answers what the facts hold.
#[dialog_common::test]
async fn it_reads_a_retracted_concepts_relation_through_a_branch() -> Result<()> {
    let mut notebook = notebook(&[]).await?;
    let (_, said) = notebook.submit(PAIR).await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    let rules = identities(PAIR);
    assert_eq!(rules.len(), 1, "{rules:?}");
    let refused = notebook.submit(CIRCLE).await.expect_err("refused");
    assert!(
        matches!(refused.downcast_ref::<Error>(), Some(Error::Circular(..))),
        "{refused:#}"
    );
    notebook.submit(&format!("(retract {})", rules[0])).await?;
    notebook
        .submit("(assert (p:2 :x/pair {:a 5 :b 5}))")
        .await?;
    let (rows, _) = notebook.submit(CIRCLE).await?;
    assert_eq!(rows, ["(p:2 :x/pair {:a 5 :b 5})"]);
    Ok(())
}

/// A concept's rule retracted and the concept defined anew in one
/// document leaves the relation a concept's: a write of it in a later
/// document is refused, `Error::Derived`, and nothing of that document
/// is kept. The retract frees the attribute only where nothing defines
/// it any more (`it_reads_a_retracted_concepts_relation_through_a_branch`).
#[dialog_common::test]
async fn it_refuses_a_write_of_a_concept_retracted_and_defined_anew() -> Result<()> {
    let mut notebook = notebook(&[]).await?;
    notebook.submit(PAIR).await?;
    let rules = identities(PAIR);
    notebook
        .submit(&format!(
            "(retract {})\n(concept (?p :x/pair {{:a ?t :b ?t}}) (?p :app/title ?t))",
            rules[0]
        ))
        .await?;
    let refused = notebook
        .submit("(assert (e:9 :app/title \"kept?\"))\n(assert (p:2 :x/pair {:a 5 :b 5}))")
        .await;
    assert!(
        matches!(
            refused
                .as_ref()
                .map_err(|error| error.downcast_ref::<Error>()),
            Err(Some(Error::Derived(derived))) if derived.relation == ":x/pair"
        ),
        "{refused:?}"
    );
    let (rows, _) = notebook.submit("(select (e:9 :app/title ?t))").await?;
    assert!(rows.is_empty(), "nothing of the document is kept: {rows:?}");
    Ok(())
}

/// A concept defined and its rule retracted in one document leaves no
/// concept: a write of the relation in a later document is accepted, a
/// plain claim's.
#[dialog_common::test]
async fn it_takes_a_write_of_a_concept_defined_and_retracted_in_one_document() -> Result<()> {
    let mut notebook = notebook(&[]).await?;
    let rules = identities(PAIR);
    notebook
        .submit(&format!("{PAIR}\n(retract {})", rules[0]))
        .await?;
    notebook
        .submit("(assert (p:2 :x/pair {:a 5 :b 5}))")
        .await?;
    let (rows, _) = notebook.submit(CIRCLE).await?;
    assert_eq!(rows, ["(p:2 :x/pair {:a 5 :b 5})"]);
    Ok(())
}

/// Finding 4's class: one variable tied to one number however each tie
/// writes it, directly, through a chain of variables, in either order,
/// below zero, and `0` with `-0.0`, is one value, and the select answers
/// as with the number written once. Two numbers are still refused.
#[dialog_common::test]
async fn it_ties_a_variable_to_one_number_however_written() -> Result<()> {
    let mut notebook = notebook(&["(assert (e:1 :app/title \"t\"))"]).await?;
    let (once, _) = notebook
        .submit("(select (?p :app/title ?t) (?h = 1))")
        .await?;
    assert_eq!(once.len(), 1, "{once:?}");
    for ties in [
        "(?h = 1) (?h = 1.0)",
        "(?h = 1.0) (?h = 1)",
        "(?h = 1) (?g = ?h) (?g = 1.0)",
        "(?h = 1) (?g = 1.0) (?h = ?g)",
        "(?h = -2) (?h = -2.0)",
        "(?h = 0) (?h = -0.0)",
    ] {
        let read = format!("(select (?p :app/title ?t) {ties})");
        let refused = refusals(&read);
        assert!(refused.is_empty(), "{read}: {refused:?}");
        let (rows, _) = notebook.submit(&read).await?;
        assert_eq!(rows, once, "{read}");
    }
    for ties in ["(?h = 1) (?h = 1.5)", "(?h = 1) (?g = ?h) (?g = 2.0)"] {
        let read = format!("(select (?p :app/title ?t) {ties})");
        let refused = refusals(&read);
        assert!(
            matches!(refused.as_slice(), [Error::Refused(why)] if why.contains("tied to both")),
            "{read}: {refused:?}"
        );
    }
    Ok(())
}

/// A definition one variable of which is tied to one number written two
/// ways is one definition, whichever order the ties are written in, and
/// concludes the number: a `deduce` as the first tie writes it, as it
/// keeps the ties of a number (`crate::expand::closure::closed_deduce`),
/// and a concept as the tie without a point does
/// (`crate::expand::closure`); `1` and `1.0` are one number.
#[dialog_common::test]
async fn it_identifies_a_definition_tying_one_number_two_ways_as_one() -> Result<()> {
    let rule = |ties: &str| format!("(deduce (?p :dst/any ?h) (?p :app/title ?t) {ties})");
    let concept = |ties: &str| format!("(concept (?p :dst/any ?h) (?p :app/title ?t) {ties})");
    for make in [rule, concept] {
        let one = identities(&make("(?h = 1) (?h = 1.0)"));
        assert_eq!(one, identities(&make("(?h = 1.0) (?h = 1)")));
        assert_eq!(one, identities(&make("(?h = 1)")));
    }
    let mut notebook = notebook(&[
        &rule("(?h = 1.0) (?h = 1)"),
        "(assert (e:1 :app/title \"t\"))",
    ])
    .await?;
    let (rows, _) = notebook.submit("(select (?p :dst/any ?v))").await?;
    assert_eq!(rows, ["(e:1 :dst/any 1.0)"]);
    let mut notebook = self::notebook(&[
        &concept("(?h = 1.0) (?h = 1)"),
        "(assert (e:1 :app/title \"t\"))",
    ])
    .await?;
    let (rows, _) = notebook.submit("(select (?p :dst/any ?v))").await?;
    assert_eq!(rows, ["(e:1 :dst/any 1)"]);
    Ok(())
}
