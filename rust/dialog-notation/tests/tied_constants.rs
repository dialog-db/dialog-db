//! A constant tied to a variable by `=` says what the variable's reads
//! elect among: the values of its type, and for a number the numbers of
//! any type (#1308, #1436). So a rule, a concept, a select, an effect and
//! an `induce` with one body hold of the same values, and hold where the
//! constant is written into the read.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Step};

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "(concept :c/go :the xyz.c/go :as any)
    (concept :k/v :the xyz.k/v :as {:v any})
    (concept :c/v :the xyz.c/v :as any)
    (concept :c/w :the xyz.c/w :as any)
    (concept :c/r :the xyz.c/r :as {:m any})
    (concept :out/rule :the xyz.out/rule :as any)
    (concept :out/effect :the xyz.out/effect :as any)
    (concept :out/head :the xyz.out/head :as any)
    (concept :out/induce :the xyz.out/induce :as any)";

/// A value, and the kind its type is elected in.
const VALUES: [(&str, &str); 10] = [
    ("'foo/bar", "symbol"),
    ("'foo/baz", "symbol"),
    (":a", "entity"),
    (":b", "entity"),
    ("\"a\"", "text"),
    ("true", "boolean"),
    ("1", "number"),
    ("2", "number"),
    ("3.5", "number"),
    ("-1", "number"),
];

/// Whether anything is answered to `text`.
async fn holds(notebook: &mut Notebook, text: &str) -> Result<bool> {
    Ok(!notebook.submit(text).await?.0.is_empty())
}

/// Of a field of one value written twice, a tie to the first value holds
/// where the second is of another kind, and a tie to the second always,
/// in every form and spelling.
#[dialog_common::test]
async fn it_elects_among_the_values_of_the_constants_kind_in_every_form() -> Result<()> {
    let mut wrong = Vec::new();
    for (first, one) in VALUES {
        for (second, other) in VALUES {
            if first == second {
                continue;
            }
            for (constant, expected) in [(first, one != other), (second, true)] {
                for tie in [
                    format!("(?v = {constant})"),
                    format!("({constant} = ?v)"),
                    format!("(?v = ?w) (?w = {constant})"),
                ] {
                    let mut notebook = Notebook::open().await?;
                    notebook.submit(CLAIMS).await?;
                    notebook
                        .submit(&format!("(assert (t:1 :c/v {first}))"))
                        .await?;
                    notebook
                        .submit(&format!("(assert (t:1 :c/v {second}))"))
                        .await?;
                    for line in [
                        format!("(rule (deduce (?t :out/rule* ?v)) (?t :c/v ?v) {tie})"),
                        format!("(rule (deduce (?t :k/v {{:v ?v}})) (?t :c/v ?v) {tie})"),
                        format!(
                            "(rule (?t :c/go! ?g) @name :app/e (?t :c/v ?v) {tie}
                               (assert (?t :out/effect* ?v)))"
                        ),
                        format!(
                            "(induce {{:when #{{(?t :c/go ?g) (?t :c/v ?v) {tie}}}
                                       :assert #{{(?t :out/induce* ?v)}}}})"
                        ),
                        "(assert (t:1 :c/go 1)) (assert (t:1 :c/go! 1))".to_string(),
                    ] {
                        notebook.submit(&line).await?;
                    }
                    for (form, select) in [
                        ("rule", "(?t :out/rule* ?v)".to_string()),
                        ("concept", "(?t :k/v {:v ?v})".to_string()),
                        (
                            "select",
                            format!(
                                "(query (deduce (my:row :my/row* [?t ?v])) (?t :c/v ?v) {tie})"
                            ),
                        ),
                        (
                            "written",
                            format!("(query (deduce (my:row :my/row* [?t])) (?t :c/v {constant}))"),
                        ),
                        ("effect", "(?t :out/effect* ?v)".to_string()),
                        ("induce", "(?t :out/induce* ?v)".to_string()),
                    ] {
                        if holds(&mut notebook, &select).await? != expected {
                            wrong.push(format!("{form}: {first} then {second}, {tie}"));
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

/// An effect whose head is the read tied to a constant fires where the
/// constant is the value its kind elects, whatever else stands beside it,
/// as the effect with the constant written into its head does.
#[dialog_common::test]
async fn it_fires_an_effect_on_the_value_its_kind_elects() -> Result<()> {
    let mut wrong = Vec::new();
    for (beside, _) in VALUES {
        for (constant, _) in VALUES {
            if beside == constant {
                continue;
            }
            let mut fired = Vec::new();
            for (head, tie) in [
                ("(?t :c/v ?v)".to_string(), format!("(?v = {constant})")),
                (format!("(?t :c/v {constant})"), String::new()),
            ] {
                let mut notebook = Notebook::open().await?;
                notebook.submit(CLAIMS).await?;
                for line in [
                    format!("(rule {head} @name :app/e {tie} (assert (?t :out/head* true)))"),
                    format!("(assert (t:1 :c/v* {constant})) (assert (t:1 :c/v* {beside}))"),
                ] {
                    notebook.submit(&line).await?;
                }
                fired.push(holds(&mut notebook, "(?t :out/head* ?v)").await?);
            }
            if fired[0] != fired[1] {
                wrong.push(format!("{constant} beside {beside}: {fired:?}"));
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

/// A rule, a concept, an effect and an `induce` of `body`, each of the
/// entities `:c/go` names.
fn rules(body: &str) -> [String; 4] {
    [
        format!("(rule (deduce (?t :out/rule* true)) (?t :c/go ?g) {body})"),
        format!(
            "(concept :k/held :the xyz.k/held :as {{:g any}})
             (rule (deduce (?t :k/held {{:g ?g}})) (?t :c/go ?g) {body})"
        ),
        format!("(rule (?t :c/go! ?g) @name :app/e {body} (assert (?t :out/effect* true)))"),
        format!("(induce {{:when #{{(?t :c/go ?g) {body}}} :assert #{{(?t :out/induce* true)}}}})"),
    ]
}

/// What asks where `body` holds as a rule, a concept, a select, an effect and
/// an `induce` say, in that order.
fn selects(body: &str) -> [String; 5] {
    [
        "(?t :out/rule* ?v)".to_string(),
        "(?t :k/held {:g ?g})".to_string(),
        format!("(query (deduce (my:row :my/row* [?t ?g])) (?t :c/go ?g) {body})"),
        "(?t :out/effect* ?v)".to_string(),
        "(?t :out/induce* ?v)".to_string(),
    ]
}

/// Whether a body holds of `t:1` in each form [`selects`] asks. `facts` are
/// submitted one by one.
async fn forms(facts: &[String], body: &str) -> Result<[bool; 5]> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    for line in rules(body) {
        notebook.submit(&line).await?;
    }
    for fact in facts {
        notebook.submit(fact).await?;
    }
    notebook
        .submit("(assert (t:1 :c/go 1)) (assert (t:1 :c/go! 1))")
        .await?;
    let mut held = [false; 5];
    for (form, select) in held.iter_mut().zip(selects(body)) {
        *form = holds(&mut notebook, &select).await?;
    }
    Ok(held)
}

/// A constant tied to a variable is its value within `unless` too, whatever
/// type is written outside: `(?t :c/w ?v) (?v = :a) (unless (?t :c/v ?v))`
/// holds in every form where the body with `:a` written in both reads does.
#[dialog_common::test]
async fn it_reads_a_tied_constant_within_unless_in_every_form() -> Result<()> {
    let mut wrong = Vec::new();
    for (constant, kind) in [
        (":a", "entity"),
        ("\"a\"", "text"),
        ("true", "boolean"),
        ("1", "number"),
    ] {
        for (second, other) in [(":b", "entity"), ("\"x\"", "text"), ("2", "number")] {
            let facts = [
                format!("(assert (t:1 :c/w {constant}))"),
                format!("(assert (t:1 :c/v {constant}))"),
                format!("(assert (t:1 :c/v {second}))"),
            ];
            // Another value of the constant's kind is elected over it.
            let expected = kind == other;
            let mut bodies = vec![
                format!("(?t :c/w {constant}) (unless (?t :c/v {constant}))"),
                format!("(?t :c/w ?v) (?v = {constant}) (unless (?t :c/v ?v))"),
                format!("(unless (?t :c/v ?v)) ({constant} = ?v) (?t :c/w ?v)"),
                format!("(?t :c/w ?v) (?v = ?u) (?u = {constant}) (unless (?t :c/v ?u))"),
            ];
            if kind != "number" {
                bodies.push(format!(
                    "(?t :c/w ({kind} ?v)) (?v = {constant}) (unless (?t :c/v ?v))"
                ));
            }
            for body in bodies {
                let held = forms(&facts, &body).await?;
                if held != [expected; 5] {
                    wrong.push(format!("{body}, then {second}: {held:?}"));
                }
                // With the other value stored after it in both relations,
                // either both reads find the constant or neither does.
                let mut both = facts.to_vec();
                both.push(format!("(assert (t:1 :c/w {second}))"));
                let held = forms(&both, &body).await?;
                if held != [false; 5] {
                    wrong.push(format!("{body}, then {second} in both: {held:?}"));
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

/// Enough rows that a negation reads its relation once and joins them, where
/// it looks a few up one by one.
const MANY: usize = 20;

/// The answer does not turn on how many rows ask: each of many entities is
/// left out as one alone is, in every form and spelling.
#[dialog_common::test]
async fn it_reads_a_tied_constant_within_unless_of_many_rows() -> Result<()> {
    let mut wrong = Vec::new();
    for (constant, kind, second) in [
        (":a", "entity", "\"x\""),
        ("\"a\"", "text", ":b"),
        ("true", "boolean", "2"),
        ("1", "number", "\"x\""),
    ] {
        let mut bodies = vec![
            format!("(?t :c/w {constant}) (unless (?t :c/v {constant}))"),
            format!("(?t :c/w ?v) (?v = {constant}) (unless (?t :c/v ?v))"),
        ];
        if kind != "number" {
            bodies.push(format!(
                "(?t :c/w ({kind} ?v)) (?v = {constant}) (unless (?t :c/v ?v))"
            ));
        }
        for body in bodies {
            let mut notebook = Notebook::open().await?;
            notebook.submit(CLAIMS).await?;
            for line in rules(&body) {
                notebook.submit(&line).await?;
            }
            // The first half holds the constant under `unless` too.
            for (relation, value, held) in [
                (":c/w", constant, MANY * 2),
                (":c/v", constant, MANY),
                (":c/v", second, MANY),
                (":c/go", "1", MANY * 2),
                (":c/go!", "1", MANY * 2),
            ] {
                let facts: Vec<String> = (0..held)
                    .map(|at| format!("(assert (t:{at} {relation} {value}))"))
                    .collect();
                notebook.submit(&facts.join(" ")).await?;
            }
            let mut held = Vec::new();
            for select in selects(&body) {
                held.push(notebook.submit(&select).await?.0.len());
            }
            if held != [MANY; 5] {
                wrong.push(format!("{body}, then {second}: {held:?}"));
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

/// With nothing stored after it, a tied value the read under `unless` finds
/// leaves the row out: a fact and its opposite never hold together.
#[dialog_common::test]
async fn it_never_holds_with_its_opposite() -> Result<()> {
    for constant in [":a", "\"a\"", "true", "1", "3.5"] {
        for second in [":b", "\"x\"", "2"] {
            let facts = [
                format!("(assert (t:1 :c/v {constant}))"),
                format!("(assert (t:1 :c/v {second}))"),
            ];
            let body = format!("(?t :c/v ?v) (?v = {constant}) (unless (?t :c/v ?v))");
            assert_eq!(forms(&facts, &body).await?, [false; 5], "{body}, {second}");
        }
    }
    Ok(())
}

/// A read of the session's layer, and of every layer, elects by the tied
/// constant's kind in every form that may ask them.
#[dialog_common::test]
async fn it_elects_by_a_tied_constant_in_a_layer() -> Result<()> {
    for layer in [":session", "_"] {
        for (constant, second) in [(":a", "\"x\""), ("\"a\"", ":b"), ("1", "\"x\"")] {
            let facts = [
                format!("(assert (t:1 :c/v {constant} :in :session))"),
                format!("(assert (t:1 :c/v {second} :in :session))"),
            ];
            let written = forms(&facts, &format!("(?t :c/v {constant} :in {layer})")).await?;
            let tied = forms(
                &facts,
                &format!("(?t :c/v ?v :in {layer}) (?v = {constant})"),
            )
            .await?;
            assert_eq!(written, [true; 5], "{constant} in {layer}");
            assert_eq!(tied, written, "{constant} then {second} in {layer}");
        }
    }
    Ok(())
}

/// A number tied beside a read of another number type is compared by its
/// value within `unless`, and through no type's lens. `1.5` is no integer, so
/// a read of an integer under `unless` never matches it, and is refused.
#[dialog_common::test]
async fn it_reads_a_tied_number_through_no_lens_within_unless() -> Result<()> {
    for (stored, constant, expected) in [("1", "1", false), ("1", "2", true), ("2", "1", true)] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        notebook
            .submit("(concept :c/i :the xyz.c/i :as integer)")
            .await?;
        notebook
            .submit(&format!(
                "(assert (t:1 :c/i {stored})) (assert (t:1 :c/w {constant}))"
            ))
            .await?;
        let body = format!("(?t :c/w ?v) (?v = {constant}) (unless (?t :c/i ?v))");
        notebook
            .submit(&format!("(rule (deduce (?t :out/rule* true)) {body})"))
            .await?;
        for text in ["(?t :out/rule* ?v)".to_string(), asking(&body)] {
            assert_eq!(
                holds(&mut notebook, &text).await?,
                expected,
                "{text}, {stored}"
            );
        }
    }
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook
        .submit(
            "(concept :c/i :the xyz.c/i :as integer) (assert (t:1 :c/i 1)) (assert (t:1 :c/w 1.5))",
        )
        .await?;
    let body = "(?t :c/w ?v) (?v = 1.5) (unless (?t :c/i ?v))";
    let refused = notebook.submit(&asking(body)).await;
    assert!(
        matches!(
            refused.as_ref().map_err(|error| error.downcast_ref()),
            Err(Some(dialog_notation::Error::Refused(why)))
                if why.contains("`1.5` is no integer")
        ),
        "{refused:?}"
    );
    Ok(())
}

/// A number is read through the type of the claim it is read by, so a
/// stored 4.3 is 4 to an author who claims the relation as `integer`, and
/// 4 is found there by `(?n = 4)`. The 4 written into the read is read
/// through the same type, and finds the same (#1592), in every form.
#[dialog_common::test]
async fn it_finds_a_number_written_or_tied_as_its_claim_reads_it() -> Result<()> {
    // The type claimed, what is stored, the number asked for, and whether
    // it is found, by the tie and written into the read alike.
    let cases = [
        ("integer", vec!["4.3"], "4", true),
        ("integer", vec!["4"], "4", true),
        ("integer", vec!["-4.3"], "-5", true),
        ("integer", vec!["-4.3"], "-4", false),
        ("natural8", vec!["4.3"], "4", true),
        ("natural8", vec!["300"], "44", false),
        ("natural8", vec!["300"], "255", false),
        ("float", vec!["4.3"], "4", false),
        ("any", vec!["4.3"], "4", false),
        ("any", vec!["4.3"], "4.3", true),
        // One value is elected among those the type reads.
        ("integer", vec!["4.3", "\"x\""], "4", true),
        ("integer", vec!["4", "\"x\""], "4", true),
        ("integer", vec!["\"x\"", "4.3"], "4", true),
        ("integer", vec!["4", "7.5"], "4", false),
        ("integer", vec!["4", "7.5"], "7", true),
    ];
    let mut wrong = Vec::new();
    for (kind, stored, asked, expected) in cases {
        let mut notebook = Notebook::open().await?;
        notebook
            .submit("(concept :other/score :the demo.p/score :as any)")
            .await?;
        for value in &stored {
            notebook
                .submit(&format!("(assert (p:1 :other/score {value}))"))
                .await?;
        }
        for line in [
            format!("(concept :p/score :the demo.p/score :as {kind})"),
            "(concept :p/tied :the demo.p/tied :as boolean)".to_string(),
            "(concept :p/lifted :the demo.p/lifted :as {:n any})".to_string(),
            format!(
                "(deduce {{:when #{{(?p :p/score ?n) (?n = {asked})}}
                           :assert #{{(?p :p/tied* true)}}}})"
            ),
            format!("(rule (deduce (?p :p/lifted {{:n ?n}})) (?p :p/score ?n) (?n = {asked}))"),
            format!(
                "(concept :p/written :the demo.p/written :as {{:is boolean}})
                     (rule (deduce (?p :p/written {{:is true}})) (?p :p/score {asked}))"
            ),
        ] {
            notebook.submit(&line).await?;
        }
        for (form, select) in [
            ("deduce, tied", "(?p :p/tied* ?is)".to_string()),
            ("concept, tied", "(?p :p/lifted {:n ?n})".to_string()),
            ("concept, written", "(?p :p/written {:is ?is})".to_string()),
            (
                "select, tied",
                format!(
                    "(query (deduce (my:row :my/row* [?p ?n])) (?p :p/score ?n) (?n = {asked}))"
                ),
            ),
            ("select, written", format!("(?p :p/score {asked})")),
        ] {
            if holds(&mut notebook, &select).await? != expected {
                wrong.push(format!(
                    "{kind}, {stored:?}, {asked}, {form}: not {expected}"
                ));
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

/// A rule that reads a number, written into its read or tied to the variable
/// read, is two rules under two claims that read numbers differently: the
/// rule says the type it reads the number through, and answers by it.
#[dialog_common::test]
fn it_names_a_rule_with_a_written_number_by_the_type_it_is_read_through() -> Result<()> {
    let named = |kind: &str, rule: &str| -> Result<Vec<String>> {
        let text = format!(
            "(concept :p/score :the demo.p/score :as {kind}) (concept :p/found :the demo.p/found :as boolean)
             {rule}"
        );
        let checked = check(&Analyzer::new()?, &text);
        let rules: Vec<String> = checked
            .steps()
            .iter()
            .filter_map(|step| match step {
                Step::Deduce(rule) => Some(rule.this().to_string()),
                _ => None,
            })
            .collect();
        assert_eq!(rules.len(), 1, "{text}");
        Ok(rules)
    };
    for rule in [
        "(concept :p/four :the demo.p/four :as {:is boolean})
          (rule (deduce (?p :p/four {:is true})) (?p :p/score 4))",
        "(concept :p/four :the demo.p/four :as {:is boolean})
             (rule (deduce (?p :p/four {:is true})) (?p :p/score ?n) (?n = 4))",
        "(deduce {:when #{(?p :p/score 4)} :assert #{(?p :p/found* true)}})",
        "(deduce {:when #{(?p :p/score ?n) (?n = 4)} :assert #{(?p :p/found* true)}})",
    ] {
        assert_ne!(named("integer", rule)?, named("any", rule)?, "{rule}");
    }
    Ok(())
}

/// Everything `from` holds, on the branch of `into`.
async fn pull(into: &mut Notebook, from: &Notebook) -> Result<()> {
    into.branch
        .set_upstream(&from.branch)
        .perform(&into.operator)
        .await?;
    into.branch
        .pull(dialog_repository::Download::MinimalRanges)
        .perform(&into.operator)
        .await?;
    Ok(())
}

/// A rule written under a claim of `integer`, run over a stored 4.3 on the
/// replica it is written on and on one that has the rule from it and no
/// such claim, does the same on both: what the stored rule says is all
/// either has. A read says the type, by a variable and by a written number
/// alike, and finds the 4 (#1592). A write says
/// it, of a number and of a variable: a 4 leaves the 4.3, which is what an
/// integer reads as 4 (`guide/src/facts.md`), and a 5 replaces it (#1510).
#[dialog_common::test]
async fn it_runs_a_stored_rule_over_a_number_without_the_claim_it_was_written_by() -> Result<()> {
    const THEIRS: &str = "(concept :other/score :the demo.p/score :as any)
        (concept :p/found :the demo.p/found :as boolean)
        (concept :p/touch :the demo.p/touch :as {:item entity})";
    const OURS: &str = "(concept :p/score :the demo.p/score :as integer)";
    const FOUND: &str = "(?p :p/found* ?is)";
    const STORED: &str = "(?p :other/score ?n)";
    let found = vec!["(p:1 :p/found* true)"];
    let touch = |premises: &str, value: &str| {
        format!(
            "(rule (_ :p/touch! {{:item ?p}}) @name :demo.p/touched {premises}
               (assert (?p :p/score {value})))"
        )
    };
    for (rule, select, expected) in [
        (
            "(deduce {:when #{(?p :p/score ?n) (?n = 4)} :assert #{(?p :p/found* true)}})".into(),
            FOUND,
            found.clone(),
        ),
        (
            "(deduce {:when #{(?p :p/score 4)} :assert #{(?p :p/found* true)}})".into(),
            FOUND,
            found,
        ),
        (touch("", "4"), STORED, vec!["(p:1 :other/score 4.3)"]),
        (
            touch("(?p :p/score ?n)", "?n"),
            STORED,
            vec!["(p:1 :other/score 4.3)"],
        ),
        (touch("", "5"), STORED, vec!["(p:1 :other/score 5)"]),
    ] {
        let (mut ours, mut theirs) = Notebook::open_two().await?;
        for line in [THEIRS, "(assert (p:1 :other/score 4.3))", OURS, &rule] {
            ours.submit(line).await?;
        }
        pull(&mut theirs, &ours).await?;
        theirs.submit(THEIRS).await?;
        for (who, notebook) in [("ours", &mut ours), ("theirs", &mut theirs)] {
            if select == STORED {
                let before = notebook.submit(STORED).await?.0;
                assert_eq!(before, ["(p:1 :other/score 4.3)"], "{who}: {rule}");
                notebook.submit("(:p/touch! {:item p:1})").await?;
            }
            assert_eq!(notebook.submit(select).await?.0, expected, "{who}: {rule}");
        }
    }
    Ok(())
}

/// A constant under `unless` leaves out what holds it among the values of its
/// kind, whatever else stands beside it, in a select as in a stored rule.
#[dialog_common::test]
async fn it_leaves_out_what_holds_the_constant_among_its_kind() -> Result<()> {
    let mut wrong = Vec::new();
    for (first, one) in VALUES {
        for (second, other) in VALUES {
            if first == second {
                continue;
            }
            for (constant, holding) in [(first, one != other), (second, true)] {
                let mut notebook = Notebook::open().await?;
                for line in [
                    CLAIMS.to_string(),
                    format!("(assert (t:1 :c/w 0)) (assert (t:1 :c/v {first}))"),
                    format!("(assert (t:1 :c/v {second}))"),
                    format!(
                        "(rule (deduce (?t :out/rule 1)) (?t :c/w _) (unless (?t :c/v {constant})))"
                    ),
                ] {
                    notebook.submit(&line).await?;
                }
                for select in [
                    format!(
                        "(query (deduce (my:row :my/row* [?t])) (?t :c/w _) (unless (?t :c/v {constant})))"
                    ),
                    "(?t :out/rule _)".to_string(),
                ] {
                    if holds(&mut notebook, &select).await? == holding {
                        wrong.push(format!("{first} then {second}: {select}, {constant}"));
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
