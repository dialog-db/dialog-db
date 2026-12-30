//! A record a rule writes whole fits the claim it is written into (#1280):
//! the rule is refused where the claim the record was read by does not say
//! that it fits.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context, Result};

#[path = "support/session.rs"]
mod session;

use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error, Mistyped, Step};
use session::Notebook;

const CLAIMS: &str = "(concept :out/r :the xyz.out/r :as {:a text})
    (concept :out/may :the xyz.out/may :as {:a text :b (option natural)})
    (concept :in/r :the xyz.in/r :as {:b natural})
    (concept :in/same :the xyz.in/same :as {:a text})
    (concept :in/more :the xyz.in/more :as {:a text :b natural})
    (concept :in/one :the xyz.in/one :as {:a text :b natural})
    (concept :in/may :the xyz.in/may :as {:a (option text)})
    (concept :in/kind :the xyz.in/kind :as {:a natural})
    (concept :in/any :the xyz.in/any :as {:a any})
    (concept :out/both :the xyz.out/both :as {:a text :b natural})
    (concept :out/l :the xyz.out/l :as {:a [:x :y]})
    (concept :in/list :the xyz.in/list :as {:a [:x :y]})
    (concept :in/t :the xyz.in/t :as text)
    (concept :in/n :the xyz.in/n :as natural)
    (concept :do/clean :the xyz.do/clean :as {:on entity})";

/// Submit `rule` after [`CLAIMS`] and assert that it is refused as a value of
/// another type than its claim's, and that nothing of it is kept.
async fn refused(rule: &str) -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    let error = notebook.submit(rule).await.expect_err(rule);
    assert!(
        matches!(error.downcast_ref::<Error>(), Some(Error::Mistyped(_))),
        "{rule}: {error:#}"
    );
    notebook
        .submit(
            "(assert (c:1 :in/r* {:b 1})) (assert (c:1 :in/more* {:a \"x\" :b 1}))
             (assert (c:1 :in/kind* {:a 1})) (assert (c:1 :in/t \"t\"))",
        )
        .await?;
    let (rows, _) = notebook.submit("(select (?t :out/r* ?v))").await?;
    assert!(rows.is_empty(), "{rule}: {rows:?}");
    Ok(())
}

/// The rule that writes the record `premises` give whole, as `:out/r*`. An
/// `assert` of a record with a member its claim lacks is refused before, for
/// a claim that has it.
fn giving_r(premises: &str) -> String {
    format!("(deduce {{:when #{{{premises}}} :assert #{{(?t :out/r* ?v)}}}})")
}

/// A record of other members than the claim's, of fewer or of more, or with
/// a member of another type, is refused where a rule writes it whole.
#[dialog_common::test]
async fn it_refuses_a_whole_record_its_claim_does_not_describe() -> Result<()> {
    for source in ["in/r*", "in/more*", "in/may*", "in/kind*"] {
        refused(&giving_r(&format!("(?t :{source} ?v)"))).await?;
        for tie in ["(?v = ?e)", "(?e = ?v)", "(?v = ?m) (?m = ?e)"] {
            refused(&giving_r(&format!("(?t :{source} ?e) {tie}"))).await?;
        }
        // As a member of a record written out, it is no text either.
        refused(&format!(
            "(rule (deduce (?t :out/r* {{:a ?a}})) (?t :{source} ?e) (?a = ?e))"
        ))
        .await?;
        refused(&format!(
            "(induce {{:when #{{(?t :{source} ?v)}} :assert #{{(?t :out/r* ?v)}}}})"
        ))
        .await?;
    }
    Ok(())
}

/// A value that is no record is refused in a claim of one, and a record in a
/// claim of a text.
#[dialog_common::test]
async fn it_refuses_a_value_that_is_no_record() -> Result<()> {
    refused("(rule (deduce (?t :out/r* ?v)) (?t :in/t ?v))").await?;
    refused("(concept :out/t :the xyz.out/t :as text) (rule (deduce (?t :out/t* ?v)) (?t :in/same* ?v))")
        .await
}

/// A concept with no written claim says nothing of the record it gives, so
/// the record is refused whole, and taken by its members.
#[dialog_common::test]
async fn it_refuses_a_whole_record_of_a_concept_with_no_written_claim() -> Result<()> {
    for concept in [
        "(rule (deduce (?x :app.k/w {:a ?v})) (?x :in/t ?v))",
        "(rule (deduce (?x :app.k/w ?v)) (?x :in/t ?v))",
    ] {
        refused(&format!(
            "{concept} (rule (deduce (?t :out/r* ?v)) (?t :app.k/w ?v))"
        ))
        .await?;
    }
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook
        .submit(
            "(rule (deduce (?x :app.k/w {:a ?v})) (?x :in/t ?v))
             (rule (deduce (?t :out/r* {:a ?a})) (?t :app.k/w {:a ?a}))
             (assert (c:1 :in/t \"t\"))",
        )
        .await?;
    let (rows, _) = notebook.submit("(select (?t :out/r* {:a ?v}))").await?;
    assert_eq!(rows.len(), 1, "{rows:?}");
    Ok(())
}

/// The refusal of `program`, a record its claim does not take.
async fn misfit(program: &str) -> Result<Box<Mistyped>> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    let error = notebook.submit(program).await.expect_err(program);
    match error.downcast::<Error>() {
        Ok(Error::Mistyped(misfit)) => Ok(misfit),
        other => panic!("{program}: {other:?}"),
    }
}

/// What the refusal of `program` says, whose record holds a value that may be
/// missing and does not say so.
async fn unmarked(program: &str) -> Result<String> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    let error = notebook.submit(program).await.expect_err(program);
    match error.downcast::<Error>() {
        Ok(Error::WritesUnmarked(omitted)) => Ok(omitted.to_string()),
        other => panic!("{program}: {other:?}"),
    }
}

/// The parts of a message in backquotes, what it says to write.
fn quoted(message: &str) -> Vec<&str> {
    message.split('`').skip(1).step_by(2).collect()
}

/// What `:out` of `program` holds once the facts are written.
async fn concluded(program: &str, out: &str) -> Result<Vec<String>> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook
        .submit(program)
        .await
        .with_context(|| program.to_string())?;
    notebook
        .submit(
            "(assert (c:1 :in/t \"t\")) (assert (c:1 :in/n 1)) (assert (c:2 :in/t \"u\"))
             (assert (c:1 :in/more* {:a \"m\" :b 2})) (assert (c:1 :in/any* {:a :x}))
             (assert (c:1 :in/one {:a \"m\" :b 2}))
             (assert (c:2 :in/any* {:a :z})) (assert (c:1 :in/may* {:a \"o\"}))
             (assert (c:1 :in/list {:a :y}))",
        )
        .await?;
    Ok(notebook
        .submit(&format!("(select (?x :{out} ?v))"))
        .await?
        .0)
}

/// What a refusal says to write is taken, and concludes the records the
/// claim describes: the members by name wherever it says so, the claim for
/// the concept where it names one. A claim is named only where it is taken
/// with the definitions and the rule after it.
#[dialog_common::test]
async fn it_takes_what_the_refusal_says_to_write() -> Result<()> {
    let one = "(rule (deduce (?x :app.k/w {:a ?v})) (?x :in/t ?v))";
    let two = "(rule (deduce (?x :app.k/w {:a ?v})) (?x :in/t ?v))
               (rule (deduce (?x :app.k/w {:a ?v :b ?n})) (?x :in/t ?v) (?x :in/n ?n))";
    let kinds = "(rule (deduce (?x :app.k/w {:a ?v})) (?x :in/t ?v))
                 (rule (deduce (?x :app.k/w {:a :x})) (?x :in/n ?n))";
    let nested = "(rule (deduce (?x :app.k/w {:r ?v})) (?x :in/one ?v))";
    for (definitions, read, out, claimed, expected) in [
        (
            "",
            "(?x :in/more* ?v)",
            "out/r*",
            false,
            vec!["(c:1 :out/r* {:a \"m\"})"],
        ),
        (
            "",
            "(?x :in/may* ?v)",
            "out/r*",
            false,
            vec!["(c:1 :out/r* {:a \"o\"})"],
        ),
        (
            one,
            "(?x :app.k/w ?v)",
            "out/r*",
            true,
            vec!["(c:1 :out/r* {:a \"t\"})", "(c:2 :out/r* {:a \"u\"})"],
        ),
        (
            two,
            "(?x :app.k/w ?v)",
            "out/both*",
            false,
            vec!["(c:1 :out/both* {:a \"t\" :b 1})"],
        ),
        (
            two,
            "(?x :app.k/w ?v)",
            "out/may*",
            false,
            // One record a subject, elected among the definitions'.
            vec![
                "(c:1 :out/may* {:a \"t\" :b 1})",
                "(c:2 :out/may* {:a \"u\"})",
            ],
        ),
        (
            kinds,
            "(?x :app.k/w ?v)",
            "out/l*",
            false,
            vec!["(c:1 :out/l* {:a :x})"],
        ),
        (
            "(rule (deduce (?x :app.k/w ?r)) (?x :in/list ?r))",
            "(?x :app.k/w ?v)",
            "out/l*",
            true,
            vec!["(c:1 :out/l* {:a :y})"],
        ),
        (
            nested,
            "(?x :app.k/w {:r ?v})",
            "out/r*",
            false,
            vec!["(c:1 :out/r* {:a \"m\"})"],
        ),
    ] {
        let program =
            format!("{definitions} (deduce {{:when #{{{read}}} :assert #{{(?x :{out} ?v)}}}})");
        let said = misfit(&program).await?.whole.expect("a record is written");
        let ways: Vec<&str> = quoted(&said)
            .into_iter()
            .skip_while(|part| !part.starts_with('{'))
            .collect();
        let [of, as_written, more @ ..] = ways.as_slice() else {
            panic!("{program}: {said}");
        };
        let (claim, beside): (Vec<&str>, Vec<&str>) =
            more.iter().partition(|part| part.starts_with("(concept"));
        let mut by_name = concluded(
            &format!(
                "{definitions} (rule (deduce (?x :{out} {as_written})) {} {})",
                read.replace("?v", of),
                beside.join(" ")
            ),
            out,
        )
        .await?;
        let mut expected = expected;
        by_name.sort();
        expected.sort();
        assert_eq!(by_name, expected, "{said}");
        assert_eq!(!claim.is_empty(), claimed, "{said}");
        for claim in claim {
            // Read by the name the claim gives it.
            let program = program.replace(":app.k/", ":k/");
            let mut whole = concluded(&format!("{claim} {program}"), out).await?;
            whole.sort();
            assert_eq!(whole, expected, "{said}");
        }
    }
    Ok(())
}

/// The identities of the rules `checked` installs.
fn identities(checked: &dialog_notation::Checked) -> Vec<String> {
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

/// A record written whole is narrowed to the claim it is written into, as a
/// member written by its name is: of what is read as `any`, itself or a member
/// of it, the records the claim describes are written and no other, in every
/// kind of rule, through an equality and through a `coalesce` (#1576). Each is
/// the rule it is with the type written on what it reads.
#[dialog_common::test]
async fn it_narrows_a_whole_record_to_the_claim_it_is_written_into() -> Result<()> {
    const CONCEPTS: &str = "(concept :in/w :the xyz.in/w :as any)
         (concept :out/k :the xyz.out/k :as {:a keyword})
         (concept :out/every :the xyz.out/r :as any)
         (concept :out/every-l :the xyz.out/l :as any)
         (concept :out/every-k :the xyz.out/k :as any)
         (concept :out/every-may :the xyz.out/may :as any)
         (concept :do/go :the xyz.do/go :as {:on entity})";
    // Stored once the rule is there: an `induce` over facts that match it
    // already is refused, as it never ends.
    const FACTS: &str = "(assert (c:1 :in/t \"here\"))
         (assert (c:1 :in/any* {:a 1})) (assert (c:1 :in/any* {:a \"t\"}))
         (assert (c:1 :in/any* {:a :x})) (assert (c:1 :in/any* {:a :zz}))
         (assert (c:1 :in/w* 5)) (assert (c:1 :in/w* {:b 1})) (assert (c:1 :in/w* {:a 7}))
         (assert (c:1 :in/w* {:a \"t\"})) (assert (c:1 :in/w* {:a :x})) (assert (c:1 :in/w* {:a :zz}))";
    let text = ["{:a \"t\"}"];
    let mut wrong = Vec::new();
    for (out, all, takes, expected) in [
        ("out/r*", "out/every*", "{:a text}", &text[..]),
        ("out/l*", "out/every-l*", "{:a [:x :y]}", &["{:a :x}"]),
        (
            "out/k*",
            "out/every-k*",
            "{:a keyword}",
            &["{:a :x}", "{:a :zz}"],
        ),
        (
            "out/may*",
            "out/every-may*",
            "{:a text :b (option natural)}",
            &text[..],
        ),
    ] {
        for (read, typed) in [
            ("(?x :in/any* ?v)", "(?x :in/any* (TYPE ?v))"),
            ("(?x :in/w* ?v)", "(?x :in/w* (TYPE ?v))"),
            (
                "(?x :in/w* ?w) (?v = ?w)",
                "(?x :in/w* (TYPE ?w)) (?v = ?w)",
            ),
            (
                "(?x :in/w* ?w) (?w = ?u) (?u = ?v)",
                "(?x :in/w* (TYPE ?w)) (?w = ?u) (?u = ?v)",
            ),
            ("(?x :in/any* {:a ?q}) (?v = {:a ?q})", ""),
            (
                "(?x :in/t _) (?x :in/w* (option ?u)) (?f = FALLBACK) ({:source ?u :fallback ?f} coalesce ?v)",
                "(?x :in/t _) (?x :in/w* (option (TYPE ?u))) (?f = FALLBACK) ({:source ?u :fallback ?f} coalesce ?v)",
            ),
        ] {
            let read = read.replace("FALLBACK", expected[0]);
            for (kind, rule) in [
                ("deduce", "(rule (deduce (?x :OUT ?v)) READ)"),
                (
                    "induce",
                    "(induce {:when #{READ} :assert #{(?x :OUT ?v)}} @name :app.n/i)",
                ),
                (
                    "effect",
                    "(rule (_ :do/go! {:on ?x}) READ (assert (?x :OUT ?v)) @name :app.n/e)",
                ),
            ] {
                let written = |read: &str| rule.replace("OUT", out).replace("READ", read);
                let rule = written(&read);
                let mut notebook = Notebook::open().await?;
                notebook.submit(CLAIMS).await?;
                notebook.submit(CONCEPTS).await?;
                let checked = notebook.check(&rule);
                let refused: Vec<String> = checked
                    .refusals()
                    .map(|said| said.message.clone())
                    .collect();
                if !refused.is_empty() {
                    wrong.push(format!("{rule}: refused: {refused:?}"));
                    continue;
                }
                if !typed.is_empty() {
                    // A member no read has is not typed on it.
                    let takes = match read.contains(":in/any*") {
                        true => takes.replace(" :b (option natural)", ""),
                        false => takes.to_string(),
                    };
                    let typed = typed
                        .replace("TYPE", &takes)
                        .replace("FALLBACK", expected[0]);
                    let one = notebook.check(&written(&typed));
                    assert_eq!(one.refusals().count(), 0, "{typed}");
                    if identities(&one) != identities(&checked) {
                        wrong.push(format!("{rule}: another rule than {typed}"));
                    }
                }
                notebook.submit(&rule).await.with_context(|| rule.clone())?;
                notebook.submit(FACTS).await?;
                if kind != "deduce" {
                    notebook.submit("(assert (d:1 :do/go! {:on c:1}))").await?;
                }
                let (rows, _) = notebook.submit(&format!("(select (?x :{all} ?v))")).await?;
                let expected: Vec<String> = expected
                    .iter()
                    .map(|value| format!("(c:1 :{all} {value})"))
                    .collect();
                if rows != expected {
                    wrong.push(format!("{rule}: {rows:?}"));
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
    // A fallback is not narrowed where it is read: that would leave out the
    // rows whose source is there.
    let fallback = "(concept :in/w :the xyz.in/w :as any)
        (rule (deduce (?x :out/r* ?v))
          (?x :in/w* ?f) (?x :in/same* (option ?u)) ({:source ?u :fallback ?f} coalesce ?v))";
    assert!(misfit(fallback).await?.given.is_some());
    // What is retracted is read through the concept it is retracted from.
    let retracted = "(concept :in/w :the xyz.in/w :as any)
        (induce {:when #{(?x :in/w* ?v)} :retract #{(?x :out/r* ?v)}} @name :app.n/r)";
    assert!(misfit(retracted).await?.whole.is_some());
    Ok(())
}

/// Two writes of one value ask of its read together, so the rule is one rule,
/// or one refusal, in either order; and what no record is of both is refused.
#[dialog_common::test]
fn it_narrows_a_record_written_twice_alike_in_either_order() -> Result<()> {
    let base = format!(
        "{CLAIMS} (concept :in/w :the xyz.in/w :as any)
         (concept :out/s :the xyz.out/s :as {{:a text}})
         (concept :out/e :the xyz.out/e :as {{:a any}})"
    );
    for (one, other, taken) in [
        ("out/r*", "out/s*", true),
        ("out/r*", "out/e*", true),
        ("out/r*", "out/may*", false),
        ("out/r*", "out/l*", false),
    ] {
        let mut found = Vec::new();
        for (first, second) in [(one, other), (other, one)] {
            let text = format!(
                "{base} (induce {{:when #{{(?x :in/w* ?v)}}
                                  :assert #{{(?x :{first} ?v) (?x :{second} ?v)}}}} @name :app.n/two)"
            );
            let checked = check(&Analyzer::new()?, &text);
            let mut said: Vec<String> = checked
                .refusals()
                .map(|told| match &told.refusal {
                    Some(Error::Mistyped(misfit)) => misfit.whole.clone().unwrap_or_default(),
                    other => panic!("{text}: {other:?}"),
                })
                .collect();
            assert_eq!(said.is_empty(), taken, "{text}: {said:?}");
            said.sort();
            found.push((identities(&checked), said));
        }
        assert_eq!(found[0], found[1], "{one} and {other}");
    }
    // One value that two members of a record give, whichever is written first.
    let mut found = Vec::new();
    for record in ["{:m ?q :n ?q}", "{:n ?q :m ?q}"] {
        let text = format!(
            "{base} (concept :out/two :the xyz.out/two :as {{:m natural :n integer}})
             (rule (deduce (?x :out/two* ?v)) (?x :in/any* {{:a ?q}}) (?v = {record}))"
        );
        let checked = check(&Analyzer::new()?, &text);
        assert_eq!(checked.refusals().count(), 0, "{text}");
        found.push(identities(&checked));
    }
    assert_eq!(found[0], found[1]);
    Ok(())
}

/// A member the claim requires is refused where the record may lack it, as
/// its variable is read under `option` alone, however the record is written,
/// with one message. Each of the two ways out it names is taken.
#[dialog_common::test]
async fn it_refuses_a_required_member_that_may_be_missing() -> Result<()> {
    let read = "(?x :in/t ?a) (?x :in/n (option ?b))";
    let mut said = std::collections::BTreeSet::new();
    for program in [
        format!("(rule (deduce (?x :out/both* {{:a ?a :b (option ?b)}})) {read})"),
        format!("(rule (deduce (?x :out/both* ?v)) {read} (?v = {{:a ?a :b (option ?b)}}))"),
        format!("(rule (deduce (?x :out/both* ?v)) ({{:a ?a :b (option ?b)}} = ?v) {read})"),
        format!("(induce {{:when #{{{read}}} :assert #{{(?x :out/both* {{:a ?a :b (option ?b)}})}}}})"),
        "(rule (deduce (?x :out/both* {:a ?a :b (option ?b)})) (?x :in/t ?a) (?x :in/n (option ?c)) (?b = ?c))"
            .to_string(),
    ] {
        // The member as one that always has a value, which `out/both` needs.
        let plain = program.replace(":b (option ?b)", ":b ?b");
        // Written whole as `?v`, the claim refuses it before the mark is asked.
        if plain.contains("?v") {
            let whole = misfit(&plain).await?.whole.expect("a record is written");
            assert!(quoted(&whole).contains(&"(natural ?b)"), "{whole}");
        } else {
            let unmarked = unmarked(&plain).await?;
            assert_eq!(
                quoted(&unmarked)[1..],
                ["(natural ?b)", "(option natural)", ":b (option ?b)"],
                "{unmarked}"
            );
        }
        // An effect's member marked so is refused as it is written.
        if program.starts_with("(induce") {
            let mut notebook = Notebook::open().await?;
            notebook.submit(CLAIMS).await?;
            let error = notebook.submit(&program).await.expect_err(&program);
            assert!(
                matches!(
                    error.downcast_ref::<Error>(),
                    Some(Error::WritesOptional(member, ..)) if member == ":b (option ?b)"
                ),
                "{error:#}"
            );
        } else {
            let whole = misfit(&program).await?.whole.expect("a record is written");
            for remedy in [":b (option natural)", "(natural ?b)"] {
                assert!(quoted(&whole).contains(&remedy), "{whole}");
            }
            said.insert(whole);
        }
        // The claim typed so, the premise beside it, and the read without
        // `option`, which the claim read lets.
        let taken = program.replace("out/both*", "out/may*");
        assert_eq!(concluded(&taken, "out/may*").await?.len(), 2, "{taken}");
        let premise = "(natural ?b)";
        let taken = plain.replace("(?x :in/t ?a)", &format!("(?x :in/t ?a) {premise}"));
        assert_eq!(
            concluded(&taken, "out/both*").await?,
            ["(c:1 :out/both* {:a \"t\" :b 1})"],
            "{taken}"
        );
        let taken = program
            .replace("(option ?b)", "?b")
            .replace("(option ?c)", "?c");
        assert_eq!(
            concluded(&taken, "out/both*").await?,
            ["(c:1 :out/both* {:a \"t\" :b 1})"],
            "{taken}"
        );
    }
    assert_eq!(said.len(), 1, "{said:?}");
    // Read again without `option`, or compared, it is there.
    for beside in ["(?x :in/n ?b)", "(?b > 0)", "(?b = 1)"] {
        let taken = format!("(rule (deduce (?x :out/both* {{:a ?a :b ?b}})) {read} {beside})");
        assert_eq!(
            concluded(&taken, "out/both*").await?,
            ["(c:1 :out/both* {:a \"t\" :b 1})"],
            "{taken}"
        );
    }
    Ok(())
}

/// What a pattern leaves of a record, `... ?v`, is a record of the members
/// it does not name, and is judged as one.
#[dialog_common::test]
async fn it_judges_the_rest_of_a_pattern() -> Result<()> {
    for rest in [
        "(?t :in/more* {:a ?a ... ?v})",
        "(?t :in/more* {:a ?a ... ?w}) (?v = ?w)",
        "(?t :in/more* {... ?v})",
    ] {
        refused(&giving_r(rest)).await?;
    }
    assert_eq!(
        concluded(
            "(rule (deduce (?t :out/r* ?v)) (?t :in/more* {:b ?b ... ?v}))",
            "out/r*"
        )
        .await?,
        ["(c:1 :out/r* {:a \"m\"})"]
    );
    Ok(())
}

/// What a `coalesce` gives is its source or its fallback, so a record given by
/// one is written whole only where both fit, or where another premise reads
/// the result as one that does; and so is a member of a record written out.
#[dialog_common::test]
async fn it_judges_both_values_a_coalesce_gives() -> Result<()> {
    let record = "(rule (deduce (?t :out/r* ?v)) (?t :in/may* (option ?u)) (?t :in/any* ?f)
                    (?t :in/more* {:b ?b ... ?s})";
    for fallback in ["\"none\"", "?f", "?s"] {
        // The source may lack the member, whatever the fallback is.
        refused(&format!(
            "{record} ({{:source ?u :fallback {fallback}}} coalesce ?v))"
        ))
        .await?;
    }
    let same = "(rule (deduce (?t :out/r* ?v)) (?t :in/same* (option ?u)) (?t :in/more* ?m)";
    for rest in [
        "({:source ?u :fallback \"none\"} coalesce ?v)",
        "({:source ?u :fallback ?m} coalesce ?v)",
        "({:source ?u :fallback ?m} coalesce ?w) (?v = ?w)",
        "({:source ?u :fallback ?m} coalesce ?w) ({:source ?w :fallback ?u} coalesce ?v)",
    ] {
        refused(&format!("{same} {rest})")).await?;
    }
    for (rest, expected) in [
        (
            "(?t :in/more* {:b ?b ... ?s}) ({:source ?u :fallback ?s} coalesce ?v)",
            "(c:1 :out/r* {:a \"m\"})",
        ),
        (
            "(?t :in/more* {:b ?b ... ?s}) (?t :in/more* {:b ?b ... ?v})
             ({:source ?s :fallback ?m} coalesce ?v)",
            "(c:1 :out/r* {:a \"m\"})",
        ),
    ] {
        assert_eq!(
            concluded(&format!("{same} {rest})"), "out/r*").await?,
            [expected],
            "{rest}"
        );
    }
    let listed = |fallback: &str| {
        format!(
            "(rule (deduce (?t :out/l* ?w)) (?t :in/any* {{:a (option ([:x :y] ?u))}})
               ({{:source ?u :fallback {fallback}}} coalesce ?a) (?w = {{:a ?a}}))"
        )
    };
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    let error = notebook
        .submit(&listed(":huge"))
        .await
        .expect_err("`:huge`");
    assert!(
        matches!(error.downcast_ref::<Error>(), Some(Error::Unlisted(said)) if said.bound == ":huge"),
        "{error:#}"
    );
    assert!(
        concluded(&listed(":y"), "out/l*")
            .await?
            .contains(&"(c:1 :out/l* {:a :x})".to_string())
    );
    // The source of one may be missing still.
    let whole = misfit(
        "(rule (deduce (?t :out/both* {:a ?a :b (option ?b)})) (?t :in/t ?a) (?t :in/n (option ?b))
           ({:source ?b :fallback 0} coalesce ?c))",
    )
    .await?
    .whole
    .expect("a record");
    assert!(whole.contains("?b, which may be missing"), "{whole}");
    Ok(())
}

/// A retraction of a record its claim does not describe is refused, and says
/// so: the record is read through the claim it is retracted from. One stored
/// before that does not fit is no record of that claim, and is read and taken
/// back through a concept of `any`.
#[dialog_common::test]
async fn it_takes_back_a_record_through_the_claim_it_is_retracted_from() -> Result<()> {
    let retract = |read: &str| {
        format!(
            "(induce {{:when #{{(_ :do/clean! {{:on ?t}}) {read}}}
                       :retract #{{(?t :out/r* ?v)}}}})"
        )
    };
    let whole = misfit(&retract("(?t :in/r* ?v)"))
        .await?
        .whole
        .expect("a record is retracted");
    assert!(whole.starts_with("retracts ?v whole"), "{whole}");
    let way = *quoted(&whole).last().expect("the way to retract it");
    assert_eq!(way, "(?t :out/r* ?v)");
    for rule in [
        retract(way),
        format!("(rule (_ :do/clean! {{:on ?t}}) @name :app.out/clean {way} (retract {way}))"),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        // What a rule stored before the check, and a peer, may have left.
        notebook
            .submit(
                "(concept :raw/r :the xyz.out/r :as any)
                 (assert (c:1 :raw/r* {:b 1})) (assert (c:1 :out/r* {:a \"x\"}))",
            )
            .await?;
        notebook.submit(&rule).await?;
        let stored = notebook.submit("(select (?t :raw/r* ?v))").await?.0;
        assert_eq!(stored.len(), 2, "{stored:?}");
        notebook
            .submit("(assert (d:1 :do/clean! {:on c:1}))")
            .await?;
        let left = notebook.submit("(select (?t :raw/r* ?v))").await?.0;
        assert_eq!(left, ["(c:1 :raw/r* {:b 1})"], "{rule}");
        notebook
            .submit(
                &rule
                    .replace(":out/r*", ":raw/r*")
                    .replace("app.out/clean", "app.raw/clean"),
            )
            .await?;
        notebook
            .submit("(assert (d:2 :do/clean! {:on c:1}))")
            .await?;
        let left = notebook.submit("(select (?t :raw/r* ?v))").await?.0;
        assert_eq!(left, Vec::<String>::new(), "{rule}");
    }
    Ok(())
}

/// The type of one member: absent, or of a word and whether it is optional.
type Written = Option<(&'static str, bool)>;

/// Whether a member's value, one of `t`, `x`, `y` and `z` (a text and three
/// keywords) or a number, is of the type `word`.
fn is(value: &str, word: &str) -> bool {
    match word {
        "text" => value == "t",
        "natural" => value == "1",
        "[:x]" => value == "x",
        "[:x :y]" => matches!(value, "x" | "y"),
        _ => true,
    }
}

/// Whether every record that each of `sources` describes is one `target`
/// does, by looking at each record there is: the oracle the check is held
/// against. A member read as `any` alone goes into `any` alone.
/// `None` where there is no such record, and the rule concludes nothing, or
/// where no value is of both types two claims give a member: the check may
/// refuse either.
fn fits(sources: &[[Written; 2]], target: &[Written; 2]) -> Option<bool> {
    const VALUES: [[Option<&str>; 5]; 2] = [
        [None, Some("t"), Some("x"), Some("y"), Some("z")],
        [None, Some("1"), None, None, None],
    ];
    let of = |value: Option<&str>, kind: &Written| match (value, kind) {
        (None, None) => true,
        (None, Some((_, optional))) => *optional,
        (Some(_), None) => false,
        (Some(value), Some((word, _))) => is(value, word),
    };
    let shared = |at: usize| {
        let named = sources.iter().all(|kinds| kinds[at].is_some());
        !named
            || VALUES[at]
                .into_iter()
                .flatten()
                .any(|value| sources.iter().all(|kinds| of(Some(value), &kinds[at])))
    };
    if !(0..2).all(shared) {
        return None;
    }
    // Whether a record there can be has each member, and whether one has it as
    // the claim does: a member never so is refused, whatever is narrowed.
    let (mut held, mut fitting) = ([false; 2], [false; 2]);
    let mut any = false;
    for a in VALUES[0] {
        for b in VALUES[1] {
            let record = [a, b];
            let read = |kinds: &[Written; 2]| (0..2).all(|at| of(record[at], &kinds[at]));
            if !sources.iter().all(read) {
                continue;
            }
            any = true;
            for at in 0..2 {
                held[at] |= record[at].is_some();
                fitting[at] |= record[at].is_some() && of(record[at], &target[at]);
            }
            for at in 0..2 {
                // One read as any is narrowed to what the claim takes.
                let open = |kinds: &[Written; 2]| matches!(kinds[at], Some(("any", _)));
                let narrowed =
                    record[at].is_some() && target[at].is_some() && sources.iter().any(open);
                let taken = narrowed || of(record[at], &target[at]);
                if !taken {
                    return Some(false);
                }
            }
        }
    }
    any.then(|| (0..2).all(|at| fitting[at] || !held[at]))
}

/// Every record of two members, each of six types, optional or not, read
/// through one claim or two, into every such claim: the rule is taken exactly
/// where each record there can be is one the claim describes.
#[dialog_common::test]
fn it_takes_a_whole_record_exactly_where_every_one_fits() -> Result<()> {
    let a: [Written; 9] = [
        None,
        Some(("text", false)),
        Some(("text", true)),
        Some(("[:x]", false)),
        Some(("[:x :y]", false)),
        Some(("[:x :y]", true)),
        Some(("any", false)),
        Some(("any", true)),
        Some(("[:x]", true)),
    ];
    let b: [Written; 3] = [None, Some(("natural", false)), Some(("natural", true))];
    let records: Vec<[Written; 2]> = a
        .iter()
        .flat_map(|a| b.iter().map(move |b| [*a, *b]))
        .filter(|members| members.iter().any(Option::is_some))
        .collect();
    let form = |members: &[Written; 2]| {
        let members: Vec<String> = members
            .iter()
            .zip(["a", "b"])
            .filter_map(|(member, name)| {
                let (word, optional) = (*member)?;
                Some(match optional {
                    true => format!(":{name} (option {word})"),
                    false => format!(":{name} {word}"),
                })
            })
            .collect();
        format!("{{{}}}", members.join(" "))
    };
    let judged = |sources: &[[Written; 2]], target: &[Written; 2]| -> Result<()> {
        let mut text = format!("(concept :out/z :the xyz.out/z :as {})", form(target));
        let mut premises = String::new();
        for (at, source) in sources.iter().enumerate() {
            text += &format!(
                " (concept :in/z{at} :the xyz.in/z{at} :as {})",
                form(source)
            );
            premises += &format!(" (?t :in/z{at}* ?v)");
        }
        text += &format!(" (deduce {{:when #{{{premises}}} :assert #{{(?t :out/z* ?v)}}}})");
        let checked = check(&Analyzer::new()?, &text);
        let refusals: Vec<_> = checked.refusals().map(|told| &told.refusal).collect();
        match fits(sources, target) {
            Some(true) => assert!(refusals.is_empty(), "{text}: {refusals:?}"),
            None => {}
            Some(false) => assert!(
                matches!(refusals[..], [Some(Error::Mistyped(_))]),
                "{text}: {refusals:?}"
            ),
        }
        Ok(())
    };
    for target in &records {
        for source in &records {
            judged(&[*source], target)?;
        }
    }
    // Every third pair, in both orders, into every fourth claim.
    for (at, one) in records.iter().enumerate() {
        for (beside, other) in records.iter().enumerate().skip(at + 1) {
            if (at + beside) % 3 != 0 {
                continue;
            }
            for target in records.iter().skip((at + beside) % 4).step_by(4) {
                judged(&[*one, *other], target)?;
                judged(&[*other, *one], target)?;
            }
        }
    }
    Ok(())
}

/// A record every value of which the claim takes is written whole: of the same
/// members, and with a required one the claim makes optional.
#[dialog_common::test]
async fn it_takes_a_whole_record_its_claim_describes() -> Result<()> {
    for (into, source, record) in [
        ("out/r*", "in/same*", "{:a \"x\"}"),
        ("out/may*", "in/same*", "{:a \"x\"}"),
        ("out/may*", "in/more*", "{:a \"x\" :b 1}"),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        notebook
            .submit(&format!(
                "(rule (deduce (?t :{into} ?v)) (?t :{source} ?v)) (assert (c:1 :{source} {record}))"
            ))
            .await?;
        let (rows, _) = notebook
            .submit(&format!("(select (?t :{into} ?v))"))
            .await?;
        assert_eq!(rows.len(), 1, "{source} into {into}: {rows:?}");
    }
    Ok(())
}

/// A relation with no written claim takes whatever its definitions conclude:
/// a value that is no record, a record whole, and one of other members than
/// another definition of it has.
#[dialog_common::test]
async fn it_judges_no_write_into_a_relation_claimed_as_any() -> Result<()> {
    for (definitions, expected) in [
        ("(rule (deduce (?x :k/w* ?v)) (?x :in/t ?v))", 1),
        ("(rule (deduce (?x :k/w* ?v)) (?x :in/r* ?v))", 1),
        (
            "(rule (deduce (?x :k/w* {:a ?v})) (?x :in/t ?v)) (rule (deduce (?x :k/w* ?v)) (?x :in/r* ?v))",
            2,
        ),
        (
            "(rule (deduce (?x :k/w* ?v)) (?x :in/r* ?v)) (rule (deduce (?x :k/w* {:a ?v})) (?x :in/t ?v))",
            2,
        ),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        notebook
            .submit("(concept :k/w :the xyz.k/w :as any)")
            .await?;
        notebook.submit(definitions).await?;
        notebook
            .submit("(assert (c:1 :in/t \"t\")) (assert (c:1 :in/r* {:b 1}))")
            .await?;
        let (rows, _) = notebook.submit("(select (?t :k/w* ?v))").await?;
        assert_eq!(rows.len(), expected, "{definitions}: {rows:?}");
    }
    Ok(())
}

/// A rule that writes a record whole and is taken compiles to the rule it
/// was, so one a replica holds is the one its document writes again. The
/// read of the record says the type of its claim (#1891), which moved each of
/// these once.
#[dialog_common::test]
fn it_keeps_the_identity_of_a_rule_it_takes() -> Result<()> {
    let mut moved = Vec::new();
    for (rule, expected) in [
        (
            "(rule (deduce (?t :out/r* ?v)) (?t :in/same* ?v :in _))",
            "rule:CWRVnaecE7YpCoGpUa6uoxT1TVcFP69CGdqq5bEf6vNP",
        ),
        (
            "(rule (deduce (?t :out/may* ?v)) (?t :in/more* ?v :in _))",
            "rule:8jbC6d8GvgwR5S2tQufGXFHEMD2Bng5856Q6rGVSp7Yy",
        ),
        (
            "(induce {:when #{(?t :in/same* ?v)} :assert #{(?t :out/r* ?v)}})",
            "rule:GJyF5uzyXn1xgvJ55KxAp9wf65UmBxYouD91JxLPwmMu",
        ),
    ] {
        let checked = check(&Analyzer::new()?, &format!("{CLAIMS} {rule}"));
        assert_eq!(checked.refusals().count(), 0, "{rule}");
        let found: Vec<String> = checked
            .steps()
            .iter()
            .filter_map(|step| match step {
                Step::Deduce(rule) => Some(rule.this().to_string()),
                Step::Induce(rule) => Some(rule.this().to_string()),
                _ => None,
            })
            .collect();
        if found != [expected] {
            moved.push(format!("{rule}: {found:?}"));
        }
    }
    assert!(moved.is_empty(), "{moved:#?}");
    Ok(())
}
