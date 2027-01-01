//! What a `coalesce` gives is its source or its fallback, so each is held
//! to the claim the result is written into, as any value written there is
//! (#1316).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Result, anyhow};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error};

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "(concept :c/r :the xyz.c/r :as {:m (option #[:done :todo]) :n any})
    (concept :c/one :the xyz.c/one :as #[:done :todo])
    (concept :c/some :the xyz.c/some :as #[:done])
    (concept :c/wide :the xyz.c/wide :as #[:done :todo :huge])
    (concept :c/keyword :the xyz.c/keyword :as keyword)
    (concept :c/any :the xyz.c/any :as any)
    (concept :c/text :the xyz.c/text :as text)
    (concept :c/n :the xyz.c/n :as natural)
    (concept :out/v :the xyz.out/v :as #[:done :todo])
    (concept :out/record :the xyz.out/record :as {:state #[:done :todo] :n any})
    (concept :out/keyed :the xyz.out.keyed :as {text #[:done :todo]})
    (concept :out/n :the xyz.out/n :as natural)
    (concept :out/any :the xyz.out/any :as any)
    (concept :k/any :the demo.k/any :as any)
    (rule (deduce (?x :k/any ?v)) (?x :c/any ?v))";

/// The error `text` is refused with beside [`CLAIMS`].
fn refused(text: &str) -> Result<Option<Error>> {
    let mut analyzer = Analyzer::new()?;
    let claims = check(&analyzer, CLAIMS);
    if let Some(refused) = claims.refusals().next() {
        return Err(anyhow!("{}", refused.message));
    }
    analyzer.applied(&claims);
    let checked = check(&analyzer, text);
    Ok(checked
        .refusals()
        .next()
        .and_then(|refused| refused.refusal.clone()))
}

/// Where a rule writes `?v` into the listing.
const LISTED: [&str; 3] = [
    "(?t :out/v* ?v)",
    "(?t :out/record* {:state ?v :n 1})",
    "(?t :out/keyed* {:a ?v})",
];

/// A fallback, or a source, that may be a case the claim does not list is
/// refused, wherever the listing stands, in every order of the premises, and
/// the refusal names it and the cases.
#[dialog_common::test]
fn it_refuses_what_a_coalesce_may_give_that_is_not_listed() -> Result<()> {
    let source = "(?t :c/r {:m (option ?u) :n ?n})";
    for (premises, named) in [
        (
            vec![source, "({:source ?u :fallback :huge} coalesce ?v)"],
            ":huge",
        ),
        (
            vec![
                source,
                "({:source ?u :fallback :huge} coalesce ?w)",
                "(?v = ?w)",
            ],
            ":huge",
        ),
        (
            vec![
                source,
                "({:source ?u :fallback :huge} coalesce ?w)",
                "({:source ?w :fallback :done} coalesce ?v)",
            ],
            ":huge",
        ),
        (
            vec![
                source,
                "(?f = :huge)",
                "({:source ?u :fallback ?f} coalesce ?v)",
            ],
            ":huge",
        ),
        (
            vec![
                source,
                "(?t :c/keyword ?f)",
                "({:source ?u :fallback ?f} coalesce ?v)",
            ],
            "keyword",
        ),
        (
            vec![
                source,
                "(?t :c/wide ?f)",
                "({:source ?u :fallback ?f} coalesce ?v)",
            ],
            "#[:done :todo :huge]",
        ),
        (
            vec![
                "(?t :c/any ?u)",
                "({:source ?u :fallback :done} coalesce ?v)",
            ],
            "any",
        ),
        (
            vec![
                "(?t :k/any ?u)",
                "({:source ?u :fallback :done} coalesce ?v)",
            ],
            "any",
        ),
    ] {
        for write in LISTED {
            let mut turned = premises.clone();
            turned.reverse();
            for premises in [&premises, &turned] {
                let text = format!("(rule (deduce {write}) {})", premises.join(" "));
                let error = refused(&text)?;
                assert!(
                    matches!(&error, Some(Error::Unlisted(unlisted))
                        if unlisted.bound == named && unlisted.listing == "#[:done :todo]"),
                    "{text}: {error:?}"
                );
                let said = error.map(|error| error.to_string()).unwrap_or_default();
                assert!(
                    said.contains(named) && said.contains("#[:done :todo]"),
                    "{said}"
                );
            }
        }
    }
    Ok(())
}

/// A fallback of a type the claim does not hold is refused, as a value of
/// that type written there is.
#[dialog_common::test]
fn it_refuses_a_fallback_of_another_type() -> Result<()> {
    for (write, source) in [
        ("(?t :out/n* ?v)", "(?t :c/n ?u)"),
        ("(?t :out/n* ?v)", "(?t :c/any ?u)"),
    ] {
        for (premise, fallback, bound) in [
            ("", "\"none\"", "text"),
            ("", ":none", "keyword"),
            ("(?t :c/text ?f)", "?f", "text"),
        ] {
            let text = format!(
                "(rule (deduce {write}) {source} {premise} \
                 ({{:source ?u :fallback {fallback}}} coalesce ?v))"
            );
            let error = refused(&text)?;
            assert!(
                matches!(&error, Some(Error::Mistyped(mistyped))
                    if mistyped.declared == "natural" && mistyped.bound == bound),
                "{text}: {error:?}"
            );
        }
    }
    Ok(())
}

/// A count gives 0 where nothing is counted, by a fallback no author wrote: a
/// count written where a case or a text is held is refused as a natural.
#[dialog_common::test]
fn it_says_a_count_is_a_natural_and_no_fallback() -> Result<()> {
    let premises = "(?t :c/text _) (?t :out/any* ?each) (?v = (count ?each))";
    let error = refused(&format!("(rule (deduce (?t :out/v* ?v)) {premises})"))?;
    assert!(
        matches!(&error, Some(Error::Mistyped(mistyped))
            if mistyped.bound == "natural" && mistyped.declared.starts_with("#[")),
        "{error:?}"
    );
    let claim = "(concept :out/text :the xyz.out/text :as text)";
    let error = refused(&format!(
        "{claim} (rule (deduce (?t :out/text* ?v)) {premises})"
    ))?;
    assert!(
        matches!(&error, Some(Error::Mistyped(mistyped)) if mistyped.bound == "natural"),
        "{error:?}"
    );
    assert!(refused(&format!("(rule (deduce (?t :out/n* ?v)) {premises})"))?.is_none());
    // A count another premise reads is held to it too, and one in the head.
    for rule in [
        format!("(rule (deduce (?t :out/text* ?v)) {premises} (?v > 1))"),
        "(rule (deduce (?t :out/text* (count ?each))) (?t :c/text _) (?t :out/any* ?each))".into(),
    ] {
        let error = refused(&format!("{claim} {rule}"))?;
        assert!(
            matches!(&error, Some(Error::Mistyped(mistyped)) if mistyped.bound == "natural"),
            "{rule}: {error:?}"
        );
    }
    Ok(())
}

/// A set is no value of a concept that takes one of its members.
#[dialog_common::test]
fn it_refuses_a_set_where_a_concept_takes_a_member() -> Result<()> {
    let premises = "(?t :c/text _) (?t :out/any* ?each)";
    for (kind, takes) in [("integer", false), ("text", false), ("any", true)] {
        let claim = format!("(concept :out/kept :the xyz.out/kept :as {kind})");
        for rule in [
            format!("(rule (deduce (?t :out/kept (distinct ?each))) {premises})"),
            format!("(rule (deduce (?t :out/kept ?s)) {premises} (?s = (distinct ?each)))"),
        ] {
            let error = refused(&format!("{claim} {rule}"))?;
            match takes {
                true => assert!(error.is_none(), "{rule}: {error:?}"),
                false => assert!(
                    matches!(&error, Some(Error::Mistyped(mistyped)) if mistyped.declared == kind),
                    "{kind}, {rule}: {error:?}"
                ),
            }
        }
    }
    Ok(())
}

/// An `induce` and an effect that write or retract, and a handler that sends,
/// are held to it alike.
#[dialog_common::test]
fn it_refuses_an_unlisted_fallback_a_rule_writes_or_a_page_sends() -> Result<()> {
    let premises = "(?t :c/r {:m (option ?u) :n ?n}) ({:source ?u :fallback :huge} coalesce ?v)";
    let command = "(concept :c/set :the xyz.c/set :as {:to #[:done :todo]})
                   (concept :c/page :the xyz.c/page :as {:html any})";
    for text in [
        format!("(induce {{:when #{{{premises}}} :assert #{{(?t :out/v* ?v)}}}})"),
        format!("(induce {{:when #{{{premises}}} :assert #{{(?t :out/keyed* {{:a ?v}})}}}})"),
        format!("(induce {{:when #{{{premises}}} :retract #{{(?t :out/v* ?v)}}}})"),
        format!("(rule (?t :c/text! ?x) @name :app/e {premises} (assert (?t :out/v* ?v)))"),
        format!("(rule (?t :c/text! ?x) @name :app/e {premises} (retract (?t :out/v* ?v)))"),
        format!(
            "{command} (view/html (?t :c/page [:button {{:onclick (:c/set! {{:to ?v}})}} \"set\"]) \
             {premises})"
        ),
    ] {
        let error = refused(&text)?;
        assert!(
            matches!(&error, Some(Error::Unlisted(unlisted)) if unlisted.bound == ":huge"),
            "{text}: {error:?}"
        );
    }
    Ok(())
}

/// What a coalesce gives is taken where each of the two is a listed case,
/// where another premise reads the result as one, and where the claim takes
/// any value.
#[dialog_common::test]
fn it_takes_what_a_coalesce_gives_that_is_listed() -> Result<()> {
    for premises in [
        "(?t :c/r {:m (option ?u) :n ?n}) ({:source ?u :fallback :todo} coalesce ?v)",
        "(?t :c/some ?f) (?t :c/r {:m (option ?u) :n ?n}) ({:source ?u :fallback ?f} coalesce ?v)",
        "(?t :c/any (#[:done] ?u)) ({:source ?u :fallback :todo} coalesce ?v)",
        "(?t :c/text _) (?t :c/any (option (#[:done] ?u))) ({:source ?u :fallback :todo} coalesce ?v)",
        "(?t :c/one ?v) (?t :c/r {:m (option ?u) :n ?n}) \
         ({:source ?u :fallback :huge} coalesce ?v)",
    ] {
        for write in LISTED {
            let text = format!("(rule (deduce {write}) {premises})");
            let error = refused(&text)?;
            assert!(error.is_none(), "{text}: {error:?}");
        }
    }
    let premises = "(?t :c/r {:m (option ?u) :n ?n}) ({:source ?u :fallback :huge} coalesce ?v)";
    assert!(refused(&format!("(rule (deduce (?t :out/any* ?v)) {premises})"))?.is_none());
    Ok(())
}

/// A rule whose fallback is listed answers it where the source is missing.
#[dialog_common::test]
async fn it_answers_a_listed_fallback() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook
        .submit(
            "(assert (t:1 :c/r {:n 1})) (assert (t:2 :c/r {:m :done :n 1}))
             (rule (deduce (?t :out/v* ?v)) (?t :c/r {:m (option ?u) :n ?n})
               ({:source ?u :fallback :todo} coalesce ?v))",
        )
        .await?;
    let mut answers = notebook.submit("(select (?t :out/v* ?v))").await?.0;
    answers.sort();
    assert_eq!(answers, ["(t:1 :out/v* :todo)", "(t:2 :out/v* :done)"]);
    Ok(())
}

const RECORDS: &str = "(concept :c/z :the xyz.c/z :as natural)
    (concept :rec/a :the xyz.rec/a :as {:a text})
    (concept :rec/any :the xyz.rec/any :as {:a any})
    (concept :rec/b :the xyz.rec/b :as {:b natural})
    (concept :rec/more :the xyz.rec/more :as {:a text :b (option natural)})
    (concept :out/a :the xyz.out/a :as {:a text})
    (concept :out/more :the xyz.out/more :as {:a text :b (option natural)})
    (concept :out/s :the xyz.out/s :as {:s #[:done :todo]})";

/// A member of a record written by an equality is held as one written in
/// place is.
#[dialog_common::test]
fn it_refuses_an_unlisted_fallback_in_a_record_an_equality_writes() -> Result<()> {
    let given = "(?t :c/r {:m (option ?u) :n _}) ({:source ?u :fallback :huge} coalesce ?v)";
    for text in [
        format!("(rule (deduce (?t :out/s* ?r)) {given} (?r = {{:s ?v}}))"),
        format!("(rule (deduce (?t :out/s* ?r)) (?r = {{:s ?v}}) {given})"),
        format!("(rule (deduce (?t :out/s* ?q)) (?q = ?r) (?r = {{:s ?v}}) {given})"),
        format!("(rule (deduce (?t :out/s* {{:s ?v}})) {given})"),
    ] {
        let error = refused(&format!("{RECORDS} {text}"))?;
        assert!(
            matches!(&error, Some(Error::Unlisted(unlisted)) if unlisted.bound == ":huge"),
            "{text}: {error:?}"
        );
    }
    let taken = given.replace(":huge", ":done");
    let text = format!("{RECORDS} (rule (deduce (?t :out/s* ?r)) {taken} (?r = {{:s ?v}}))");
    assert_eq!(refused(&text)?, None);
    Ok(())
}

/// A record given whole is held to the members the claim declares.
#[dialog_common::test]
fn it_holds_a_record_a_coalesce_gives_whole() -> Result<()> {
    let source = "(?t :c/z _) (?t :rec/a* (option ?u))";
    for (premise, fallback, fits) in [
        ("", "\"none\"", false),
        ("", "7", false),
        ("(?t :rec/b* ?f)", "?f", false),
        ("(?t :rec/more* ?f)", "?f", false),
        ("(?f = {:b 2})", "?f", false),
        ("(?f = {:a 2})", "?f", false),
        ("(?t :c/n ?n) (?f = {:a ?n})", "?f", false),
        ("(?t :rec/a* ?f)", "?f", true),
        ("(?t :rec/any* ?f)", "?f", false),
        ("(?t :c/any ?f)", "?f", false),
        ("(?t :c/any ?x) (?f = {:a ?x})", "?f", false),
        ("(?t :rec/any* {:a (text ?x)}) (?f = {:a ?x})", "?f", true),
        ("(?f = {:a \"none\"})", "?f", true),
        ("(?t :c/text ?x) (?f = {:a ?x})", "?f", true),
    ] {
        let given = format!("({{:source ?u :fallback {fallback}}} coalesce ?v)");
        for premises in [
            format!("{source} {premise} {given}"),
            format!("{given} {premise} {source}"),
        ] {
            let text = format!("(rule (deduce (?t :out/a* ?v)) {premises})");
            let error = refused(&format!("{RECORDS} {text}"))?;
            match fits {
                true => assert_eq!(error, None, "{text}"),
                false => assert!(
                    matches!(&error, Some(Error::Mistyped(_))),
                    "{text}: {error:?}"
                ),
            }
        }
    }
    // A record of fewer members goes where the others may be missing.
    let text = format!(
        "{RECORDS} (rule (deduce (?t :out/more* ?v)) {source} (?t :rec/more* ?f) \
         ({{:source ?u :fallback ?f}} coalesce ?v))"
    );
    assert_eq!(refused(&text)?, None);
    Ok(())
}

/// A variable two of them give is what both do, so one that fits holds it.
#[dialog_common::test]
fn it_takes_what_two_give_where_one_of_them_fits() -> Result<()> {
    let source = "(?t :c/r {:m (option ?u) :n _})";
    let (huge, done) = (
        "({:source ?u :fallback :huge} coalesce ?v)",
        "({:source ?u :fallback :done} coalesce ?v)",
    );
    for premises in [[source, huge, done], [done, huge, source]] {
        let text = format!("(rule (deduce (?t :out/v* ?v)) {})", premises.join(" "));
        assert_eq!(refused(&text)?, None, "{text}");
    }
    Ok(())
}

/// A `coalesce` that gives what it reads, by itself or through others, says
/// nothing of the value: what else gives it is held to the claim.
#[dialog_common::test]
fn it_holds_what_a_ring_of_coalesces_is_given() -> Result<()> {
    let listed = ["(?t :c/z _)", "(?t :c/r {:m (option ?u) :n _})"];
    let records = ["(?t :c/z _)", "(?t :rec/a* (option ?u))"];
    let rings: [&[&str]; 4] = [
        &["({:source ?v :fallback @} coalesce ?v)"],
        &["({:source ?v :fallback @} coalesce ?w)", "(?w = ?v)"],
        &[
            "({:source ?v :fallback @} coalesce ?w)",
            "({:source ?w :fallback @} coalesce ?v)",
        ],
        &[
            "({:source ?v :fallback @} coalesce ?w)",
            "({:source ?w :fallback @} coalesce ?x)",
            "({:source ?x :fallback @} coalesce ?v)",
        ],
    ];
    for ring in rings {
        for (head, reads, given, good, fits) in [
            ("(?t :out/v* ?v)", listed, ":huge", ":done", false),
            ("(?t :out/v* ?v)", listed, ":todo", ":done", true),
            ("(?t :out/a* ?v)", records, "?f", "?g", false),
            ("(?t :out/a* ?v)", records, "?g", "?g", true),
        ] {
            let mut premises: Vec<String> = reads.iter().map(ToString::to_string).collect();
            if head.contains("out/a") {
                premises.push("(?f = {:a 2})".into());
                premises.push("(?g = {:a \"none\"})".into());
            }
            premises.push(format!("({{:source ?u :fallback {given}}} coalesce ?v)"));
            premises.extend(ring.iter().map(|premise| premise.replace('@', good)));
            let turned: Vec<String> = premises.iter().rev().cloned().collect();
            for premises in [&premises, &turned] {
                let text = format!("(rule (deduce {head}) {})", premises.join(" "));
                let error = refused(&format!("{RECORDS} {text}"))?;
                match (fits, head.contains("out/a")) {
                    (true, _) => assert_eq!(error, None, "{text}"),
                    (false, true) => {
                        assert!(
                            matches!(&error, Some(Error::Mistyped(_))),
                            "{text}: {error:?}"
                        );
                    }
                    (false, false) => assert!(
                        matches!(&error, Some(Error::Unlisted(unlisted))
                            if unlisted.bound == ":huge"),
                        "{text}: {error:?}"
                    ),
                }
            }
        }
    }
    Ok(())
}

/// A ring whose fallbacks are their own sources is refused for that, where
/// what else gives the value fits the claim (#2046).
#[dialog_common::test]
fn it_refuses_a_ring_that_falls_back_to_itself() -> Result<()> {
    for ring in [
        &["({:source ?v :fallback ?v} coalesce ?v)"][..],
        &[
            "({:source ?w :fallback ?w} coalesce ?v)",
            "({:source ?v :fallback ?v} coalesce ?w)",
        ],
    ] {
        let mut premises = vec![
            "(?t :c/z _)",
            "(?t :c/r {:m (option ?u) :n _})",
            "({:source ?u :fallback :todo} coalesce ?v)",
        ];
        premises.extend(ring);
        let turned: Vec<&str> = premises.iter().rev().copied().collect();
        for premises in [premises, turned] {
            let text = format!(
                "{RECORDS} (rule (deduce (?t :out/v* ?v)) {})",
                premises.join(" ")
            );
            let error = refused(&text)?;
            assert!(
                matches!(&error, Some(Error::OwnFallback(..))),
                "{text}: {error:?}"
            );
        }
    }
    Ok(())
}

/// A key that names no member is one the record does not have, in a record
/// a variable gives as in one written in place. A set has no members.
#[dialog_common::test]
fn it_refuses_a_key_that_names_no_member() -> Result<()> {
    let claims = format!(
        "{RECORDS} (concept :rec/option :the xyz.rec/option :as {{:a (option text)}})
         (concept :out/option :the xyz.out/option :as {{:a (option text)}})"
    );
    for (name, fallback, fits) in [
        ("a", "{:a \"s\" \"k\" 1}", false),
        ("a", "{:a \"s\"}", true),
        ("option", "#{1}", false),
        ("option", "#{}", false),
        ("option", "{\"k\" 1}", false),
        ("option", "{:a \"s\"}", true),
    ] {
        let given = [
            "(?t :c/z _)".to_string(),
            format!("(?t :rec/{name}* (option ?u))"),
            format!("(?f = {fallback})"),
            "({:source ?u :fallback ?f} coalesce ?v)".to_string(),
        ];
        let turned: Vec<String> = given.iter().rev().cloned().collect();
        for premises in [&given[..], &turned] {
            let text = format!(
                "(rule (deduce (?t :out/{name}* ?v)) {})",
                premises.join(" ")
            );
            let error = refused(&format!("{claims} {text}"))?;
            match fits {
                true => assert_eq!(error, None, "{text}"),
                false => assert!(
                    matches!(&error, Some(Error::Mistyped(_))),
                    "{text}: {error:?}"
                ),
            }
        }
    }
    Ok(())
}

/// Each variable of a chain is asked of once, however often it is named: a
/// chain whose every variable is named by the two steps before it is no more
/// work than its length.
#[dialog_common::test]
fn it_checks_a_long_chain_of_coalesces() -> Result<()> {
    for (last, fits) in [(":huge", false), (":done", true)] {
        let steps: String = (0..60)
            .map(|at| {
                let (next, after) = (at + 1, at + 2);
                format!("({{:source ?v{next} :fallback ?v{after}}} coalesce ?v{at})")
            })
            .collect();
        let text = format!(
            "(rule (deduce (?t :out/v* ?v0)) (?t :c/z _) (?t :c/r {{:m (option ?u) :n _}}) {steps}
               ({{:source ?u :fallback :todo}} coalesce ?v60)
               ({{:source ?u :fallback {last}}} coalesce ?v61))"
        );
        let error = refused(&format!("{RECORDS} {text}"))?;
        assert_eq!(error.is_none(), fits, "{error:?}");
        assert!(fits || matches!(error, Some(Error::Unlisted(_))));
    }
    Ok(())
}

/// What a refusal says to write is taken, runs, and stores only what the
/// claim holds.
#[dialog_common::test]
async fn it_runs_what_a_refusal_says_to_write() -> Result<()> {
    let record = |given: &str| {
        format!("(rule (deduce (?t :out/a* ?v)) (?t :c/z _) (?t :rec/a* (option ?u)) {given})")
    };
    for (refusal, said, followed, answers) in [
        (
            record("({:source ?u :fallback {:a 1}} coalesce ?v)"),
            "tie the whole to a variable by `=`",
            record("(?f = {:a \"fb\"}) ({:source ?u :fallback ?f} coalesce ?v)"),
            vec!["{:a \"fb\"}", "{:a \"kept\"}"],
        ),
        (
            record("({:source ?u :fallback 7} coalesce ?v)"),
            "write a value of {:a text} in its place, and tie the whole to a variable by `=`",
            record("(?f = {:a \"fb\"}) ({:source ?u :fallback ?f} coalesce ?v)"),
            vec!["{:a \"fb\"}", "{:a \"kept\"}"],
        ),
        // A source read as any is narrowed, and a fallback is not.
        (
            record("(?t :rec/any* ?f) ({:source ?u :fallback ?f} coalesce ?v)"),
            "read ?f by its members and the type of each, `{:a (text ?a)}`, and tie a record of \
             them to it by `=`",
            record(
                "(?t :rec/any* {:a (text ?a)}) (?f = {:a ?a}) \
                 ({:source ?u :fallback ?f} coalesce ?v)",
            ),
            vec!["{:a \"word\"}"],
        ),
        // No read of a text is a case, nor is one of `{:b natural}` a record
        // of `:a`.
        (
            "(rule (deduce (?t :out/v* ?v)) (?t :c/z _) (?t :c/text (option ?u)) \
             ({:source ?u :fallback :done} coalesce ?v))"
                .into(),
            "no read of ?u is a value of #[:done :todo], so give another variable",
            "(rule (deduce (?t :out/v* ?v)) (?t :c/z _) (?t :c/one (option ?u)) \
             ({:source ?u :fallback :done} coalesce ?v))"
                .into(),
            vec![":done"],
        ),
        (
            record("(?t :rec/b* ?f) ({:source ?u :fallback ?f} coalesce ?v)"),
            "no read of ?f is a value of {:a text}, so give another variable",
            record("(?t :rec/a* ?f) ({:source ?u :fallback ?f} coalesce ?v)"),
            vec!["{:a \"kept\"}"],
        ),
    ] {
        let error = refused(&format!("{RECORDS} {refusal}"))?;
        let shown = error.map(|error| error.to_string()).unwrap_or_default();
        assert!(shown.contains(said), "{refusal}: {shown}");

        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        notebook.submit(RECORDS).await?;
        notebook.submit(&followed).await?;
        notebook
            .submit(
                "(assert (t:1 :c/z 1)) (assert (t:1 :rec/a* {:a \"kept\"}))
                 (assert (t:2 :c/z 1)) (assert (t:2 :rec/any* {:a \"word\"}))
                 (assert (t:3 :c/z 1)) (assert (t:3 :rec/any* {:a 1}))",
            )
            .await?;
        let head = if followed.contains(":out/a*") {
            ":out/a*"
        } else {
            ":out/v*"
        };
        let mut held: Vec<String> = notebook
            .submit(&format!("(select (?t {head} ?v))"))
            .await?
            .0
            .iter()
            .filter_map(|row| row.split_once(&format!("{head} ")))
            .map(|(_, value)| value.trim_end_matches([')', ']']).to_string())
            .collect();
        held.sort();
        held.dedup();
        assert_eq!(held, answers, "{followed}");
    }
    Ok(())
}

/// The refusal says which of the two does not fit, and what to write.
#[dialog_common::test]
fn it_says_which_part_does_not_fit_and_what_to_write() -> Result<()> {
    for (text, said) in [
        (
            "(rule (deduce (?t :out/n* ?v)) (?t :c/z _) (?t :c/n (option ?u)) \
             ({:source ?u :fallback \"none\"} coalesce ?v))",
            "a `coalesce` gives ?v, and its fallback is `\"none\"`, which is text: write a value of \
             natural in its place",
        ),
        (
            "(rule (deduce (?t :out/v* ?v)) (?t :c/r {:m (option ?u) :n _}) (?t :c/keyword ?f) \
             ({:source ?u :fallback ?f} coalesce ?v))",
            "its fallback is ?f, read as keyword: read ?f as the cases where it is read, \
             `(#[:done :todo] ?f)`",
        ),
        (
            "(rule (deduce (?t :out/v* ?v)) (?t :c/z _) (?t :c/any (option ?u)) \
             ({:source ?u :fallback :done} coalesce ?v))",
            "its source is ?u, read as any: read ?u as the cases where it is read, \
             `(#[:done :todo] ?u)`",
        ),
        (
            "(rule (deduce (?t :out/v* ?v)) (?t :c/one ?u) ({:source ?u :fallback :huge} coalesce ?v))",
            "its fallback is `:huge`: write one of the cases in its place. Its source ?u is \
             always there, so the fallback is given only where ?u is read as `(option ?u)`",
        ),
    ] {
        let error = refused(&format!("{RECORDS} {text}"))?;
        let shown = error.map(|error| error.to_string()).unwrap_or_default();
        assert!(shown.contains(said), "{text}: {shown}");
    }
    // A record read whole is not narrowed, as a member read by name is.
    let error = refused(&format!(
        "{RECORDS} (rule (deduce (?t :out/a* ?v)) (?t :c/z _) (?t :rec/a* (option ?u)) \
         (?t :rec/any* ?f) ({{:source ?u :fallback ?f}} coalesce ?v))"
    ))?;
    let shown = error.map(|error| error.to_string()).unwrap_or_default();
    assert!(
        shown.contains("read ?f by its members and the type of each, `{:a (text ?a)}`"),
        "{shown}"
    );
    // What it tells the author to write is taken.
    for text in [
        "(rule (deduce (?t :out/v* ?v)) (?t :c/z _) (?t :c/any (option (#[:done :todo] ?u))) \
         ({:source ?u :fallback :done} coalesce ?v))",
        "(rule (deduce (?t :out/v* ?v)) (?t :c/r {:m (option ?u) :n _}) \
         (?t :c/keyword (#[:done :todo] ?f)) ({:source ?u :fallback ?f} coalesce ?v))",
    ] {
        assert_eq!(refused(&format!("{RECORDS} {text}"))?, None, "{text}");
    }
    Ok(())
}

/// A fallback is held by the types a write of it is checked by: an integer
/// that `=` ties to a float is one a float field holds (#1438).
#[dialog_common::test]
fn it_holds_a_fallback_tied_to_a_float_in_any_order() -> Result<()> {
    let claims =
        "(concept :c/z :the xyz.c/z :as natural) (concept :c/int :the xyz.c/int :as integer)
        (concept :c/float :the xyz.c/float :as float) (concept :out/f :the xyz.out/f :as float)";
    let given = [
        "(?t :c/z _)",
        "(?t :c/float (option ?u))",
        "(?t :c/int ?f)",
        "({:source ?u :fallback ?f} coalesce ?v)",
    ];
    for tied in [
        ["(?t :c/float ?g)", "(?f = ?g)"],
        ["(?f = ?g)", "(?t :c/float ?g)"],
    ] {
        for premises in [[&given[..], &tied].concat(), [&tied[..], &given].concat()] {
            let text = format!("(rule (deduce (?t :out/f* ?v)) {})", premises.join(" "));
            assert_eq!(refused(&format!("{claims} {text}"))?, None, "{text}");
        }
    }
    Ok(())
}

/// A value of `any` that a `coalesce` gives is taken where the engine
/// narrows it to the claim's type, a value or a member written by its name:
/// what is of another type is not written.
#[dialog_common::test]
async fn it_writes_of_any_only_what_the_claim_holds() -> Result<()> {
    for head in ["(?t :out/n* ?v)", "(?t :out/member* {:n ?v})"] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        notebook
            .submit("(concept :c/z :the xyz.c/z :as natural) (concept :out/member :the xyz.out/member :as {:n natural})")
            .await?;
        notebook
            .submit(&format!(
                "(rule (deduce {head}) (?t :c/z _) (?t :c/any (option ?u))
                   ({{:source ?u :fallback 7}} coalesce ?v))
                 (assert (t:1 :c/z 1)) (assert (t:1 :c/any 4))
                 (assert (t:2 :c/z 1)) (assert (t:2 :c/any \"text\"))
                 (assert (t:3 :c/z 1))"
            ))
            .await?;
        let held = notebook.submit(&asking(head)).await?.0;
        assert_eq!(held.len(), 3, "{held:?}");
        assert!(held.iter().all(|row| !row.contains("text")), "{held:?}");
    }
    Ok(())
}
