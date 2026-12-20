//! A rule about syntax whose set pattern could try more ways to take a
//! form's members than any check has time for is refused as an expansion
//! that does not end, naming the rule, instead of running on (the
//! milestone "Macros as data", delivery (a): a peer's looping macro is
//! refused at each use).
//!
//! Some tests here guard against refusing too much and pass on the
//! code before the bound as well: they assert that a document is taken,
//! or refused for no rule expanding it, never `Endless`.
//! `it_takes_a_set_match_within_its_tries_as_one_that_does_not_apply`,
//! `it_takes_many_uses_of_a_macro_of_many_conclusions`,
//! `it_takes_no_work_for_a_large_rule_at_forms_it_does_not_fit`,
//! `it_takes_many_uses_of_a_set_pattern_naming_its_member_first` and
//! `it_fills_a_repeat_and_a_written_set_in_linear_work` are these; the
//! last took about a hundred seconds before filling was made linear.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::{Analyzer, Error, Segment, check, check_forms};

/// A macro whose set pattern takes six members of any kind and then one
/// that no member is, `(:never ?g)`: against a set of `n` members it
/// tries every way to take six of them before the seventh fails, `n!/(n-6)!`.
const SLOW: &str = r#"
(deduce {:when   #{(expand (app/slow #{?a ?b ?c ?d ?e ?f (:never ?g)}))}
         :assert #{(syntax (assert (app:x :app/slow true)))}
         :name   :app/slow})
"#;

/// The refusals a check of `text` gives, each the error it is.
fn refusals(text: &str) -> Result<Vec<Error>> {
    let mut analyzer = Analyzer::new()?;
    let checked = check(&mut analyzer, text);
    Ok(checked
        .refusals()
        .filter_map(|diagnostic| diagnostic.refusal.clone())
        .collect())
}

/// Against twelve members the pattern would try about four million ways
/// before it fails: the form is refused as `Endless`, naming the rule,
/// once its work is spent, and the check returns.
#[dialog_common::test]
fn it_refuses_a_set_match_past_its_tries_naming_the_rule() -> Result<()> {
    let refused = refusals(&format!(
        "{SLOW}\n(app/slow #{{1 2 3 4 5 6 7 8 9 10 11 12}})"
    ))?;
    assert!(
        matches!(refused.as_slice(), [Error::Endless(endless)]
            if endless.through == ["app/slow"] && endless.past.contains("trying a set's members")),
        "{refused:?}"
    );
    Ok(())
}

/// A try costs the parts of the member it tries and of what it copies,
/// so a set of few but large members is refused as soon: twelve lists of
/// a thousand numbers each, which with tries alone counted ran for
/// seconds, are refused as `Endless` too.
#[dialog_common::test]
fn it_refuses_a_set_match_of_large_members_past_its_work() -> Result<()> {
    let list = format!(
        "[{}]",
        (1..=1000)
            .map(|n| n.to_string())
            .collect::<Vec<_>>()
            .join(" ")
    );
    let members = vec![list; 12]
        .iter()
        .enumerate()
        .map(|(at, list)| format!("[{at} {list}]"))
        .collect::<Vec<_>>()
        .join(" ");
    let refused = refusals(&format!("{SLOW}\n(app/slow #{{{members}}})"))?;
    assert!(
        matches!(refused.as_slice(), [Error::Endless(endless)] if endless.through == ["app/slow"]),
        "{:?}",
        refused
            .iter()
            .map(|error| error.to_string().chars().take(200).collect::<String>())
            .collect::<Vec<_>>()
    );
    Ok(())
}

/// What a match walks is paid for, not only the members it tries: a set
/// pattern of two variables against 1,200 members, whose every way to take
/// two ends at the members left over, and a member pattern of 2,000
/// variables tried against 900 members it does not fit. Each is refused as
/// `Endless` once its work is spent; neither runs on (they ran for 94 and
/// 6 seconds when only tries were counted).
#[dialog_common::test]
fn it_refuses_a_match_whose_pattern_or_leftovers_cost_past_its_work() -> Result<()> {
    let pairs = r#"(deduce {:when   #{(expand (app/pair #{?a ?b}))}
         :assert #{(syntax (assert (app:x :app/pair true)))}
         :name   :app/pair})"#;
    let members = (1..=1200)
        .map(|n| n.to_string())
        .collect::<Vec<_>>()
        .join(" ");
    let refused = refusals(&format!("{pairs}\n(app/pair #{{{members}}})"))?;
    assert!(
        matches!(refused.as_slice(), [Error::Endless(endless)] if endless.through == ["app/pair"]),
        "{refused:?}"
    );

    let fields = (1..=2000)
        .map(|n| format!("?v{n}"))
        .collect::<Vec<_>>()
        .join(" ");
    let wide = format!(
        r#"(deduce {{:when   #{{(expand (app/wide #{{?a {{:k [{fields}]}}}}))}}
         :assert #{{(syntax (assert (app:x :app/wide true)))}}
         :name   :app/wide}})"#
    );
    let members = (1..=900)
        .map(|n| format!("{{:j {n}}}"))
        .collect::<Vec<_>>()
        .join(" ");
    let refused = refusals(&format!("{wide}\n(app/wide #{{{members}}})"))?;
    assert!(
        matches!(refused.as_slice(), [Error::Endless(endless)] if endless.through == ["app/wide"]),
        "{:?}",
        refused
            .iter()
            .map(|error| error.to_string().chars().take(160).collect::<String>())
            .collect::<Vec<_>>()
    );
    Ok(())
}

/// A map pattern of many keys matched against a map of many others
/// compares every key with every other; a set pattern's tries repeat it.
/// The comparisons are paid for, so the form is refused as `Endless` once
/// its work is spent (it ran for 3 to 15 seconds when only the pattern's
/// and the member's parts were counted).
#[dialog_common::test]
fn it_refuses_a_set_of_map_matches_whose_key_comparisons_cost_past_its_work() -> Result<()> {
    let keys = (0..1500)
        .map(|n| format!(":k{n} _"))
        .collect::<Vec<_>>()
        .join(" ");
    let rule = format!(
        r#"(deduce {{:when   #{{(expand (app/a #{{?a ?b ?c ?d {{{keys}}}}}))}}
         :assert #{{(syntax (assert (app:x :app/a true)))}}
         :name   :app/a}})"#
    );
    let entries = (0..1500)
        .map(|n| format!(":j{n} 1"))
        .collect::<Vec<_>>()
        .join(" ");
    let refused = refusals(&format!("{rule}\n(app/a #{{1 2 3 4 5 {{{entries}}}}})"))?;
    assert!(
        matches!(refused.as_slice(), [Error::Endless(endless)] if endless.through == ["app/a"]),
        "{:?}",
        refused
            .iter()
            .map(|error| error.to_string().chars().take(160).collect::<String>())
            .collect::<Vec<_>>()
    );
    Ok(())
}

/// The forms of a document are bounded together, by its size: a short
/// use of a costly rule repeated through a document spends little more
/// than one use does, and each use is refused as `Endless`. Bounded form
/// by form alone, forty uses ran for 28 seconds.
#[dialog_common::test]
fn it_bounds_the_work_of_a_documents_forms_together() -> Result<()> {
    let uses = vec!["(app/slow #{1 2 3 4 5 6 7 8 9 10 11 12})"; 40].join("\n");
    let refused = refusals(&format!("{SLOW}\n{uses}"))?;
    assert_eq!(refused.len(), 40, "{refused:?}");
    assert!(
        refused
            .iter()
            .all(|error| matches!(error, Error::Endless(_))),
        "{refused:?}"
    );
    Ok(())
}

/// Against seven members the same pattern fails within its tries, `7!`:
/// the rule does not apply, and the form is refused as any form no rule
/// expands is, not as one whose expansion does not end.
#[dialog_common::test]
fn it_takes_a_set_match_within_its_tries_as_one_that_does_not_apply() -> Result<()> {
    let refused = refusals(&format!("{SLOW}\n(app/slow #{{1 2 3 4 5 6 7}})"))?;
    assert!(
        !refused.is_empty()
            && !refused
                .iter()
                .any(|error| matches!(error, Error::Endless(_))),
        "{refused:?}"
    );
    Ok(())
}

/// A macro of `k` conclusions, each a fact of its own relation, every
/// relation claimed, used `uses` times on distinct entities.
fn fanning(k: usize, uses: usize) -> String {
    let claims = (0..k)
        .map(|at| format!("(claim (:g/f{at} text) :xyz.g/f{at})"))
        .collect::<Vec<_>>()
        .join("\n");
    let conclusions = (0..k)
        .map(|at| format!("(syntax (assert (?e :g/f{at} ?t)))"))
        .collect::<Vec<_>>()
        .join(" ");
    let rule = format!(
        "(deduce {{:when #{{(expand (app/ent ?e ?t))}} :assert #{{{conclusions}}} :name :ent}})"
    );
    let uses = (0..uses)
        .map(|at| format!("(app/ent g:e{at} \"t\")"))
        .collect::<Vec<_>>()
        .join("\n");
    format!("{claims}\n{rule}\n{uses}")
}

/// A macro of many conclusions is never refused for its fuel, however
/// often a document uses it: a macro of sixteen conclusions and one of
/// thirty-one, each used a hundred times. Filling the conclusions burns
/// less than a walk grants the document; the prelude's rules take steps
/// on each conclusion, and burn none: they are the expander's, not the
/// document's.
#[dialog_common::test]
fn it_takes_many_uses_of_a_macro_of_many_conclusions() -> Result<()> {
    for (k, uses) in [(16, 100), (31, 100)] {
        let refused = refusals(&fanning(k, uses))?;
        assert!(
            !refused
                .iter()
                .any(|error| matches!(error, Error::Endless(_))),
            "{k} conclusions used {uses} times: {:?}",
            refused
                .iter()
                .take(2)
                .map(|error| error.to_string().chars().take(300).collect::<String>())
                .collect::<Vec<_>>()
        );
        assert!(refused.is_empty(), "{refused:?}");
    }
    Ok(())
}

/// A rule's size costs nothing at a form it does not fit: a rule whose
/// pattern holds a hundred thousand parts past its head leaves hundreds
/// of forms of other words as they are, refused for no rule expanding
/// them, never as `Endless`. Counted by the parts of the pattern at each
/// match, they were all refused for the document's bound.
#[dialog_common::test]
fn it_takes_no_work_for_a_large_rule_at_forms_it_does_not_fit() -> Result<()> {
    let zeros = vec!["0"; 100_000].join(" ");
    let rule = format!(
        "(deduce {{:when #{{(expand (app/big [{zeros}]))}} \
         :assert #{{(syntax (assert (app:x :app/big true)))}} :name :app/big}})"
    );
    let forms = (0..400)
        .map(|at| format!("(foo/bar {at})"))
        .collect::<Vec<_>>()
        .join("\n");
    let refused = refusals(&format!("{rule}\n{forms}"))?;
    assert_eq!(refused.len(), 400);
    assert!(
        !refused
            .iter()
            .any(|error| matches!(error, Error::Endless(_))),
        "{:?}",
        refused.iter().take(2).collect::<Vec<_>>()
    );
    Ok(())
}

/// A set pattern that names the member it wants before the members of
/// any shape finds it at its first try, so a document may use it a
/// thousand times: `#{[:id ?i] [?k ?v] ... ?r}` against sixty-one
/// members. Written with the members of any shape first, the first of
/// them takes the named member and every way to take the others is
/// tried before it is given back, sixty times as much work a use.
#[dialog_common::test]
fn it_takes_many_uses_of_a_set_pattern_naming_its_member_first() -> Result<()> {
    let rule = "(deduce {:when #{(expand (app/rec ?e #{[:id ?i] [?k1 ?v1] [?k2 ?v2] ... ?r}))} \
                :assert #{(syntax (assert (?e :g/id ?i)))} :name :rec})";
    let fields = (0..60)
        .map(|at| format!("[:f{at} {at}]"))
        .collect::<Vec<_>>()
        .join(" ");
    let uses = (0..1000)
        .map(|at| format!("(app/rec g:e{at} #{{[:id \"x{at}\"] {fields}}})"))
        .collect::<Vec<_>>()
        .join("\n");
    let refused = refusals(&format!("(claim (:g/id text) :xyz.g/id)\n{rule}\n{uses}"))?;
    assert!(
        refused.is_empty(),
        "{:?}",
        refused.iter().take(2).collect::<Vec<_>>()
    );
    Ok(())
}

/// A part is paid for by its size, a long string by its bytes: sixteen
/// strings of a hundred thousand bytes, which a set pattern of four
/// variables copies at every try, are refused as `Endless` at once.
/// Counted as one part each, they ran for half a minute and were taken.
#[dialog_common::test]
fn it_refuses_a_set_match_copying_long_strings_past_its_work() -> Result<()> {
    let rule = r#"(deduce {:when   #{(expand (app/s #{?a ?b ?c ?d "zz-never"}))}
         :assert #{(syntax (assert (app:x :app/s true)))}
         :name   :app/s})"#;
    let long = "a".repeat(100_000);
    let members = (0..16)
        .map(|at| format!("\"{long}{at}\""))
        .collect::<Vec<_>>()
        .join(" ");
    let refused = refusals(&format!("{rule}\n(app/s #{{{members}}})"))?;
    assert!(
        matches!(refused.as_slice(), [Error::Endless(endless)] if endless.through == ["app/s"]),
        "{:?}",
        refused
            .iter()
            .map(|error| error.to_string().chars().take(160).collect::<String>())
            .collect::<Vec<_>>()
    );
    Ok(())
}

/// A rule about syntax whose pattern is `#{…}` with the members it takes
/// written in `pattern`, under the word `word`.
fn set_rule(word: &str, pattern: &str) -> String {
    format!(
        "(deduce {{:when #{{(expand ({word} #{{{pattern}}}))}} \
         :assert #{{(syntax (assert (app:x :{word} true)))}} :name :{word}}})"
    )
}

/// Every step of a match burns fuel, the turns of a loop over a member
/// pattern's parts among them: a member pattern of twenty thousand
/// blanks, which a set pattern tries against each member left, is
/// refused as `Endless` against twelve members. Charged only for each
/// part of the pattern it reached and each try, the match looked over
/// the twenty thousand parts for `...` at every try, uncounted, and the
/// form was taken as one no rule expands.
#[dialog_common::test]
fn it_refuses_a_set_match_whose_member_pattern_is_long_past_its_fuel() -> Result<()> {
    let blanks = vec!["_"; 20_000].join(" ");
    let members = (0..12)
        .map(|at| format!("[{at}]"))
        .collect::<Vec<_>>()
        .join(" ");
    let refused = refusals(&format!(
        "{}\n(app/t #{{{members}}})",
        set_rule("app/t", &format!("?a ?b [{blanks}]"))
    ))?;
    assert!(
        matches!(refused.as_slice(), [Error::Endless(endless)]
            if endless.through == ["app/t"] && endless.past.contains("fuel")),
        "{:?}",
        refused
            .iter()
            .map(|error| error.to_string().chars().take(200).collect::<String>())
            .collect::<Vec<_>>()
    );
    Ok(())
}

/// Looking at whether a member is a set looks at each of its keys, and
/// burns fuel for each: a map pattern, `{:k ?v}`, tried against a member
/// that is a set of a hundred thousand members at every try, is refused
/// as `Endless`. Uncounted, every try looked over the hundred thousand
/// keys and the form was taken as one no rule expands.
#[dialog_common::test]
fn it_refuses_a_map_pattern_tried_against_a_large_set_past_its_fuel() -> Result<()> {
    let members = (0..12)
        .map(|at| format!("[{at}]"))
        .collect::<Vec<_>>()
        .join(" ");
    let large = (0..100_000)
        .map(|at| at.to_string())
        .collect::<Vec<_>>()
        .join(" ");
    let refused = refusals(&format!(
        "{}\n(app/b #{{{members} #{{{large}}}}})",
        set_rule("app/b", "[?a] [?b] {:k ?v}")
    ))?;
    assert!(
        matches!(refused.as_slice(), [Error::Endless(endless)]
            if endless.through == ["app/b"] && endless.past.contains("fuel")),
        "{:?}",
        refused
            .iter()
            .map(|error| error.to_string().chars().take(200).collect::<String>())
            .collect::<Vec<_>>()
    );
    Ok(())
}

/// The older spelling's rules about syntax burn fuel too, and one that
/// runs out is refused as `Endless`, naming its pattern, never taken as
/// a rule that does not apply: a warning whose set pattern takes six
/// members of any kind before one no member is, asked about a set of
/// thirteen. Matched with no bound, it tried every way to take six of
/// the thirteen, and the form was refused only as one nothing defines.
#[dialog_common::test]
fn it_refuses_an_older_rules_match_past_its_fuel() -> Result<()> {
    let refused = refusals(
        "(rule (warning \"hi\") (expand (old/slow #{?a ?b ?c ?d ?e ?f (:never ?g)})))\n\
         (select (old/slow #{1 2 3 4 5 6 7 8 9 10 11 12 13}))",
    )?;
    assert!(
        matches!(refused.as_slice(), [Error::Endless(endless)]
            if endless.through.len() == 1
                && endless.through[0].contains("old/slow")
                && endless.past.contains("fuel")),
        "{refused:?}"
    );
    Ok(())
}

/// A template's rule, `(app/q ?big ... ?x)` to `template`, used once on
/// a list of `big` numbers and `n` numbers after it.
fn templated(template: &str, big: usize, n: usize) -> String {
    let numbers = |count: usize| {
        (0..count)
            .map(|at| at.to_string())
            .collect::<Vec<_>>()
            .join(" ")
    };
    format!(
        "(deduce {{:when #{{(expand (app/q ?big ... ?x))}} \
         :assert #{{(syntax {template})}} :name :app/q}})\n(app/q [{}] {})",
        numbers(big),
        numbers(n)
    )
}

/// Filling a template burns fuel as matching does, each part it makes
/// and each tree it copies in: a template that writes a binding of two
/// thousand parts once for each of two thousand items is refused as
/// `Endless` for its fuel, before it is made. Unbounded, the fill made
/// its four million parts, and only then was the form refused for its
/// size.
#[dialog_common::test]
fn it_refuses_a_template_whose_fill_burns_past_its_fuel() -> Result<()> {
    let refused = refusals(&templated("(app/r ... [?big ?x])", 2_000, 2_000))?;
    assert!(
        matches!(refused.as_slice(), [Error::Endless(endless)]
            if endless.through == ["app/q"] && endless.past.contains("fuel")),
        "{:?}",
        refused
            .iter()
            .map(|error| error
                .to_string()
                .chars()
                .rev()
                .take(300)
                .collect::<String>())
            .collect::<Vec<_>>()
    );
    Ok(())
}

/// Filling a repeat and a set as written is linear in what it makes
/// (#1123): `(app/r ... ?x)` and `#{... ?x}`, filled from twenty
/// thousand items beside a binding of twenty thousand parts, burn far
/// less than a walk's fuel, and the form goes on to be refused only as
/// one no rule expands. Each turn of the repeat used to copy every
/// binding, and each member of the set to be compared with every one
/// before it: 54 and 27 seconds.
#[dialog_common::test]
fn it_fills_a_repeat_and_a_written_set_in_linear_work() -> Result<()> {
    for template in ["(app/r ... ?x)", "(app/r #{... ?x})"] {
        let refused = refusals(&templated(template, 20_000, 20_000))?;
        assert!(
            !refused.is_empty()
                && !refused
                    .iter()
                    .any(|error| matches!(error, Error::Endless(_))),
            "{template}: {:?}",
            refused
                .iter()
                .map(|error| error
                    .to_string()
                    .chars()
                    .rev()
                    .take(300)
                    .collect::<String>())
                .collect::<Vec<_>>()
        );
    }
    Ok(())
}

/// A use of `#{[?k1 ?v1] [?k2 ?v2] [:id ?i] ... ?r}` for each of `uses`
/// entities, against `members` members besides `[:id …]`: the member it
/// names is written last, so each use burns more than its walk's grant.
fn named_last(uses: usize, members: usize) -> String {
    let rule = "(deduce {:when #{(expand (app/rec ?e #{[?k1 ?v1] [?k2 ?v2] [:id ?i] ... ?r}))} \
                :assert #{(syntax (assert (?e :g/id ?i)))} :name :rec})";
    let fields = (0..members)
        .map(|at| format!("[:f{at} {at}]"))
        .collect::<Vec<_>>()
        .join(" ");
    let uses = (0..uses)
        .map(|at| format!("(app/rec g:e{at} #{{[:id \"x{at}\"] {fields}}})"))
        .collect::<Vec<_>>()
        .join("\n");
    format!("(claim (:g/id text) :xyz.g/id)\n{rule}\n{uses}")
}

/// Whether any of `refused` is a use of `rec` refused as `Endless`.
fn refuses_a_use(refused: &[Error]) -> bool {
    refused.iter().any(
        |error| matches!(error, Error::Endless(endless) if endless.form.starts_with("(app/rec ")),
    )
}

/// A walk is granted fuel by the parts of its form, a leaf one part
/// however long: a form holding a string of two million bytes earns the
/// document no more than a short one, so forty uses of a rule that burns
/// more than its grant a walk are refused as `Endless` beside it as
/// without it. Granted by bytes, the string's walks granted the document
/// some thirty million a walk, and every use was taken.
#[dialog_common::test]
fn it_grants_a_long_string_no_more_fuel_than_a_short_one() -> Result<()> {
    let long = format!("(app/nop \"{}\")", "a".repeat(2_000_000));
    let refused = refusals(&format!("{long}\n{}", named_last(40, 60)))?;
    assert!(
        refuses_a_use(&refused),
        "{:?}",
        refused
            .iter()
            .map(|error| error.to_string().chars().take(120).collect::<String>())
            .collect::<Vec<_>>()
    );
    Ok(())
}

/// `syntax/bound` puts a list wherever its variable is written, and what
/// it makes burns fuel as it is made: a body of two thousand premises
/// each naming a list of two thousand parts is refused as `Endless` for
/// its fuel. Charged only for what it was given, the formula made its
/// four million parts in full, and only then was the form refused for
/// its size.
#[dialog_common::test]
fn it_refuses_a_bound_formula_whose_output_burns_past_its_fuel() -> Result<()> {
    let k = 2_000;
    let zeros = vec!["0"; k].join(" ");
    let premises = (0..k)
        .map(|at| format!("(?p :a/x{at} ?h)"))
        .collect::<Vec<_>>()
        .join(" ");
    let refused = refusals(&format!(
        "(deduce {{:when #{{(expand (app/bb ?head ?body)) \
         ({{:head ?head :body ?body}} syntax/bound ?out)}} \
         :assert #{{(syntax (assert (app:x :app/bb true)))}} :name :app/bb}})\n\
         (app/bb (?p :app/page {{:html ?h}}) [(?h = [:ul {zeros}]) {premises}])"
    ))?;
    assert!(
        matches!(refused.as_slice(), [Error::Endless(endless)]
            if endless.through == ["app/bb"] && endless.past.contains("fuel")),
        "{:?}",
        refused
            .iter()
            .map(|error| error
                .to_string()
                .chars()
                .rev()
                .take(300)
                .collect::<String>())
            .collect::<Vec<_>>()
    );
    Ok(())
}

/// Checked form by form, each form has a guaranteed base of fuel of its
/// own before it draws on the pool the forms share: five uses of a
/// pattern that names its member last, against thirty members, each
/// within its base, are taken beside forty forms that drain the pool and
/// are refused for their fuel, as the five are alone, and the forty are
/// refused. Under fuel the forms shared, the forty spent it, and all
/// five uses were refused.
#[dialog_common::test]
fn it_keeps_each_forms_base_when_checked_form_by_form() -> Result<()> {
    let slow = (0..40)
        .map(|at| format!("(app/slow #{{1 2 3 4 5 6 7 8 9 10 11 {}}})", 1000 + at))
        .collect::<Vec<_>>()
        .join("\n");
    let good = named_last(5, 30);
    assert!(form_refusals(&good)?.is_empty());
    let refused = form_refusals(&format!("{SLOW}\n{good}\n{slow}"))?;
    assert!(!refuses_a_use(&refused), "{refused:?}");
    assert_eq!(refused.len(), 40, "{refused:?}");
    assert!(
        refused.iter().all(
            |error| matches!(error, Error::Endless(endless) if endless.through == ["app/slow"])
        ),
        "{refused:?}"
    );
    Ok(())
}

/// The refusals `check_forms` gives of `text`, each the error it is.
fn form_refusals(text: &str) -> Result<Vec<Error>> {
    let mut analyzer = Analyzer::new()?;
    let checked = check_forms(&mut analyzer, text);
    Ok(checked
        .refusals()
        .filter_map(|diagnostic| diagnostic.refusal.clone())
        .collect())
}

/// A lone form gets the same verdict checked whole or form by form: a
/// form checked form by form has its own base and the whole pool the
/// forms share, at least what a document of it alone is given. A use of
/// a pattern that names its member last, against sixty-one members,
/// burns more than its walks' grants and is taken both ways. Given an
/// eighth of a document's fuel and nothing more, it was refused form by
/// form and taken whole.
#[dialog_common::test]
fn it_gives_a_lone_form_one_verdict_checked_whole_or_form_by_form() -> Result<()> {
    let text = named_last(1, 60);
    let whole = refusals(&text)?;
    let forms = form_refusals(&text)?;
    assert!(whole.is_empty(), "{whole:?}");
    assert!(forms.is_empty(), "{forms:?}");
    Ok(())
}

/// A macro whose form carries a long string is taken however often a
/// document uses it: each walk may burn fuel of its own for the bytes of
/// its form's leaves, which funds no other form. Twenty uses each with a
/// string of two hundred thousand bytes are taken checked whole and form
/// by form, and so is one use checked form by form. Granted by parts
/// alone, fifteen of the twenty were refused, and the one use was refused
/// form by form.
#[dialog_common::test]
fn it_takes_uses_of_a_macro_carrying_long_strings() -> Result<()> {
    let uses = |count: usize| {
        let mut text = String::from(
            "(claim (:g/id text) :xyz.g/id)\n\
             (deduce {:when #{(expand (app/doc ?e ?t))} \
             :assert #{(syntax (assert (?e :g/id ?t)))} :name :doc})\n",
        );
        for at in 0..count {
            text.push_str(&format!(
                "(app/doc g:e{at} \"{}{at}\")\n",
                "a".repeat(200_000)
            ));
        }
        text
    };
    let many = uses(20);
    assert!(refusals(&many)?.is_empty());
    assert!(form_refusals(&many)?.is_empty());
    assert!(form_refusals(&uses(1))?.is_empty());
    Ok(())
}

/// Checked form by form, a form's fuel lasts every pass, and a pass that
/// walks the forms again is given the walks of the one before. A chain
/// of forty concepts, each refused in a pass of its own, beside a
/// hundred uses that each burn more than their grants, is checked in
/// little more time than the same document whose rule names its member
/// first, whose uses are as cheap as uses come, and every use is taken.
/// With fuel given afresh in each pass, every pass burnt it again.
/// The pass loop itself is quadratic in the chain either way
/// ([#1141](https://github.com/dialog-db/dialog-db/issues/1141)).
///
/// The verdict is checked on every platform; the time only natively, as
/// a test in a browser has no clock here, and the native run covers it.
#[dialog_common::test]
fn it_checks_form_by_form_in_one_passs_fuel() -> Result<()> {
    let mut chain = String::from("(concept (?p :app/c0 {:x ?x}) (?p :nope/undeclared ?x))\n");
    for at in 1..=40 {
        chain.push_str(&format!(
            "(concept (?p :app/c{at} {{:x ?x}}) (?p :app/c{} {{:x ?x}}))\n",
            at - 1
        ));
    }
    let text = format!("{chain}{}", named_last(100, 30));
    let cheap = text.replace(
        "#{[?k1 ?v1] [?k2 ?v2] [:id ?i] ... ?r}",
        "#{[:id ?i] [?k1 ?v1] [?k2 ?v2] ... ?r}",
    );
    #[cfg(not(target_arch = "wasm32"))]
    let start = std::time::Instant::now();
    let refused = form_refusals(&text)?;
    #[cfg(not(target_arch = "wasm32"))]
    let took = start.elapsed();
    assert!(!refuses_a_use(&refused), "{refused:?}");
    assert_eq!(refused.len(), 41, "{refused:?}");
    #[cfg(not(target_arch = "wasm32"))]
    let start = std::time::Instant::now();
    assert_eq!(form_refusals(&cheap)?.len(), 41);
    #[cfg(not(target_arch = "wasm32"))]
    {
        let without = start.elapsed();
        assert!(
            took < without * 2 + std::time::Duration::from_secs(1),
            "{took:?} against {without:?}"
        );
    }
    Ok(())
}

/// A walk is given again in a later pass only by the same rules, every
/// definition of them: a document's rule refused in the first pass gives
/// way, in the next, to the rule of that name an earlier document kept,
/// and the form it expands is expanded by that rule, never by the one
/// refused. Known by the rules' names alone, the walk the refused rule
/// took was given again, and its expansion was kept.
#[dialog_common::test]
fn it_walks_a_form_again_by_the_rules_in_force() -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    let earlier = check(
        &mut analyzer,
        "(claim (:g/id text) :xyz.g/id)\n\
         (deduce {:when #{(expand (app/doc ?e ?t))} \
         :assert #{(syntax (assert (?e :g/id ?t)))} :name :doc})",
    );
    assert_eq!(earlier.refusals().count(), 0);
    let checked = check_forms(
        &mut analyzer,
        "(deduce {:when #{(expand (app/doc ?e ?t))} \
         :assert #{(syntax (assert (?e :g/id \"FROM-Y\")))} :name :doc :x ([1] 2)})\n\
         (app/doc g:e1 \"orig\")",
    );
    let analyzed = checked
        .analyzed()
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    let refused: Vec<Error> = checked
        .refusals()
        .filter_map(|diagnostic| diagnostic.refusal.clone())
        .collect();
    assert!(
        matches!(refused.as_slice(), [Error::Unbuilt(part, _)] if part == "([1] 2)"),
        "{refused:?}"
    );
    assert!(
        analyzed.contains("orig") && !analyzed.contains("FROM-Y"),
        "{analyzed}"
    );
    Ok(())
}

/// The older spelling's rules cost a form once checked form by form: a
/// walk they take again in a later pass may burn what it burnt the first
/// time, charged to no one. So a lone form's verdict does not hang on
/// how many passes other forms' refusals make: a warning whose set
/// pattern burns past its form's base is taken alone and beside a chain
/// of forty-five refused concepts. Charged again in every pass, it ran
/// out of its base and the pool past some forty links.
#[dialog_common::test]
fn it_charges_an_older_rule_once_however_many_passes() -> Result<()> {
    let form = "(concept (app/t ?e tags: ?x) (xyz.t ?e tags: ?x))\n\
                (rule (warning \"hi\") \
                 (expand (app/t ?e tags: #{?a ?b ?c ?d ?f ?g (:never ?h)})))\n\
                (select (app/t ?e tags: #{1 2 3 4 5 1000}))";
    let mut chain = String::from("(concept (?p :app/c0 {:x ?x}) (?p :nope/undeclared ?x))\n");
    for at in 1..=45 {
        chain.push_str(&format!(
            "(concept (?p :app/c{at} {{:x ?x}}) (?p :app/c{} {{:x ?x}}))\n",
            at - 1
        ));
    }
    let endless = |refused: &[Error]| {
        refused
            .iter()
            .any(|error| matches!(error, Error::Endless(_)))
    };
    let alone = form_refusals(form)?;
    assert!(!endless(&alone), "{alone:?}");
    let chained = form_refusals(&format!("{chain}{form}"))?;
    assert!(!endless(&chained), "{chained:?}");
    assert_eq!(chained.len(), 46, "{chained:?}");
    Ok(())
}

/// Checked form by form, a document of many costly forms may be taken
/// where checked whole it is refused: each form has its base, and its
/// walks are taken once a check. The other way round is guarded by
/// [`it_takes_form_by_form_every_form_of_a_document_taken_whole`]. Five
/// uses of a pattern that names its member last, against sixty-one members,
/// beside twenty forms refused for their fuel: checked whole, the twenty
/// spend the document's fuel and all twenty-five are refused; form by
/// form the five are taken.
#[dialog_common::test]
fn it_may_take_form_by_form_what_it_refuses_whole() -> Result<()> {
    let slow = (0..20)
        .map(|at| format!("(app/slow #{{1 2 3 4 5 6 7 8 9 10 11 {}}})", 1000 + at))
        .collect::<Vec<_>>()
        .join("\n");
    let text = format!("{SLOW}\n{}\n{slow}", named_last(5, 60));
    let whole = refusals(&text)?;
    assert_eq!(whole.len(), 25, "{whole:?}");
    assert!(whole.iter().all(|error| matches!(error, Error::Endless(_))));
    let forms = form_refusals(&text)?;
    assert!(!refuses_a_use(&forms), "{forms:?}");
    assert_eq!(forms.len(), 20, "{forms:?}");
    Ok(())
}

/// How long `run` takes, natively; nothing in a browser, where a test has
/// no clock here.
fn timed<T>(run: impl FnOnce() -> T) -> (T, Option<std::time::Duration>) {
    #[cfg(not(target_arch = "wasm32"))]
    {
        let start = std::time::Instant::now();
        let made = run();
        (made, Some(start.elapsed()))
    }
    #[cfg(target_arch = "wasm32")]
    {
        (run(), None)
    }
}

/// Whether `took` is within `times` the time of `control` and a second
/// more, where both were timed ([`timed`]). The tolerance is loose on
/// purpose: these are wall-clock times, which a loaded machine, as CI
/// often is, stretches unevenly between two runs; what they guard
/// against grows with the document, many times past it.
fn near(
    took: Option<std::time::Duration>,
    control: Option<std::time::Duration>,
    times: u32,
) -> bool {
    match (took, control) {
        (Some(took), Some(control)) => took < control * times + std::time::Duration::from_secs(1),
        _ => true,
    }
}

/// Checked form by form, each form's text and each part's is kept once a
/// check and known by a small number, so a form of many parts beside a
/// long string costs what checking it whole does: a `select` of five
/// hundred premises beside a string of a million bytes. Keyed by the
/// form's whole text at each part asked, it copied and hashed the
/// million bytes once a part. The time is checked natively, as peak
/// memory cannot be read here, and the verdict everywhere.
#[dialog_common::test]
fn it_keeps_a_forms_text_once_when_checked_form_by_form() -> Result<()> {
    let premises = (0..500)
        .map(|at| format!("(app/t ?e v: ?v{at})"))
        .collect::<Vec<_>>()
        .join(" ");
    let text = format!(
        "(concept (app/t ?e v: ?v) (xyz.t ?e v: ?v))\n(select (app/t ?e v: \"{}\") {premises})",
        "a".repeat(1_000_000)
    );
    let (whole, whole_took) = timed(|| refusals(&text));
    let (forms, forms_took) = timed(|| form_refusals(&text));
    assert!(whole?.is_empty());
    assert!(forms?.is_empty());
    assert!(
        near(forms_took, whole_took, 3),
        "{forms_took:?} against {whole_took:?}"
    );
    Ok(())
}

/// The rules in force are known by a number worked out once for each
/// state of them, never by their whole text at each walk: a rule about
/// syntax holding a string of a million bytes, used nowhere, beside a
/// chain of twenty refused concepts and fifty uses of another rule, adds
/// little to the check form by form. Its text was hashed at every walk.
#[dialog_common::test]
fn it_knows_the_rules_in_force_by_a_number() -> Result<()> {
    let mut chain = String::from("(concept (?p :app/c0 {:x ?x}) (?p :nope/undeclared ?x))\n");
    for at in 1..=20 {
        chain.push_str(&format!(
            "(concept (?p :app/c{at} {{:x ?x}}) (?p :app/c{} {{:x ?x}}))\n",
            at - 1
        ));
    }
    let cheap = format!("{chain}{}", named_last(50, 30)).replace(
        "#{[?k1 ?v1] [?k2 ?v2] [:id ?i] ... ?r}",
        "#{[:id ?i] [?k1 ?v1] [?k2 ?v2] ... ?r}",
    );
    let unused = format!(
        "(deduce {{:when #{{(expand (app/unused ?x \"{}\"))}} \
         :assert #{{(syntax (assert (app:x :app/unused true)))}} :name :app/unused}})\n",
        "b".repeat(1_000_000)
    );
    let (control, control_took) = timed(|| form_refusals(&cheap));
    let (with, with_took) = timed(|| form_refusals(&format!("{unused}{cheap}")));
    assert_eq!(control?.len(), 21);
    assert_eq!(with?.len(), 21);
    assert!(
        near(with_took, control_took, 3),
        "{with_took:?} against {control_took:?}"
    );
    Ok(())
}

/// What the older spelling's rules gave is kept, by the rules in force,
/// and given again in a later pass of a check form by form, burning and
/// costing nothing: a warning whose set pattern burns much, asked about
/// by sixty selects beside a chain of thirty refused concepts, adds little
/// to the check without the warning. Tried again in every pass, it cost
/// passes times forms.
#[dialog_common::test]
fn it_tries_an_older_rule_once_however_many_passes() -> Result<()> {
    let mut chain = String::from("(concept (?p :app/c0 {:x ?x}) (?p :nope/undeclared ?x))\n");
    for at in 1..=30 {
        chain.push_str(&format!(
            "(concept (?p :app/c{at} {{:x ?x}}) (?p :app/c{} {{:x ?x}}))\n",
            at - 1
        ));
    }
    let selects = (0..60)
        .map(|at| format!("(select (app/t ?e tags: #{{1 2 3 4 5 {}}}))", 100_000 + at))
        .collect::<Vec<_>>()
        .join("\n");
    let concept = "(concept (app/t ?e tags: ?x) (xyz.t ?e tags: ?x))\n";
    let warning = "(rule (warning \"hi\") \
                   (expand (app/t ?e tags: #{?a ?b ?c ?d ?f ?g (:never ?h)})))\n";
    let (control, control_took) = timed(|| form_refusals(&format!("{chain}{concept}{selects}")));
    let (with, with_took) = timed(|| form_refusals(&format!("{chain}{concept}{warning}{selects}")));
    assert_eq!(control?.len(), 31);
    let with = with?;
    assert_eq!(with.len(), 31, "{with:?}");
    assert!(
        near(with_took, control_took, 3),
        "{with_took:?} against {control_took:?}"
    );
    Ok(())
}

/// What a check refused: the forms refused, each by its place in the
/// document; those of them refused for their fuel; what was refused with
/// no place in the document, by what it says; and whether a form was
/// refused as defining what another form defines ([`Error::Twice`]).
struct Refused {
    forms: std::collections::BTreeSet<usize>,
    fuel: std::collections::BTreeSet<usize>,
    unplaced: std::collections::BTreeSet<String>,
    twice: bool,
}

/// What `checked` refused ([`Refused`]). A form is refused for its fuel
/// where it is refused as `Endless` past the fuel of its walk, its form
/// or its document, as the refusal says; `Endless` past the rewrites a
/// form may take, or the size it may grow to, is no refusal for fuel.
fn refused_forms(checked: &dialog_notation::Checked) -> Refused {
    let mut refused = Refused {
        forms: std::collections::BTreeSet::new(),
        fuel: std::collections::BTreeSet::new(),
        unplaced: std::collections::BTreeSet::new(),
        twice: false,
    };
    for diagnostic in checked.refusals() {
        // Every refusal for fuel is made by one of two functions, `spent`
        // in `src/expand.rs` and `Rule::spent` in `src/phase/expand.rs`,
        // and says "fuel"; no other `Endless` does
        // ([`it_says_fuel_in_a_refusal_for_fuel_alone`]).
        let fuel = matches!(&diagnostic.refusal, Some(Error::Endless(endless))
            if endless.past.contains("fuel"));
        refused.twice |= matches!(diagnostic.refusal, Some(Error::Twice(..)));
        match diagnostic.path.first() {
            Some(Segment::Item(at)) => {
                refused.forms.insert(*at);
                if fuel {
                    refused.fuel.insert(*at);
                }
            }
            _ => {
                refused.unplaced.insert(diagnostic.message.clone());
            }
        }
    }
    refused
}

/// The rules the mixed documents use: a concept a padded select reads,
/// the concepts and the costly warnings of the older spelling, a costly
/// set pattern, a rule whose member is named last and one whose member
/// is named first.
const MIXED: &str = r#"(claim (:g/id text) :xyz.g/id)
(concept (app/z ?e v: ?v) (xyz.z ?e v: ?v))
(concept (app/t ?e tags: ?x) (xyz.t ?e tags: ?x))
(rule (warning "hi") (expand (app/t ?e tags: #{?a ?b ?c ?d ?f ?g (:never ?h)})))
(concept (app/u ?e tags: ?x) (xyz.u ?e tags: ?x))
(rule (warning "ho") (expand (app/u ?e tags: #{?a ?b ?c ?d ?f (:never ?h)})))
(deduce {:when   #{(expand (app/slow #{?a ?b ?c ?d ?e ?f (:never ?g)}))}
         :assert #{(syntax (assert (app:x :app/slow true)))}
         :name   :app/slow})
(deduce {:when #{(expand (app/rec ?e #{[?k1 ?v1] [?k2 ?v2] [:id ?i] ... ?r}))}
         :assert #{(syntax (assert (?e :g/id ?i)))} :name :rec})
(deduce {:when #{(expand (app/recf ?e #{[:id ?i] [?k1 ?v1] [?k2 ?v2] ... ?r}))}
         :assert #{(syntax (assert (?e :g/id ?i)))} :name :recf})"#;

/// A select whose form is light, padded with `zeros` zeros: its walks
/// leave most of their grants.
fn light(at: usize, zeros: usize) -> String {
    format!(
        "(select (app/z ?e v: [{at} {}]))",
        vec!["0"; zeros].join(" ")
    )
}

/// A select a costly warning is asked about: it burns past its form's
/// base.
fn heavy(at: usize) -> String {
    format!("(select (app/t ?e tags: #{{1 2 3 4 5 {}}}))", 100_000 + at)
}

/// A select a costlier warning is asked about: it burns several times
/// its form's base, and draws on the pool.
fn heavier(at: usize) -> String {
    format!(
        "(select (app/u ?e tags: #{{1 2 3 4 5 6 {}}}))",
        100_000 + at
    )
}

/// A use of the rule `word` for the entity `at`, against `members`
/// members besides `[:id …]`.
fn record(word: &str, at: usize, members: usize) -> String {
    format!(
        "({word} g:e{at} #{{[:id \"x{at}\"] {}}})",
        (0..members)
            .map(|field| format!("[:f{field} {field}]"))
            .collect::<Vec<_>>()
            .join(" ")
    )
}

/// A chain of `links` concepts, the first reading a relation no claim
/// declares and each after it the one before: each is refused in a pass
/// of its own when checked form by form.
fn refusal_chain(links: usize) -> Vec<String> {
    (0..links)
        .map(|at| match at {
            0 => "(concept (?p :app/c0 {:x ?x}) (?p :nope/undeclared ?x))".to_string(),
            _ => format!(
                "(concept (?p :app/c{at} {{:x ?x}}) (?p :app/c{} {{:x ?x}}))",
                at - 1
            ),
        })
        .collect()
}

/// What checking `text` whole and form by form gave ([`Refused`]).
struct Verdicts {
    whole: Refused,
    forms: Refused,
}

/// What checking `text` whole and form by form gives ([`Verdicts`]).
fn verdicts(text: &str) -> Result<Verdicts> {
    let whole = refused_forms(&check(&mut Analyzer::new()?, text));
    let forms = refused_forms(&check_forms(&mut Analyzer::new()?, text));
    Ok(Verdicts { whole, forms })
}

impl Verdicts {
    /// What breaks the guarantees of a check form by form, if anything:
    /// (a) where the document checked whole is taken, every form is taken
    /// form by form, and nothing is refused with no place either; (c)
    /// where checked whole no form is refused for its fuel, and neither
    /// check refuses a form as defining what another defines, every form
    /// and every refusal with no place refused whole is refused form by
    /// form. Where forms are refused whole for their fuel, or either check
    /// refuses twins, what follows from them may be taken form by form
    /// ([`it_may_take_form_by_form_what_follows_from_a_form_run_dry_whole`],
    /// [`it_may_take_form_by_form_what_follows_from_a_twin`]), so nothing
    /// is asserted of those.
    fn broken(&self) -> Option<String> {
        let taken = |refused: &Refused| refused.forms.is_empty() && refused.unplaced.is_empty();
        if taken(&self.whole) && !taken(&self.forms) {
            return Some(format!(
                "whole took every form, form by form refused {:?} and {:?}",
                self.forms.forms, self.forms.unplaced
            ));
        }
        if self.whole.fuel.is_empty() && !self.whole.twice && !self.forms.twice {
            let lost: Vec<&usize> = self.whole.forms.difference(&self.forms.forms).collect();
            let unplaced: Vec<&String> = self
                .whole
                .unplaced
                .difference(&self.forms.unplaced)
                .collect();
            if !lost.is_empty() || !unplaced.is_empty() {
                return Some(format!(
                    "whole refused none for fuel, neither a twin, form by form took {lost:?} and \
                     {unplaced:?}"
                ));
            }
        }
        None
    }
}

/// Checked form by form, a document checked whole and taken has every
/// form taken: a walk draws its grant first, and gives the pool what it
/// leaves of it, as a walk checked whole leaves it to the document, so
/// the fuel form by form is never less than the document's, and a form's
/// base only adds to it. Thirty light selects, each padded with five
/// thousand zeros, beside a hundred and thirty selects a costly warning
/// is asked about: checked whole every form is taken, and so form by
/// form. Keeping a light form's unused grant in its own account, where
/// no heavy form could use it, twelve selects were refused form by form.
#[dialog_common::test]
fn it_takes_form_by_form_every_form_of_a_document_taken_whole() -> Result<()> {
    let mut text = MIXED.to_string();
    for at in 0..30 {
        text.push('\n');
        text.push_str(&light(at, 5_000));
    }
    for at in 0..130 {
        text.push('\n');
        text.push_str(&heavy(at));
    }
    let found = verdicts(&text)?;
    assert!(found.whole.forms.is_empty(), "{:?}", found.whole.forms);
    assert!(found.broken().is_none(), "{:?}", found.broken());
    Ok(())
}

/// Where the document checked whole is refused, which forms run out of
/// fuel follows the order the walks draw on what the forms share, and
/// checked form by form, where each form has its base too, the order
/// differs: four selects a costlier warning is asked about, nine costly
/// set uses and four light selects. Checked whole, the first select is
/// taken and forms after it refused for their fuel; form by form, the
/// first select runs dry where whole a later one did, and the light
/// selects' surplus goes to another. So a check form by form does not
/// promise to refuse only what the check whole refuses: it promises that
/// a document taken whole has every form taken, and that where no form
/// is refused whole for its fuel and neither check refuses a twin, every
/// form refused whole is refused form by form, neither of which this
/// document tests.
#[dialog_common::test]
fn it_may_refuse_other_forms_form_by_form_in_a_document_refused_whole() -> Result<()> {
    let mut text = String::from(
        "(concept (app/z ?e v: ?v) (xyz.z ?e v: ?v))\n\
         (concept (app/u ?e tags: ?x) (xyz.u ?e tags: ?x))\n\
         (rule (warning \"ho\") (expand (app/u ?e tags: #{?a ?b ?c ?d ?f (:never ?h)})))\n\
         (deduce {:when #{(expand (app/slow #{?a ?b ?c ?d ?e ?f (:never ?g)}))} \
         :assert #{(syntax (assert (app:x :app/slow true)))} :name :app/slow})",
    );
    for at in [102, 104, 105, 130] {
        text.push_str(&format!(
            "\n(select (app/u ?e tags: #{{1 2 3 4 5 6 {}}}))",
            100_000 + at
        ));
    }
    for at in [5, 20, 22, 32, 34, 37, 43, 45, 49] {
        text.push_str(&format!(
            "\n(app/slow #{{1 2 3 4 5 6 7 8 9 10 11 {}}})",
            1000 + at
        ));
    }
    for at in [14, 17, 24, 27] {
        text.push('\n');
        text.push_str(&light(at, 4_000));
    }
    let found = verdicts(&text)?;
    // The first select, the fifth form.
    assert!(
        found.forms.fuel.contains(&4) && !found.whole.forms.contains(&4),
        "whole refused {:?}, form by form {:?}",
        found.whole.forms,
        found.forms.forms
    );
    assert!(
        found.whole.fuel.iter().any(|at| *at > 4),
        "{:?}",
        found.whole.fuel
    );
    Ok(())
}

/// What follows from a form refused whole for its fuel may be taken form
/// by form, where that form is paid from its base: a rule writes a
/// concept, the use of it runs dry checked whole beside twenty costly set
/// uses, and the select of the concept is then refused for a relation no
/// claim declares. Form by form, the use and the select are taken.
#[dialog_common::test]
fn it_may_take_form_by_form_what_follows_from_a_form_run_dry_whole() -> Result<()> {
    let fields = (0..60)
        .map(|at| format!("[:f{at} {at}]"))
        .collect::<Vec<_>>()
        .join(" ");
    let mut text = format!(
        "{SLOW}\n(claim (:memo/text text) :xyz.memo/text)\n\
         (deduce {{:when #{{(expand (app/mk ?name #{{[?k1 ?v1] [?k2 ?v2] [:id ?i] ... ?r}}))}} \
         :assert #{{(syntax (concept (?t ?name ?x) (?t :memo/text ?x)))}} :name :mk}})\n\
         (app/mk :memo/note #{{[:id \"x\"] {fields}}})\n\
         (select (?t :memo/note ?x))"
    );
    for at in 0..20 {
        text.push_str(&format!(
            "\n(app/slow #{{1 2 3 4 5 6 7 8 9 10 11 {}}})",
            1000 + at
        ));
    }
    let found = verdicts(&text)?;
    let whole = {
        let mut analyzer = Analyzer::new()?;
        check(&mut analyzer, &text)
            .refusals()
            .filter(|diagnostic| diagnostic.path.first() == Some(&Segment::Item(4)))
            .filter_map(|diagnostic| diagnostic.refusal.clone())
            .collect::<Vec<_>>()
    };
    assert!(found.whole.fuel.contains(&3), "{:?}", found.whole.fuel);
    assert!(
        matches!(whole.as_slice(), [Error::Undeclared(relation)] if relation == ":memo/note"),
        "{whole:?}"
    );
    assert!(
        !found.forms.forms.contains(&3) && !found.forms.forms.contains(&4),
        "{:?}",
        found.forms.forms
    );
    assert!(found.broken().is_none(), "{:?}", found.broken());
    Ok(())
}

/// The guarantees of [`it_takes_form_by_form_every_form_of_a_document_taken_whole`]
/// over documents mixed at random: light selects, selects costly and
/// costlier warnings are asked about, uses whose member is named last or
/// first, a chain of refused concepts through the document, a rule
/// defined again halfway, and in some documents costly set uses refused
/// for fuel, forms no rule expands and selects of the refused concepts;
/// in some, the heavy forms come before the light ones, and in some the
/// light ones, with their spare grants, before the heavy. Each seed gives
/// one document, and a failure names its seed, so it can be made again.
/// It asserts (a) and (c) of [`Verdicts::broken`]: the documents taken
/// whole are taken form by form, and where checked whole no form is
/// refused for its fuel and neither check refuses a twin, every form
/// refused whole is refused form by form; its documents seldom leave (c)
/// to assert, which
/// [`it_keeps_form_by_form_what_it_refuses_whole_without_fuel_at_random`]
/// does. That form by form refuses only what whole refuses is not
/// claimed: in a document refused whole, which forms run dry follows the
/// order of the walks
/// ([`it_may_refuse_other_forms_form_by_form_in_a_document_refused_whole`]),
/// and what follows from a form run dry whole may be taken form by form
/// ([`it_may_take_form_by_form_what_follows_from_a_form_run_dry_whole`]).
/// It passes on the head before a walk's unused grant went to the pool
/// as well: only [`it_takes_form_by_form_every_form_of_a_document_taken_whole`]
/// guards that bug.
#[dialog_common::test]
fn it_takes_form_by_form_what_it_takes_whole_at_random() -> Result<()> {
    // A small generator of numbers, so each seed gives one document on
    // every platform.
    struct Numbers(u64);
    impl Numbers {
        fn next(&mut self, below: usize) -> usize {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 % below as u64) as usize
        }
    }
    let document = |seed: u64| {
        let mut numbers = Numbers(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
        let count = 60 + numbers.next(81);
        // A clean document has no form refused for a reason of its own,
        // and few costly ones, so that checked whole it may be taken.
        let clean = numbers.next(3) == 0;
        let bad = !clean && numbers.next(2) == 0;
        let links = match (clean, numbers.next(3)) {
            (true, _) | (false, 0) => 0,
            _ => 2 + numbers.next(8),
        };
        let redefine = numbers.next(3) == 0;
        // The heavy forms first, the light first, or as they come.
        let order = numbers.next(3);
        let mut forms: Vec<(u8, String)> = Vec::new();
        for at in 0..count {
            let pick = match clean {
                true => [0, 0, 0, 0, 1, 1, 3, 3, 3, 9, 9, 10][numbers.next(12)],
                false => numbers.next(12),
            };
            let form = match pick {
                1 if clean => (0, heavy(at)),
                0..=2 => (2, light(at, numbers.next(LIGHT_ZEROS))),
                3 if clean => (1, record("app/recf", at, 20 + numbers.next(45))),
                3 => (0, heavy(at)),
                4..=6 => (0, heavier(at)),
                7 => (1, record("app/rec", at, 20 + numbers.next(45))),
                8 => (1, record("app/recf", at, 20 + numbers.next(45))),
                9 if redefine => (1, format!("(app/dup g:e{at} \"v{at}\")")),
                _ if bad => match numbers.next(3) {
                    0 => (
                        1,
                        format!("(app/slow #{{1 2 3 4 5 6 7 8 9 10 11 {}}})", 1000 + at),
                    ),
                    1 => (1, format!("(app/unruled {at})")),
                    _ => (
                        1,
                        format!("(select (app/c{} ?e x: {at}))", numbers.next(links.max(1))),
                    ),
                },
                _ => (2, light(at, 10)),
            };
            forms.push(form);
        }
        match order {
            0 => forms.sort_by_key(|(rank, _)| *rank),
            1 => forms.sort_by_key(|(rank, _)| std::cmp::Reverse(*rank)),
            _ => {}
        }
        let mut rest: Vec<String> = forms.into_iter().map(|(_, form)| form).collect();
        if redefine {
            let dup = |value: &str| {
                format!(
                    "(deduce {{:when #{{(expand (app/dup ?e ?t))}} \
                     :assert #{{(syntax (assert (?e :g/id \"{value}\")))}} :name :dup}})"
                )
            };
            let middle = rest.len() / 2;
            rest.insert(middle, dup("B"));
            rest.insert(0, dup("A"));
        }
        if links > 0 {
            let chain = refusal_chain(links);
            let step = (rest.len() / chain.len()).max(1);
            for (at, link) in chain.into_iter().enumerate().rev() {
                rest.insert((at * step).min(rest.len()), link);
            }
        }
        let mut text = MIXED.to_string();
        for form in rest {
            text.push('\n');
            text.push_str(&form);
        }
        text
    };
    let mut taken = 0;
    for seed in SEEDS {
        let found = verdicts(&document(*seed))?;
        if found.whole.forms.is_empty() && found.whole.unplaced.is_empty() {
            taken += 1;
        }
        assert!(
            found.broken().is_none(),
            "seed {seed}: {:?}",
            found.broken()
        );
    }
    assert!(taken >= 4, "{taken} documents taken whole");
    Ok(())
}

/// The most zeros a light select of the random documents is padded with.
const LIGHT_ZEROS: usize = 1_500;

/// The seeds of the random documents: of the first forty, all of which
/// keep the guarantees, eight of the quickest to check, four of them
/// documents taken whole (1, 13, 24 and 28) and four refused.
const SEEDS: &[u64] = &[1, 6, 10, 13, 22, 24, 28, 40];

/// The numbers a check form by form gives its forms and rules are its
/// own, on whatever thread it runs: an analyzer that checked a document
/// form by form on one thread, moved to another, checks a document there
/// that defines another rule of the same shape, under a word of its own
/// (a word has one definition, so the first word's stays in force), and
/// the form there expands by the new rule.
/// Numbered per thread, each thread's first check was the first, and a
/// number kept from the first thread's could be taken for another text.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
fn it_numbers_a_check_form_by_form_apart_on_any_thread() -> Result<()> {
    let rule = |word: &str, value: &str| {
        format!(
            "(claim (:g/id text) :xyz.g/id)\n\
             (deduce {{:when #{{(expand ({word} ?e ?t))}} \
             :assert #{{(syntax (assert (?e :g/id \"{value}\")))}} :name :doc}})\n\
             ({word} g:e1 \"orig\")"
        )
    };
    let mut analyzer = Analyzer::new()?;
    let first = check_forms(&mut analyzer, &rule("app/doc", "FIRST"));
    assert_eq!(first.refusals().count(), 0);
    let analyzed = std::thread::spawn(move || {
        let checked = check_forms(&mut analyzer, &rule("app/doc2", "SECOND"));
        (
            checked.refusals().count(),
            checked
                .analyzed()
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join("\n"),
        )
    })
    .join()
    .map_err(|_| anyhow::anyhow!("the second thread panicked"))?;
    assert_eq!(analyzed.0, 0);
    assert!(
        analyzed.1.contains("SECOND") && !analyzed.1.contains("FIRST"),
        "{}",
        analyzed.1
    );
    Ok(())
}

/// What follows from a twin may be taken form by form: two forms that
/// define one name are both refused, and checked form by form the
/// document is checked again without them, so a form refused whole
/// because the first of them stood is taken. A rule reads `list/count`
/// as an attribute's, and the document declares it a concept after,
/// twice: checked whole the rule is refused, and the second
/// declaration as a twin; form by form, both declarations are refused
/// as twins, and the rule is taken.
#[dialog_common::test]
fn it_may_take_form_by_form_what_follows_from_a_twin() -> Result<()> {
    let text = "(rule (syntax (concept (?name ?t name: ?x) \
                (xyz.list/name of: ?t is: ?x as: :text cardinality: :one))) \
                (expand (list-kind ?name)))\n\
                (list-kind list)\n\
                (rule (syntax (concept (?name ?t is: ?x) \
                (xyz.list/count of: ?t is: ?x as: :text cardinality: :one))) \
                (expand (count-kind ?name)))\n\
                (rule (xyz.out ?t v: ?x) (list/count ?t ?x))\n\
                (count-kind list/count)\n\
                (count-kind list/count)";
    let whole = {
        let mut analyzer = Analyzer::new()?;
        check(&mut analyzer, text)
            .refusals()
            .filter_map(|diagnostic| match diagnostic.path.first() {
                Some(Segment::Item(at)) => Some((*at, diagnostic.refusal.clone())),
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    let forms = {
        let mut analyzer = Analyzer::new()?;
        check_forms(&mut analyzer, text)
            .refusals()
            .filter_map(|diagnostic| match diagnostic.path.first() {
                Some(Segment::Item(at)) => Some((*at, diagnostic.refusal.clone())),
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    assert!(
        whole.iter().any(|(at, refusal)| *at == 3
            && matches!(refusal, Some(Error::Refused(why)) if why.contains("list/count")))
            && whole
                .iter()
                .any(|(at, refusal)| *at == 5 && matches!(refusal, Some(Error::Twice(..)))),
        "{whole:?}"
    );
    assert!(
        !forms.iter().any(|(at, _)| *at == 3)
            && [4, 5].iter().all(|form| {
                forms
                    .iter()
                    .any(|(at, refusal)| at == form && matches!(refusal, Some(Error::Twice(..))))
            }),
        "{forms:?}"
    );
    Ok(())
}

/// A twin recorded checked form by form may end as another refusal
/// checked whole, and still lift what follows from it: the document of
/// [`it_may_take_form_by_form_what_follows_from_a_twin`] with a last form
/// declaring a concept named as the second declaration's word. Checked
/// whole, the second declaration is refused as `Ambiguous` and no form as
/// a twin, while the rule reading `list/count` is refused; form by form,
/// the declarations are refused as twins and the rule is taken.
#[dialog_common::test]
fn it_may_take_form_by_form_what_follows_from_a_twin_refused_otherwise_whole() -> Result<()> {
    let text = "(rule (syntax (concept (?name ?t name: ?x) \
                (xyz.list/name of: ?t is: ?x as: :text cardinality: :one))) \
                (expand (list-kind ?name)))\n\
                (list-kind list)\n\
                (rule (syntax (concept (?name ?t is: ?x) \
                (xyz.list/count of: ?t is: ?x as: :text cardinality: :one))) \
                (expand (count-kind ?name)))\n\
                (rule (xyz.out ?t v: ?x) (list/count ?t ?x))\n\
                (count-kind list/count)\n\
                (count-kind list/count)\n\
                (list-kind count-kind)";
    let placed = |checked: &dialog_notation::Checked| {
        checked
            .refusals()
            .filter_map(|diagnostic| match diagnostic.path.first() {
                Some(Segment::Item(at)) => Some((*at, diagnostic.refusal.clone())),
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    let whole = placed(&check(&mut Analyzer::new()?, text));
    let forms = placed(&check_forms(&mut Analyzer::new()?, text));
    assert!(
        whole.iter().any(|(at, refusal)| *at == 3
            && matches!(refusal, Some(Error::Refused(why)) if why.contains("list/count")))
            && whole
                .iter()
                .any(|(at, refusal)| *at == 5 && matches!(refusal, Some(Error::Ambiguous(..))))
            && !whole
                .iter()
                .any(|(_, refusal)| matches!(refusal, Some(Error::Twice(..)))),
        "{whole:?}"
    );
    assert!(
        !forms.iter().any(|(at, _)| *at == 3)
            && [4, 5].iter().all(|form| {
                forms
                    .iter()
                    .any(|(at, refusal)| at == form && matches!(refusal, Some(Error::Twice(..))))
            }),
        "{forms:?}"
    );
    Ok(())
}

/// A refusal for fuel says "fuel", and the other `Endless` refusals
/// this test reaches do not: what [`refused_forms`] tells them apart by,
/// kept by a test so that a rewording breaks it rather than misreads a
/// refusal. Each wording of the two `spent` functions is pinned: a walk
/// of a form past its own fuel, the document's fuel spent by earlier
/// forms, and a form's base and the shared pool spent checked form by
/// form, each for the agreed spelling's rules and for the older's. So are
/// a form past its rewrites, past the syntax nodes it may grow to, and,
/// in the older spelling, past its steps and its parts. An expansion past
/// the depth a tree may nest is not pinned: no small document reaches it
/// before its steps.
#[dialog_common::test]
fn it_says_fuel_in_a_refusal_for_fuel_alone() -> Result<()> {
    let pasts = |text: &str, forms: bool| -> Result<Vec<String>> {
        let mut analyzer = Analyzer::new()?;
        let checked = match forms {
            true => check_forms(&mut analyzer, text),
            false => check(&mut analyzer, text),
        };
        Ok(checked
            .refusals()
            .filter_map(|diagnostic| match &diagnostic.refusal {
                Some(Error::Endless(endless)) => Some(endless.past.clone()),
                _ => None,
            })
            .collect())
    };
    let slow = |count: usize| {
        (0..count)
            .map(|at| format!("(app/slow #{{1 2 3 4 5 6 7 8 9 10 11 {}}})", 1000 + at))
            .collect::<Vec<_>>()
            .join("\n")
    };
    let older = "(rule (warning \"hi\") \
                 (expand (old/slow #{?a ?b ?c ?d ?e ?f (:never ?g)})))";
    let old = |count: usize| {
        (0..count)
            .map(|at| {
                format!(
                    "(select (old/slow #{{1 2 3 4 5 6 7 8 9 10 11 12 {}}}))",
                    1000 + at
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
    };
    let fuel = [
        (
            format!("{SLOW}\n{}", slow(1)),
            false,
            "units of fuel the rules about syntax may burn on one walk",
        ),
        (
            format!("{SLOW}\n{}", slow(30)),
            false,
            "fuel the rules about syntax of a document of this size",
        ),
        (
            format!("{SLOW}\n{}", slow(30)),
            true,
            "fuel one form of a document checked form by form",
        ),
        (
            format!("{older}\n{}", old(1)),
            false,
            "units of fuel the rules about syntax may burn on one form",
        ),
        (
            format!("{older}\n{}", old(30)),
            false,
            "fuel the rules about syntax of a document of this size",
        ),
        (
            format!("{older}\n{}", old(30)),
            true,
            "fuel one form of a document checked form by form",
        ),
    ];
    for (text, forms, wording) in &fuel {
        let pasts = pasts(text, *forms)?;
        assert!(
            pasts.iter().any(|past| past.contains(wording))
                && pasts.iter().all(|past| past.contains("fuel")),
            "{wording}: {pasts:?}"
        );
    }
    let other = [
        (
            "(deduce {:when #{(expand (app/loop ?x))} \
             :assert #{(syntax (app/loop (?x)))} :name :loop})\n(app/loop 1)",
            "rewrites",
        ),
        (
            "(deduce {:when #{(expand (app/grow ?x))} \
             :assert #{(syntax (app/grow [?x ?x]))} :name :grow})\n(app/grow 1)",
            "syntax nodes",
        ),
        (
            "(rule (syntax (old/s [?x])) (expand (old/s ?x)))\n(select (old/s 1))",
            "steps",
        ),
        (
            "(rule (syntax (old/g [?x ?x])) (expand (old/g ?x)))\n(select (old/g 1))",
            "parts",
        ),
    ];
    for (text, wording) in other {
        let pasts = pasts(text, false)?;
        assert!(
            matches!(pasts.as_slice(), [past] if past.contains(wording) && !past.contains("fuel")),
            "{wording}: {pasts:?}"
        );
    }
    Ok(())
}

/// (c) of [`Verdicts::broken`] over documents refused whole for reasons
/// other than fuel, mixed at random with no costly form: light selects,
/// uses whose member is named first, forms no rule expands, selects of a
/// chain of refused concepts, a two-rule cycle, a rule that loops past
/// its steps, a rule defined again halfway, selects of a relation no
/// claim declares, and in some documents twin concepts and a rule that
/// reads a relation a later form declares a concept (which a twin's skip
/// lifts), and in some a word a macro declares a concept by, declared a
/// concept of its own by another macro, whose twin ends checked whole as
/// another refusal. (c) is asserted where neither check refuses a twin.
/// Each seed gives one document, and a failure names its seed.
#[dialog_common::test]
fn it_keeps_form_by_form_what_it_refuses_whole_without_fuel_at_random() -> Result<()> {
    struct Numbers(u64);
    impl Numbers {
        fn next(&mut self, below: usize) -> usize {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 % below as u64) as usize
        }
    }
    const KIND: &str = "(rule (syntax (concept (?name ?t name: ?x) \
        (xyz.list/name of: ?t is: ?x as: :text cardinality: :one))) \
        (expand (list-kind ?name)))\n(list-kind list)\n\
        (rule (syntax (concept (?name ?t is: ?x) \
        (xyz.list/count of: ?t is: ?x as: :text cardinality: :one))) \
        (expand (count-kind ?name)))";
    let document = |seed: u64| {
        let mut numbers = Numbers(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
        let count = 20 + numbers.next(60);
        let links = match numbers.next(3) {
            0 => 0,
            _ => 2 + numbers.next(6),
        };
        let redefine = numbers.next(2) == 0;
        let twice = numbers.next(2) == 0;
        let misread = numbers.next(2) == 0;
        let steps = numbers.next(3) == 0;
        // A word a macro declares a concept by, declared a concept of its
        // own by another macro: a twin recorded, which may end as another
        // refusal.
        let shadow = numbers.next(3) == 0;
        let mut rest: Vec<String> = Vec::new();
        for at in 0..count {
            let form = match numbers.next(14) {
                0..=3 => light(at, numbers.next(200)),
                4 => record("app/recf", at, 5 + numbers.next(20)),
                5 => format!("(app/unruled {at})"),
                6 => format!("(select (app/c{} ?e x: {at}))", numbers.next(links.max(1))),
                7 if redefine => format!("(app/dup g:e{at} \"v{at}\")"),
                8 if twice => format!("(select (app/q ?e v: {at}))"),
                9 if twice => format!("(select (app/q ?e w: {at}))"),
                10 if misread => "(rule (xyz.out ?t v: ?x) (list/count ?t ?x))".to_string(),
                11 if steps => format!("(app/loop {at})"),
                12 if numbers.next(2) == 0 => format!("(select (app/nothere ?e v: {at}))"),
                12 => format!("(app/cyc {at})"),
                _ => light(at, 10),
            };
            rest.push(form);
        }
        if redefine {
            let dup = |value: &str| {
                format!(
                    "(deduce {{:when #{{(expand (app/dup ?e ?t))}} \
                     :assert #{{(syntax (assert (?e :g/id \"{value}\")))}} :name :dup}})"
                )
            };
            let middle = rest.len() / 2;
            rest.insert(middle, dup("B"));
            rest.insert(0, dup("A"));
        }
        if twice {
            let concept = "(concept (app/q ?e v: ?v) (xyz.q ?e v: ?v))".to_string();
            let at = numbers.next(rest.len() + 1);
            rest.insert(at, concept.clone());
            let at = numbers.next(rest.len() + 1);
            rest.insert(at, concept);
        }
        if misread {
            for _ in 0..1 + numbers.next(2) {
                let at = numbers.next(rest.len() + 1);
                rest.insert(at, "(count-kind list/count)".to_string());
            }
        }
        if shadow {
            for form in [
                "(rule (xyz.out ?t v: ?x) (list/count ?t ?x))",
                "(count-kind list/count)",
                "(count-kind list/count)",
                "(list-kind count-kind)",
            ] {
                let at = numbers.next(rest.len() + 1);
                rest.insert(at, form.to_string());
            }
        }
        rest.insert(
            0,
            "(deduce {:when #{(expand (app/cyc ?x))} :assert #{(syntax (app/cyd ?x))} \
             :name :cyc})\n(deduce {:when #{(expand (app/cyd ?x))} \
             :assert #{(syntax (app/cyc ?x))} :name :cyd})"
                .to_string(),
        );
        if steps {
            rest.insert(
                0,
                "(deduce {:when #{(expand (app/loop ?x))} \
                 :assert #{(syntax (app/loop (?x)))} :name :loop})"
                    .to_string(),
            );
        }
        if links > 0 {
            let chain = refusal_chain(links);
            let step = (rest.len() / chain.len()).max(1);
            for (at, link) in chain.into_iter().enumerate().rev() {
                rest.insert((at * step).min(rest.len()), link);
            }
        }
        let mut text = MIXED.to_string();
        if misread || shadow {
            text.push('\n');
            text.push_str(KIND);
        }
        for form in rest {
            text.push('\n');
            text.push_str(&form);
        }
        text
    };
    let mut kept = 0;
    for seed in 1..=WITHOUT_FUEL_SEEDS {
        let found = verdicts(&document(seed))?;
        if found.whole.fuel.is_empty()
            && !found.whole.twice
            && !found.forms.twice
            && !found.whole.forms.is_empty()
        {
            kept += 1;
        }
        assert!(
            found.broken().is_none(),
            "seed {seed}: {:?}",
            found.broken()
        );
    }
    assert!(
        kept >= 10,
        "{kept} documents refused whole for no fuel and no twin"
    );
    Ok(())
}

/// How many seeds the documents refused whole without fuel are made of:
/// of the forty, seventeen are refused whole with no refusal for fuel and
/// no twin in either check, which (c) is asserted of; twenty-one have a
/// twin refused whole, and two a twin recorded form by form alone.
const WITHOUT_FUEL_SEEDS: u64 = 40;
