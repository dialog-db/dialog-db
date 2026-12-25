//! A rule about syntax whose match or fill costs more than any check
//! has time for is refused as an expansion that does not end, naming the
//! rule, instead of running on (the milestone "Macros as data", delivery
//! (a): a peer's looping macro is refused at each use).
//!
//! A set pattern parts a set in one pass, so it is no longer what costs:
//! a pattern that would have been tried every way, `#{?a ?b}`, is refused
//! where its rule is defined
//! ([`it_refuses_where_it_is_defined_a_set_pattern_that_was_tried_every_way`]).
//! What costs here is a map pattern that looks for many keys a form's
//! map does not have: every one is compared with every key the map has
//! ([`absent`]).
//!
//! Some tests here guard against refusing too much and pass on the
//! code before the bound as well: they assert that a document is taken,
//! or refused for no rule expanding it, never `Endless`.
//! `it_takes_a_match_within_its_budget_as_one_that_does_not_apply`,
//! `it_takes_many_uses_of_a_macro_of_many_conclusions`,
//! `it_takes_no_work_for_a_large_rule_at_forms_it_does_not_fit`,
//! `it_takes_many_uses_of_a_set_pattern_whichever_part_is_written_first`,
//! `it_parts_a_set_of_large_members_in_one_pass` and
//! `it_fills_a_repeat_and_a_written_set_in_linear_work` are these; the
//! last took about a hundred seconds before filling was made linear.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::compiler::{check, check_forms};
use dialog_notation::{Analyzer, Error, Segment};
use dialog_query::SetPatternError;

/// How many keys a costly rule looks for that no form here has.
const ABSENT: usize = 2_000;

/// `count` entries of a map pattern, each a key no form here has, marked
/// as one it may leave out. Such a key is found missing once it has been
/// compared with every key the map has, so a pattern of these against a
/// map of `n` entries burns `count` times `n` comparisons.
fn absent(count: usize) -> String {
    (0..count)
        .map(|at| format!(":p{at} (option _)"))
        .collect::<Vec<_>>()
        .join(" ")
}

/// `count` entries of a map, `tag` under the first of them, which tells
/// two maps of one size apart.
fn fields(count: usize, tag: usize) -> String {
    (0..count)
        .map(|at| match at {
            0 => format!(":f0 {tag}"),
            _ => format!(":f{at} {at}"),
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// A macro whose pattern looks for [`ABSENT`] keys no form has, and then
/// for one under which no form has what it wants, so it never applies:
/// against a map of `n` entries it compares every key it looks for with
/// each of them before it fails.
fn slow_rule() -> String {
    format!(
        "(deduce {{:when   #{{(?form :syntax/form `(app/slow {{{} :never (no ?g) ... _}}))}}
         :assert #{{(?form :syntax/expansion* `(assert (app:x :app/slow true)))}}
         :name   :app/slow}})",
        absent(ABSENT)
    )
}

/// The entries of the map a costly use holds: a walk of it burns more
/// than a walk may.
const SLOW: usize = 600;

/// A use of [`slow_rule`] that costs more than a walk may burn, told
/// apart from the others by `tag`.
fn slow(tag: usize) -> String {
    format!("(app/slow {{{}}})", fields(SLOW, tag))
}

/// The refusals a check of `text` gives, each the error it is.
fn refusals(text: &str) -> Result<Vec<Error>> {
    let analyzer = Analyzer::new()?;
    let checked = check(&analyzer, text);
    Ok(checked
        .refusals()
        .filter_map(|diagnostic| diagnostic.refusal.clone())
        .collect())
}

/// A rule about syntax whose pattern is `#{…}` with the members it takes
/// written in `pattern`, under the word `word`.
fn set_rule(word: &str, pattern: &str) -> String {
    format!(
        "(deduce {{:when #{{(?form :syntax/form `({word} #{{{pattern}}}))}} \
         :assert #{{(?form :syntax/expansion* `(assert (app:x :{word} true)))}} :name :{word}}})"
    )
}

/// A set pattern whose parts were tried every way against a set's
/// members, four million ways for six variables against twelve members,
/// is refused where its rule is defined: a part that takes a member by a
/// variable is written after `...`, and two such parts do not say which
/// of them holds a member. No use of it is matched at all, so none is
/// refused as `Endless`: each is a form no rule expands.
#[dialog_common::test]
fn it_refuses_where_it_is_defined_a_set_pattern_that_was_tried_every_way() -> Result<()> {
    for pattern in [
        "?a ?b ?c ?d ?e ?f (:never ?g)",
        "?a ?b",
        "[?k1 ?v1] [?k2 ?v2] [:id ?i] ... ?r",
        "?a ?b ?c ?d \"zz-never\"",
        "... ?a ... ?b \"zz-never\"",
    ] {
        let refused = refusals(&format!(
            "{}\n(app/tried #{{1 2 3 4 5 6 7 8 9 10 11 12}})",
            set_rule("app/tried", pattern)
        ))?;
        assert!(
            matches!(
                refused.as_slice(),
                [
                    Error::SetPattern(
                        _,
                        SetPatternError::VariablePart { .. }
                            | SetPatternError::EqualSpecificity { .. }
                    ),
                    Error::Unknown(_)
                ]
            ),
            "{pattern}: {refused:?}"
        );
    }
    Ok(())
}

/// A match that costs more than a walk may burn is refused as `Endless`,
/// naming the rule, once its budget is spent, and the check returns.
#[dialog_common::test]
fn it_refuses_a_match_past_its_budget_naming_the_rule() -> Result<()> {
    let refused = refusals(&format!("{}\n{}", slow_rule(), slow(0)))?;
    assert!(
        matches!(refused.as_slice(), [Error::Endless(endless)]
            if endless.through == ["app/slow"] && endless.past.contains("comparing a map's keys")),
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

/// A set of few but large members is parted in one pass, each member
/// asked of each part once: twelve lists of a thousand numbers each,
/// against a pattern of a run and a part none of them fits, burn far
/// less than a walk may, and the form is one no rule expands. Tried
/// every way, the same members were refused as `Endless`.
#[dialog_common::test]
fn it_parts_a_set_of_large_members_in_one_pass() -> Result<()> {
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
    let refused = refusals(&format!(
        "{}\n(app/large #{{{members}}})",
        set_rule("app/large", "... [?at ?list] (:never 1)")
    ))?;
    assert!(
        matches!(refused.as_slice(), [Error::Unknown(_)]),
        "{:?}",
        refused
            .iter()
            .map(|error| error.to_string().chars().take(200).collect::<String>())
            .collect::<Vec<_>>()
    );
    Ok(())
}

/// What a match walks is paid for, not only the members it asks: a
/// member pattern of 2,000 parts under a key that may be left out, asked
/// of 3,000 members that leave it out and do not fit is refused as `Endless` once its work is spent; it does not run on
/// (it ran for 6 seconds when only tries were counted).
#[dialog_common::test]
fn it_refuses_a_match_whose_pattern_costs_past_its_work() -> Result<()> {
    let fields = vec!["_"; 2000].join(" ");
    let wide = format!(
        r#"(deduce {{:when   #{{(?form :syntax/form `(app/wide #{{... ?a ... {{:k (option [{fields}])}}}}))}}
         :assert #{{(?form :syntax/expansion* `(assert (app:x :app/wide true)))}}
         :name   :app/wide}})"#
    );
    let members = (1..=3000)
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
/// compares every key with every other. The comparisons are paid for, so
/// the form is refused as `Endless` once its work is spent (it ran for 3
/// to 15 seconds when only the pattern's and the member's parts were
/// counted).
#[dialog_common::test]
fn it_refuses_a_set_of_map_matches_whose_key_comparisons_cost_past_its_work() -> Result<()> {
    let keys = (0..1500)
        .map(|n| format!(":k{n} (option _)"))
        .collect::<Vec<_>>()
        .join(" ");
    let rule = format!(
        r#"(deduce {{:when   #{{(?form :syntax/form `(app/a #{{... ?a ... {{{keys}}}}}))}}
         :assert #{{(?form :syntax/expansion* `(assert (app:x :app/a true)))}}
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

/// The forms of a document are bounded together, by its size: a use of
/// a costly rule repeated through a document spends little more than one
/// use does, and each use is refused as `Endless`. Bounded form by form
/// alone, forty uses ran for 28 seconds.
#[dialog_common::test]
fn it_bounds_the_work_of_a_documents_forms_together() -> Result<()> {
    let uses = vec![slow(0); 40].join("\n");
    let refused = refusals(&format!("{}\n{uses}", slow_rule()))?;
    assert_eq!(refused.len(), 40, "{}", refused.len());
    assert!(
        refused
            .iter()
            .all(|error| matches!(error, Error::Endless(_)))
    );
    Ok(())
}

/// Against a map of seven entries the same pattern fails within its
/// budget: the rule does not apply, and the form is refused as any form
/// no rule expands is, not as one whose expansion does not end.
#[dialog_common::test]
fn it_takes_a_match_within_its_budget_as_one_that_does_not_apply() -> Result<()> {
    let refused = refusals(&format!("{}\n(app/slow {{{}}})", slow_rule(), fields(7, 0)))?;
    assert!(
        matches!(refused.as_slice(), [Error::Unknown(_)]),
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
        .map(|at| format!("(?form :syntax/expansion* `(assert (?e :g/f{at} ?t)))"))
        .collect::<Vec<_>>()
        .join(" ");
    let rule = format!(
        "(deduce {{:when #{{(?form :syntax/form `(app/ent ?e ?t))}} :assert #{{{conclusions}}} :name :ent}})"
    );
    let uses = (0..uses)
        .map(|at| format!("(app/ent g:e{at} \"t\")"))
        .collect::<Vec<_>>()
        .join("\n");
    format!("{claims}\n{rule}\n{uses}")
}

/// A macro of many conclusions is never refused for its budget, however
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
        "(deduce {{:when #{{(?form :syntax/form `(app/big [{zeros}]))}} \
         :assert #{{(?form :syntax/expansion* `(assert (app:x :app/big true)))}} :name :app/big}})"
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

/// A set pattern costs the same whichever of its parts is written first,
/// so a document may use it a thousand times either way: `#{... [:id ?i]
/// ... ?r}` and `#{... ?r ... [:id ?i]}` against sixty-one members. Tried in the
/// order written, the member named last was found after every way to
/// take the others, sixty times as much work a use.
#[dialog_common::test]
fn it_takes_many_uses_of_a_set_pattern_whichever_part_is_written_first() -> Result<()> {
    for pattern in ["... [:id ?i] ... ?r", "... ?r ... [:id ?i]"] {
        let rule = format!(
            "(deduce {{:when #{{(?form :syntax/form `(app/rec ?e #{{{pattern}}}))}} \
             :assert #{{(?form :syntax/expansion* `(assert (?e :g/id #{{... ?i}})))}} :name :rec}})"
        );
        let fields = (0..60)
            .map(|at| format!("[:f{at} {at}]"))
            .collect::<Vec<_>>()
            .join(" ");
        let uses = (0..1000)
            .map(|at| format!("(app/rec g:e{at} #{{[:id \"x{at}\"] {fields}}})"))
            .collect::<Vec<_>>()
            .join("\n");
        let refused = refusals(&format!("(claim (:g/id any) :xyz.g/id)\n{rule}\n{uses}"))?;
        assert!(
            refused.is_empty(),
            "{pattern}: {:?}",
            refused.iter().take(2).collect::<Vec<_>>()
        );
    }
    Ok(())
}

/// A part is paid for by its size, a long string by its bytes: sixty-four
/// strings of a hundred thousand bytes, each compared with a string of
/// the pattern as long, are refused as `Endless` at once. Counted as one
/// part each, they were compared in full and taken.
#[dialog_common::test]
fn it_refuses_a_set_match_comparing_long_strings_past_its_work() -> Result<()> {
    let long = "a".repeat(100_000);
    let rule = set_rule("app/s", &format!("... ?a \"{long}zz-never\""));
    let members = (0..64)
        .map(|at| format!("\"{long}{at}\""))
        .collect::<Vec<_>>()
        .join(" ");
    let refused = refusals(&format!("{rule}\n(app/s #{{{members}}})"))?;
    assert!(
        matches!(refused.as_slice(), [Error::Endless(endless)] if endless.through == ["app/s"]),
        "{:?}",
        refused
            .iter()
            .map(|error| error
                .to_string()
                .chars()
                .rev()
                .take(160)
                .collect::<String>())
            .collect::<Vec<_>>()
    );
    Ok(())
}

/// Every step of a match burns budget, the turns of a loop over a member
/// pattern's parts among them: a member pattern of twenty thousand
/// blanks, asked of each of 2,400 members, is refused as `Endless`.
/// Charged only for each part of the pattern it reached and each try, the
/// match looked over the twenty thousand parts for `...` at every try,
/// uncounted, and the form was taken as one no rule expands.
#[dialog_common::test]
fn it_refuses_a_set_match_whose_member_pattern_is_long_past_its_budget() -> Result<()> {
    let blanks = vec!["_"; 20_000].join(" ");
    let members = (0..2_400)
        .map(|at| format!("[{at}]"))
        .collect::<Vec<_>>()
        .join(" ");
    let refused = refusals(&format!(
        "{}\n(app/t #{{{members}}})",
        set_rule("app/t", &format!("... ?a ... [{blanks}]"))
    ))?;
    assert!(
        matches!(refused.as_slice(), [Error::Endless(endless)]
            if endless.through == ["app/t"] && endless.past.contains("budget")),
        "{:?}",
        refused
            .iter()
            .map(|error| error.to_string().chars().take(200).collect::<String>())
            .collect::<Vec<_>>()
    );
    Ok(())
}

/// Looking at whether a member is a set looks at each of its keys, and
/// burns budget for each: fifty map patterns, `{:k0 (v ?v0)}` and on, each
/// asked of a member that is a set of a hundred thousand members, are
/// refused as `Endless`. Uncounted, each looked over the hundred
/// thousand keys and the form was taken as one no rule expands.
#[dialog_common::test]
fn it_refuses_a_map_pattern_tried_against_a_large_set_past_its_budget() -> Result<()> {
    let members = (0..12)
        .map(|at| format!("[{at}]"))
        .collect::<Vec<_>>()
        .join(" ");
    let large = (0..100_000)
        .map(|at| at.to_string())
        .collect::<Vec<_>>()
        .join(" ");
    let maps = (0..50)
        .map(|at| format!("... {{:k{at} (v ?v{at})}}"))
        .collect::<Vec<_>>()
        .join(" ");
    let refused = refusals(&format!(
        "{}\n(app/b #{{{members} #{{{large}}}}})",
        set_rule("app/b", &format!("... [?a] {maps}"))
    ))?;
    assert!(
        matches!(refused.as_slice(), [Error::Endless(endless)]
            if endless.through == ["app/b"] && endless.past.contains("budget")),
        "{:?}",
        refused
            .iter()
            .map(|error| error.to_string().chars().take(200).collect::<String>())
            .collect::<Vec<_>>()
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
        "(deduce {{:when #{{(?form :syntax/form `(app/q ?big ... ?x))}} \
         :assert #{{(?form :syntax/expansion* `{template})}} :name :app/q}})\n(app/q [{}] {})",
        numbers(big),
        numbers(n)
    )
}

/// Filling a template burns budget as matching does, each part it makes
/// and each tree it copies in: a template that writes a binding of two
/// thousand parts once for each of two thousand items is refused as
/// `Endless` for its budget, before it is made. Unbounded, the fill made
/// its four million parts, and only then was the form refused for its
/// size.
#[dialog_common::test]
fn it_refuses_a_template_whose_fill_burns_past_its_budget() -> Result<()> {
    let refused = refusals(&templated("(app/r ... [?big ?x])", 2_000, 2_000))?;
    assert!(
        matches!(refused.as_slice(), [Error::Endless(endless)]
            if endless.through == ["app/q"] && endless.past.contains("budget")),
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
/// less than a walk's budget, and the form goes on to be refused only as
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

/// The rule `rec`, which takes the `:id` of a map and looks in it for
/// [`ABSENT`] keys no form has: a use of it against a map of `n` entries
/// compares each of those keys with every one of them, and is taken.
fn rec_rule() -> String {
    format!(
        "(deduce {{:when #{{(?form :syntax/form `(app/rec ?e {{:id ?i {}... _}}))}} \
         :assert #{{(?form :syntax/expansion* `(assert (?e :g/id ?i)))}} :name :rec}})",
        looked_for()
    )
}

/// The keys `rec` looks for, as its rule writes them: taken out of a
/// document, its uses are as cheap as uses come.
fn looked_for() -> String {
    format!("{} ", absent(ABSENT))
}

/// A use of [`rec_rule`] for each of `uses` entities, each against a
/// map of `entries` entries besides `:id`: each use burns more than its
/// walk's grant.
fn costly(uses: usize, entries: usize) -> String {
    let uses = (0..uses)
        .map(|at| record("app/rec", at, entries))
        .collect::<Vec<_>>()
        .join("\n");
    format!("(claim (:g/id text) :xyz.g/id)\n{}\n{uses}", rec_rule())
}

/// Whether any of `refused` is a use of `rec` refused as `Endless`.
fn refuses_a_use(refused: &[Error]) -> bool {
    refused.iter().any(
        |error| matches!(error, Error::Endless(endless) if endless.form.starts_with("(app/rec ")),
    )
}

/// A walk is granted budget by the parts of its form, a leaf one part
/// however long: a form holding a string of two million bytes earns the
/// document no more than a short one, so forty uses of a rule that burns
/// more than its grant a walk are refused as `Endless` beside it as
/// without it. Granted by bytes, the string's walks granted the document
/// some thirty million a walk, and every use was taken.
#[dialog_common::test]
fn it_grants_a_long_string_no_more_budget_than_a_short_one() -> Result<()> {
    let long = format!("(app/nop \"{}\")", "a".repeat(2_000_000));
    let refused = refusals(&format!("{long}\n{}", costly(40, B60)))?;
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
/// it makes burns budget as it is made: a body of two thousand premises
/// each naming a list of two thousand parts is refused as `Endless` for
/// its budget. Charged only for what it was given, the formula made its
/// four million parts in full, and only then was the form refused for
/// its size.
#[dialog_common::test]
fn it_refuses_a_bound_formula_whose_output_burns_past_its_budget() -> Result<()> {
    let k = 2_000;
    let zeros = vec!["0"; k].join(" ");
    let premises = (0..k)
        .map(|at| format!("(?p :a/x{at} ?h)"))
        .collect::<Vec<_>>()
        .join(" ");
    let refused = refusals(&format!(
        "(deduce {{:when #{{(?form :syntax/form `(app/bb ?head ?body)) \
         ({{:head ?head :body ?body}} syntax/bound ?out)}} \
         :assert #{{(?form :syntax/expansion* `(assert (app:x :app/bb true)))}} :name :app/bb}})\n\
         (app/bb (?p :app/page {{:html ?h}}) [(?h = [:ul {zeros}]) {premises}])"
    ))?;
    assert!(
        matches!(refused.as_slice(), [Error::Endless(endless)]
            if endless.through == ["app/bb"] && endless.past.contains("budget")),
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

/// Checked form by form, each form has a guaranteed base of budget of its
/// own before it draws on the pool the forms share: five uses of a
/// rule that looks for keys they do not have, each
/// within its base, are taken beside forty forms that drain the pool and
/// are refused for their budget, as the five are alone, and the forty are
/// refused. Under budget the forms shared, the forty spent it, and all
/// five uses were refused.
#[dialog_common::test]
fn it_keeps_each_forms_base_when_checked_form_by_form() -> Result<()> {
    let slow = (0..40)
        .map(|at| slow(1000 + at))
        .collect::<Vec<_>>()
        .join("\n");
    let good = costly(5, B30);
    assert!(form_refusals(&good)?.is_empty());
    let refused = form_refusals(&format!("{}\n{good}\n{slow}", slow_rule()))?;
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
    let analyzer = Analyzer::new()?;
    let checked = check_forms(&analyzer, text);
    Ok(checked
        .refusals()
        .filter_map(|diagnostic| diagnostic.refusal.clone())
        .collect())
}

/// A lone form gets the same verdict checked whole or form by form: a
/// form checked form by form has its own base and the whole pool the
/// forms share, at least what a document of it alone is given. A use of
/// a rule that looks for keys it does not have, against forty entries,
/// burns more than its walks' grants and is taken both ways. Given an
/// eighth of a document's budget and nothing more, it was refused form by
/// form and taken whole.
#[dialog_common::test]
fn it_gives_a_lone_form_one_verdict_checked_whole_or_form_by_form() -> Result<()> {
    let text = costly(1, B60);
    let whole = refusals(&text)?;
    let forms = form_refusals(&text)?;
    assert!(whole.is_empty(), "{whole:?}");
    assert!(forms.is_empty(), "{forms:?}");
    Ok(())
}

/// A macro whose form carries a long string is taken however often a
/// document uses it: each walk may burn budget of its own for the bytes of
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
             (deduce {:when #{(?form :syntax/form `(app/doc ?e ?t))} \
             :assert #{(?form :syntax/expansion* `(assert (?e :g/id ?t)))} :name :doc})\n",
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

/// Checked form by form, a form's budget lasts every pass, and a pass that
/// walks the forms again is given the walks of the one before. A chain
/// of forty concepts, each refused in a pass of its own, beside a
/// hundred uses that each burn more than their grants, is checked in
/// little more time than the same document whose rule looks for none of
/// those keys, whose uses are as cheap as uses come, and every use is taken.
/// With budget given afresh in each pass, every pass burnt it again.
/// The pass loop itself is quadratic in the chain either way
/// ([#1141](https://github.com/dialog-db/dialog-db/issues/1141)).
///
/// The verdict is checked on every platform; the time only natively, as
/// a test in a browser has no clock here, and the native run covers it.
#[dialog_common::test]
fn it_checks_form_by_form_in_one_passs_budget() -> Result<()> {
    let mut chain = String::from("(concept (?p :app/c0 {:x ?x}) (?p :nope/undeclared ?x))\n");
    for at in 1..=40 {
        chain.push_str(&format!(
            "(concept (?p :app/c{at} {{:x ?x}}) (?p :app/c{} {{:x ?x}}))\n",
            at - 1
        ));
    }
    let text = format!("{chain}{}", costly(100, B30));
    let cheap = text.replace(&looked_for(), "");
    #[cfg(not(target_arch = "wasm32"))]
    let start = dialog_common::time::Instant::now();
    let refused = form_refusals(&text)?;
    #[cfg(not(target_arch = "wasm32"))]
    let took = start.elapsed();
    assert!(!refuses_a_use(&refused), "{refused:?}");
    assert_eq!(refused.len(), 41, "{refused:?}");
    #[cfg(not(target_arch = "wasm32"))]
    let start = dialog_common::time::Instant::now();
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
        &analyzer,
        "(claim (:g/id text) :xyz.g/id)\n\
         (deduce {:when #{(?form :syntax/form `(app/doc ?e ?t))} \
         :assert #{(?form :syntax/expansion* `(assert (?e :g/id ?t)))} :name :doc})",
    );
    analyzer.applied(&earlier);
    assert_eq!(earlier.refusals().count(), 0);
    let checked = check_forms(
        &analyzer,
        "(deduce {:when #{(?form :syntax/form `(app/doc ?e ?t))} \
         :assert #{(?form :syntax/expansion* `(assert (?e :g/id \"FROM-Y\")))} :name :doc :x ([1] 2)})\n\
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

/// Checked form by form, a document of many costly forms may be taken
/// where checked whole it is refused: each form has its base, and its
/// walks are taken once a check. The other way round is guarded by
/// [`it_takes_form_by_form_every_form_of_a_document_taken_whole`]. Five
/// uses of a rule that looks for keys it does not have, against forty entries,
/// beside twenty forms refused for their budget: checked whole, the twenty
/// spend the document's budget and all twenty-five are refused; form by
/// form the five are taken.
#[dialog_common::test]
fn it_may_take_form_by_form_what_it_refuses_whole() -> Result<()> {
    let slow = (0..20)
        .map(|at| slow(1000 + at))
        .collect::<Vec<_>>()
        .join("\n");
    let text = format!("{}\n{}\n{slow}", slow_rule(), costly(5, B60));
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
        let start = dialog_common::time::Instant::now();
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
        .map(|at| format!("(?e :t/v ?v{at})"))
        .collect::<Vec<_>>()
        .join(" ");
    let text = format!(
        "(claim (:t/v any) :xyz.t/v)\n(select (?e :t/v \"{}\") {premises})",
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
    let cheap = format!("{chain}{}", costly(50, B30)).replace(&looked_for(), "");
    let unused = format!(
        "(deduce {{:when #{{(?form :syntax/form `(app/unused ?x \"{}\"))}} \
         :assert #{{(?form :syntax/expansion* `(assert (app:x :app/unused true)))}} :name :app/unused}})\n",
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

/// What a check refused: the forms refused, each by its place in the
/// document; those of them refused for their budget; what was refused with
/// no place in the document, by what it says.
struct Refused {
    forms: std::collections::BTreeSet<usize>,
    budget: std::collections::BTreeSet<usize>,
    unplaced: std::collections::BTreeSet<String>,
}

/// What `checked` refused ([`Refused`]). A form is refused for its budget
/// where it is refused as `Endless` past the budget of its walk, its form
/// or its document, as the refusal says; `Endless` past the rewrites a
/// form may take, or the size it may grow to, is no refusal for budget.
fn refused_forms(checked: &dialog_notation::Checked) -> Refused {
    let mut refused = Refused {
        forms: std::collections::BTreeSet::new(),
        budget: std::collections::BTreeSet::new(),
        unplaced: std::collections::BTreeSet::new(),
    };
    for diagnostic in checked.refusals() {
        // Every refusal for budget is made by `Rule::spent` in
        // `src/phase/expand.rs`, and says "budget"; no other `Endless` does
        // ([`it_says_budget_in_a_refusal_for_budget_alone`]).
        let budget = matches!(&diagnostic.refusal, Some(Error::Endless(endless))
            if endless.past.contains("budget"));
        match diagnostic.path.first() {
            Some(Segment::Item(at)) => {
                refused.forms.insert(*at);
                if budget {
                    refused.budget.insert(*at);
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
/// a costly rule that never applies, a rule that looks for many keys a
/// use does not have and one that looks for none.
fn mixed() -> String {
    format!(
        "(claim (:g/id text) :xyz.g/id)\n\
         (claim (:z/v any) :xyz.z/v)\n\
         (concept (?e :app/z {{:v ?v}}) (?e :z/v ?v))\n\
         {}\n{}\n\
         (deduce {{:when #{{(?form :syntax/form `(app/recf ?e {{:id ?i ... _}}))}} \
         :assert #{{(?form :syntax/expansion* `(assert (?e :g/id ?i)))}} :name :recf}})",
        slow_rule(),
        rec_rule()
    )
}

/// A select whose form is light, padded with `zeros` zeros: its walks
/// leave most of their grants.
fn light(at: usize, zeros: usize) -> String {
    format!(
        "(select (?e :app/z {{:v [{at} {}]}}))",
        vec!["0"; zeros].join(" ")
    )
}

/// A use of `rec` against `HEAVY` entries: it burns past its form's
/// base, and is taken.
fn heavy(at: usize) -> String {
    record("app/rec", at, HEAVY)
}

/// A use of `rec` against `HEAVIER` entries: it burns several times its
/// form's base, draws on the pool, and is taken.
fn heavier(at: usize) -> String {
    record("app/rec", at, HEAVIER)
}

/// The entries of a use that burns well within a form's base.
const B30: usize = 12;

/// The entries of a use that burns more than its walk's grant, and less
/// than a form's base.
const B60: usize = 46;

/// The entries of a heavy use besides `:id`: a walk of it burns past a
/// form's base of 524,288.
const HEAVY: usize = 70;

/// The entries of a heavier use besides `:id`: a walk of it burns more
/// than twice a form's base.
const HEAVIER: usize = 165;

/// The entries of the heaviest use a walk still takes: a walk of it
/// burns most of what a walk may, 4,194,304.
const HEAVIEST: usize = 375;

/// A use of the rule `word` for the entity `at`, against a map of
/// `entries` entries besides `:id`.
fn record(word: &str, at: usize, entries: usize) -> String {
    format!("({word} g:e{at} {{:id \"x{at}\" {}}})", fields(entries, at))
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
    let whole = refused_forms(&check(&Analyzer::new()?, text));
    let forms = refused_forms(&check_forms(&Analyzer::new()?, text));
    Ok(Verdicts { whole, forms })
}

impl Verdicts {
    /// What breaks the guarantees of a check form by form, if anything:
    /// (a) where the document checked whole is taken, every form is taken
    /// form by form, and nothing is refused with no place either; (c)
    /// where checked whole no form is refused for its budget, every form and
    /// every refusal with no place refused whole is refused form by form.
    /// Where forms are refused whole for their budget, what follows from
    /// them may be taken form by form
    /// ([`it_may_take_form_by_form_what_follows_from_a_form_run_dry_whole`]),
    /// so nothing is asserted of those.
    fn broken(&self) -> Option<String> {
        let taken = |refused: &Refused| refused.forms.is_empty() && refused.unplaced.is_empty();
        if taken(&self.whole) && !taken(&self.forms) {
            return Some(format!(
                "whole took every form, form by form refused {:?} and {:?}",
                self.forms.forms, self.forms.unplaced
            ));
        }
        if self.whole.budget.is_empty() {
            let lost: Vec<&usize> = self.whole.forms.difference(&self.forms.forms).collect();
            let unplaced: Vec<&String> = self
                .whole
                .unplaced
                .difference(&self.forms.unplaced)
                .collect();
            if !lost.is_empty() || !unplaced.is_empty() {
                return Some(format!(
                    "whole refused none for budget, form by form took {lost:?} and {unplaced:?}"
                ));
            }
        }
        None
    }
}

/// Checked form by form, a document checked whole and taken has every
/// form taken: a walk draws its grant first, and gives the pool what it
/// leaves of it, as a walk checked whole leaves it to the document, so
/// the budget form by form is never less than the document's, and a form's
/// base only adds to it. Fifty-six light selects, each padded with twenty
/// thousand zeros, beside thirteen of the heaviest uses, which each burn
/// most of what a walk may: checked whole every form is taken, and so
/// form by form. The
/// heavy uses burn past their bases and grants 38.7 million together,
/// more than the pool, so form by form they need what the light selects
/// leave: keeping a light form's unused grant in its own account, where
/// no heavy form could use it, two uses were refused form by form
/// (measured 2026-12-21).
#[dialog_common::test]
fn it_takes_form_by_form_every_form_of_a_document_taken_whole() -> Result<()> {
    let mut text = mixed();
    for at in 0..56 {
        text.push('\n');
        text.push_str(&light(at, 20_000));
    }
    for at in 0..13 {
        text.push('\n');
        text.push_str(&record("app/rec", at, HEAVIEST));
    }
    let found = verdicts(&text)?;
    assert!(found.whole.forms.is_empty(), "{:?}", found.whole.forms);
    assert!(found.broken().is_none(), "{:?}", found.broken());
    Ok(())
}

/// What follows from a form refused whole for its budget may be taken form
/// by form, where that form is paid from its base: a rule writes a
/// concept, the use of it runs dry checked whole beside twenty costly set
/// uses, and the select of the concept is then refused for a relation no
/// claim declares. Form by form, the use and the select are taken.
#[dialog_common::test]
fn it_may_take_form_by_form_what_follows_from_a_form_run_dry_whole() -> Result<()> {
    let mut text = format!(
        "{}\n(claim (:memo/text text) :xyz.memo/text)\n\
         (deduce {{:when #{{(?form :syntax/form `(app/mk ?name {{:id ?i {}... _}}))}} \
         :assert #{{(?form :syntax/expansion* `(concept (?t ?name ?x) (?t :memo/text ?x)))}} :name :mk}})\n\
         (app/mk :memo/note {{:id \"x\" {}}})\n\
         (select (?t :memo/note ?x))",
        slow_rule(),
        looked_for(),
        fields(B60, 0)
    );
    for at in 0..20 {
        text.push('\n');
        text.push_str(&slow(1000 + at));
    }
    let found = verdicts(&text)?;
    let whole = {
        let analyzer = Analyzer::new()?;
        check(&analyzer, &text)
            .refusals()
            .filter(|diagnostic| diagnostic.path.first() == Some(&Segment::Item(4)))
            .filter_map(|diagnostic| diagnostic.refusal.clone())
            .collect::<Vec<_>>()
    };
    assert!(found.whole.budget.contains(&3), "{:?}", found.whole.budget);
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
/// over documents mixed at random: light selects, heavy and heavier
/// uses, uses of the rule that looks for no key, a chain of refused
/// concepts through the document, a rule defined again halfway, and in
/// some documents costly uses refused for budget, forms no rule
/// expands and selects of the refused concepts; in some, the heavy forms
/// come before the light ones, and in some the light ones, with their
/// spare grants, before the heavy. Each seed gives one document, and a
/// failure names its seed, so it can be made again. It asserts (a) and
/// (c) of [`Verdicts::broken`]: the documents taken whole are taken form
/// by form, and where checked whole no form is refused for its budget,
/// every form refused whole is refused form by form; its documents
/// seldom leave (c) to assert, which
/// [`it_keeps_form_by_form_what_it_refuses_whole_without_budget_at_random`]
/// does. That form by form refuses only what whole refuses is not
/// claimed: in a document refused whole, which forms run dry follows the
/// order of the walks, and what follows from a form run dry whole may be
/// taken form by form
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
                3 if clean => (1, record("app/recf", at, 4 + numbers.next(44))),
                3 => (0, heavy(at)),
                4..=6 => (0, heavier(at)),
                7 => (1, record("app/rec", at, 4 + numbers.next(44))),
                8 => (1, record("app/recf", at, 4 + numbers.next(44))),
                9 if redefine => (1, format!("(app/dup g:e{at} \"v{at}\")")),
                _ if bad => match numbers.next(3) {
                    0 => (1, slow(1000 + at)),
                    1 => (1, format!("(app/unruled {at})")),
                    _ => (
                        1,
                        format!(
                            "(select (?e :app/c{} {{:x {at}}}))",
                            numbers.next(links.max(1))
                        ),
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
                    "(deduce {{:when #{{(?form :syntax/form `(app/dup ?e ?t))}} \
                     :assert #{{(?form :syntax/expansion* `(assert (?e :g/id \"{value}\")))}} :name :dup}})"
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
        let mut text = mixed();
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
/// documents taken whole (1, 13, 24 and 28, of the five: 39 is the
/// fifth) and four refused.
const SEEDS: &[u64] = &[1, 5, 7, 13, 22, 24, 28, 40];

/// The numbers a check form by form gives its forms and rules are its
/// own, on whatever thread it runs: an analyzer that checked a document
/// form by form on one thread, moved to another, checks a document there
/// that defines the same rule anew, and the rule in force is the new one.
/// Numbered per thread, each thread's first check was the first, and a
/// number kept from the first thread's could be taken for another text.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
fn it_numbers_a_check_form_by_form_apart_on_any_thread() -> Result<()> {
    let rule = |value: &str| {
        format!(
            "(claim (:g/id text) :xyz.g/id)\n\
             (deduce {{:when #{{(?form :syntax/form `(app/doc ?e ?t))}} \
             :assert #{{(?form :syntax/expansion* `(assert (?e :g/id \"{value}\")))}} :name :doc}})\n\
             (app/doc g:e1 \"orig\")"
        )
    };
    let mut analyzer = Analyzer::new()?;
    let first = check_forms(&analyzer, &rule("FIRST"));
    analyzer.applied(&first);
    assert_eq!(first.refusals().count(), 0);
    let analyzed = std::thread::spawn(move || {
        let checked = check_forms(&analyzer, &rule("SECOND"));
        analyzer.applied(&checked);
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

/// A refusal for budget says "budget", and the other `Endless` refusals
/// this test reaches do not: what [`refused_forms`] tells them apart by,
/// kept by a test so that a rewording breaks it rather than misreads a
/// refusal. Each wording of `Rule::spent` is pinned: a walk of a form
/// past its own budget, the document's budget spent by earlier forms, and a
/// form's base and the shared pool spent checked form by form. So are a
/// form past its rewrites and past the syntax nodes it may grow to. An
/// expansion past the depth a tree may nest is not pinned: no small
/// document reaches it before its rewrites.
#[dialog_common::test]
fn it_says_budget_in_a_refusal_for_budget_alone() -> Result<()> {
    let pasts = |text: &str, forms: bool| -> Result<Vec<String>> {
        let analyzer = Analyzer::new()?;
        let checked = match forms {
            true => check_forms(&analyzer, text),
            false => check(&analyzer, text),
        };
        Ok(checked
            .refusals()
            .filter_map(|diagnostic| match &diagnostic.refusal {
                Some(Error::Endless(endless)) => Some(endless.past.clone()),
                _ => None,
            })
            .collect())
    };
    let slows = |count: usize| {
        (0..count)
            .map(|at| slow(1000 + at))
            .collect::<Vec<_>>()
            .join("\n")
    };
    let budget = [
        (
            format!("{}\n{}", slow_rule(), slows(1)),
            false,
            "units of budget the rules about syntax may spend on one walk",
        ),
        (
            format!("{}\n{}", slow_rule(), slows(30)),
            false,
            "budget the rules about syntax of a document of this size",
        ),
        (
            format!("{}\n{}", slow_rule(), slows(30)),
            true,
            "budget one form of a document checked form by form",
        ),
    ];
    for (text, forms, wording) in &budget {
        let pasts = pasts(text, *forms)?;
        assert!(
            pasts.iter().any(|past| past.contains(wording))
                && pasts.iter().all(|past| past.contains("budget")),
            "{wording}: {pasts:?}"
        );
    }
    let other = [
        (
            "(deduce {:when #{(?form :syntax/form `(app/loop ?x))} \
             :assert #{(?form :syntax/expansion* `(app/loop (?x)))} :name :loop})\n(app/loop 1)",
            "rewrites",
        ),
        (
            "(deduce {:when #{(?form :syntax/form `(app/grow ?x))} \
             :assert #{(?form :syntax/expansion* `(app/grow [?x ?x]))} :name :grow})\n(app/grow 1)",
            "syntax nodes",
        ),
    ];
    for (text, wording) in other {
        let pasts = pasts(text, false)?;
        assert!(
            matches!(pasts.as_slice(), [past] if past.contains(wording) && !past.contains("budget")),
            "{wording}: {pasts:?}"
        );
    }
    Ok(())
}

/// (c) of [`Verdicts::broken`] over documents refused whole for reasons
/// other than budget, mixed at random with no costly form: light selects,
/// uses of the rule that looks for no key, forms no rule expands, selects of a
/// chain of refused concepts, a two-rule cycle, a rule that loops past
/// its rewrites, a rule defined again halfway, selects of a relation no
/// claim declares, and in some documents a concept defined twice, read
/// by a field it has and by one it has not. Each seed gives one
/// document, and a failure names its seed.
#[dialog_common::test]
fn it_keeps_form_by_form_what_it_refuses_whole_without_budget_at_random() -> Result<()> {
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
        let count = 20 + numbers.next(60);
        let links = match numbers.next(3) {
            0 => 0,
            _ => 2 + numbers.next(6),
        };
        let redefine = numbers.next(2) == 0;
        let again = numbers.next(2) == 0;
        let steps = numbers.next(3) == 0;
        let mut rest: Vec<String> = Vec::new();
        for at in 0..count {
            let form = match numbers.next(12) {
                0..=3 => light(at, numbers.next(200)),
                4 => record("app/recf", at, 5 + numbers.next(20)),
                5 => format!("(app/unruled {at})"),
                6 => format!(
                    "(select (?e :app/c{} {{:x {at}}}))",
                    numbers.next(links.max(1))
                ),
                7 if redefine => format!("(app/dup g:e{at} \"v{at}\")"),
                8 if again => format!("(select (?e :app/q {{:v {at}}}))"),
                9 if again => format!("(select (?e :app/q {{:w {at}}}))"),
                10 if steps => format!("(app/loop {at})"),
                11 if numbers.next(2) == 0 => format!("(select (?e :app/nothere {{:v {at}}}))"),
                11 => format!("(app/cyc {at})"),
                _ => light(at, 10),
            };
            rest.push(form);
        }
        if redefine {
            let dup = |value: &str| {
                format!(
                    "(deduce {{:when #{{(?form :syntax/form `(app/dup ?e ?t))}} \
                     :assert #{{(?form :syntax/expansion* `(assert (?e :g/id \"{value}\")))}} :name :dup}})"
                )
            };
            let middle = rest.len() / 2;
            rest.insert(middle, dup("B"));
            rest.insert(0, dup("A"));
        }
        if again {
            let concept = "(concept (?e :app/q {:v ?v}) (?e :z/v ?v))".to_string();
            let at = numbers.next(rest.len() + 1);
            rest.insert(at, concept.clone());
            let at = numbers.next(rest.len() + 1);
            rest.insert(at, concept);
        }
        rest.insert(
            0,
            "(deduce {:when #{(?form :syntax/form `(app/cyc ?x))} :assert #{(?form :syntax/expansion* `(app/cyd ?x))} \
             :name :cyc})\n(deduce {:when #{(?form :syntax/form `(app/cyd ?x))} \
             :assert #{(?form :syntax/expansion* `(app/cyc ?x))} :name :cyd})"
                .to_string(),
        );
        if steps {
            rest.insert(
                0,
                "(deduce {:when #{(?form :syntax/form `(app/loop ?x))} \
                 :assert #{(?form :syntax/expansion* `(app/loop (?x)))} :name :loop})"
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
        let mut text = mixed();
        for form in rest {
            text.push('\n');
            text.push_str(&form);
        }
        text
    };
    let mut kept = 0;
    for seed in 1..=WITHOUT_BUDGET_SEEDS {
        let found = verdicts(&document(seed))?;
        if found.whole.budget.is_empty() && !found.whole.forms.is_empty() {
            kept += 1;
        }
        assert!(
            found.broken().is_none(),
            "seed {seed}: {:?}",
            found.broken()
        );
    }
    assert!(
        kept >= KEPT_WITHOUT_BUDGET,
        "{kept} documents refused whole for no budget"
    );
    Ok(())
}

/// How many seeds the documents refused whole without budget are made of.
const WITHOUT_BUDGET_SEEDS: u64 = 40;

/// How many of them at least are refused whole with no refusal for budget,
/// which (c) is asserted of: all forty are (measured 2026-12-21).
const KEPT_WITHOUT_BUDGET: usize = 30;
