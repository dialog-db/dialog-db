//! The two ways rules about syntax are evaluated give the same answers.
//!
//! What a rule about syntax means is what the engine gives for the rule
//! its author wrote (`Eval::Engine`). The inversion (`Eval::Inverted`),
//! which matches each form before the engine is asked, is a way to get
//! the same answer sooner. Here every rule set and every form the tests
//! of the driver have is evaluated both ways, and the two results are
//! compared: whether the rules are accepted, and for each form the forms
//! it comes to, the rules it came through, what was warned of it, or
//! why it is refused, word for word.
//!
//! Where the two differ today the difference is listed in [`GAPS`], by
//! the name of its case and its reason. The test fails where a case
//! differs that the table does not list, and where one it lists no
//! longer differs: the table is the measure of what the engine cannot
//! say yet. Each reason names its entry in
//! `design/macros/engine-gaps.md`.
//!
//! # The cases
//!
//! [`OWN`] holds the cases written here, the smallest rule and form
//! that shows each gap. `fixtures/syntax-differential.json` holds what
//! `tests/syntax_rules_engine.rs` gives the driver, written down by the
//! driver itself:
//!
//! ```text
//! rm -f /tmp/record.jsonl
//! SYNTAX_RECORD=/tmp/record.jsonl SLICE_COUNTS=1 SLICE_RULES=6 SLICE_LATER=1 \
//!   cargo test -p dialog-notation --test syntax_rules_engine
//! ```
//!
//! Each line of that file is one text of rules read, or one list of
//! forms expanded by it, with the name of the test that asked. The
//! fixture is those lines, each distinct pair once, named by its test
//! and its place in it; a text of rules that was expanded is left out
//! where it was only read.
//!
//! A case is named `test#n`; one of its parts is `test#n/rules`, whether
//! the rules are accepted, or `test#n/k`, what form `k` comes to. The
//! table lists a part by its name, or a whole case by the case's name
//! where the rules are accepted one way and refused the other, so that
//! every part of the case differs.

#![allow(deprecated)]

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context, Result};
use dialog_notation::syntax_rules::{Eval, Rules, lower_by};
use dialog_notation::{Syntax, read};
use dialog_peer::helpers::test_session_with_peer;
use serde::Deserialize;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A text of rules and forms expanded by it.
#[derive(Clone, Debug, Deserialize)]
struct Case {
    name: String,
    rules: String,
    forms: Vec<String>,
}

/// The cases written here: for each gap the inventory lists, the
/// smallest rule and form that shows it, and beside each a case the
/// engine does say, so that a gap is seen to be the one thing.
const OWN: &[(&str, &str, &[&str])] = &[
    (
        "rest/last",
        "(deduce (?f :syntax/expansion `(app/list ?first ... ?rest))
           (?f :syntax/form `(app/head ?first ... ?rest)))",
        &["(app/head 1 2 3)", "(app/head 1)"],
    ),
    (
        "rest/part-after",
        "(deduce (?f :syntax/expansion `(app/list ?last ... ?rest))
           (?f :syntax/form `(app/last ... ?rest ?last)))",
        &["(app/last 1 2 3)", "(app/last 1)"],
    ),
    (
        "rest/each-part",
        "(deduce (?f :syntax/expansion `(app/list ... (seen ?x)))
           (?f :syntax/form `(app/each ... ?x)))",
        &["(app/each 1 2 3)", "(app/each)"],
    ),
    (
        "rest/pattern-each-part",
        "(deduce (?f :syntax/expansion `(app/list ... ?x))
           (?f :syntax/form `(app/unwrap ... (seen ?x))))",
        &["(app/unwrap (seen 1) (seen 2))", "(app/unwrap (seen 1) 2)"],
    ),
    (
        "set/one-member-and-rest",
        "(claim (:t/member* any) :app.t/member)
         (deduce (?f :t/member* ?m)
           (?f :syntax/form `(app/set #{?m ... ?others})))
         (deduce (?f :syntax/expansion `(app/members #{... ?all}))
           (?f :syntax/form `(app/set ?any))
           (?f :t/member* (distinct ?all)))",
        &["(app/set #{1 2 3})", "(app/set #{})"],
    ),
    (
        "set/gathered-as-parts",
        "(claim (:t/member* any) :app.t/member)
         (deduce (?f :t/member* ?m)
           (?f :syntax/form `(app/set #{?m ... ?others})))
         (deduce (?f :syntax/expansion `(app/list ... ?all))
           (?f :syntax/form `(app/set ?any))
           (?f :t/member* (distinct ?all)))",
        &["(app/set #{1 2 3})"],
    ),
    (
        "set/rest-read",
        "(deduce (?f :syntax/expansion `(app/pair ?m #{... ?others}))
           (?f :syntax/form `(app/pick #{(first ?m) ... ?others})))",
        &["(app/pick #{(first 1) 2 3})", "(app/pick #{2 3})"],
    ),
    (
        "set/two-members-named",
        "(deduce (?f :syntax/expansion `(app/pair ?a ?b))
           (?f :syntax/form `(app/both #{(left ?a) (right ?b) ... ?others})))",
        &[
            "(app/both #{(left 1) (right 2) 3})",
            "(app/both #{(left 1)})",
        ],
    ),
    (
        "set/all-members-no-rest",
        "(deduce (?f :syntax/expansion `(app/pair ?a ?b))
           (?f :syntax/form `(app/exactly #{(left ?a) (right ?b)})))",
        &[
            "(app/exactly #{(left 1) (right 2)})",
            "(app/exactly #{(right 2) (left 1)})",
            "(app/exactly #{(left 1) (right 2) 3})",
        ],
    ),
    (
        "keys/after-positional",
        "(deduce (?f :syntax/expansion `(app/list ?first ... ?rest))
           (?f :syntax/form `(app/call ?first ... ?rest)))",
        &["(app/call 1 2 :k 3)", "(app/call 1)"],
    ),
    (
        "keys/pairs-after-parts",
        "(deduce (?f :syntax/expansion `(app/do {:effect #{... ?fact} ... {?key ?value}}))
           (?f :syntax/form `(app/facts #{... ?fact} ... {?key ?value})))",
        &["(app/facts #{(a) (b)} :when #{(c)})", "(app/facts #{(a)})"],
    ),
    (
        "keys/left-out",
        "(deduce (?f :syntax/expansion `(app/list ... ?premises))
           (?f :syntax/form `(app/opt {:when #{... ?premises} ... ?keys})))",
        &["(app/opt {:when #{(a) (b)} :x 1})", "(app/opt {:x 1})"],
    ),
    (
        "ways/several",
        "(claim (:t/pair* any) :app.t/pair)
         (deduce (?f :t/pair* [?a ?b])
           (?f :syntax/form `(app/pairs #{?a ?b ... ?others})))
         (deduce (?f :syntax/expansion `(app/list ... ?all))
           (?f :syntax/form `(app/pairs ?any))
           (?f :t/pair* (distinct ?all)))",
        &["(app/pairs #{1 2})"],
    ),
    (
        "ways/expansion-of-each",
        "(deduce (?f :syntax/expansion `(app/one ?m))
           (?f :syntax/form `(app/any #{?m ... ?others})))",
        &["(app/any #{1})", "(app/any #{1 2})"],
    ),
    (
        "same/positional",
        "(deduce (?f :syntax/expansion `(app/twice ?x))
           (?f :syntax/form `(app/same ?x ?x)))",
        &["(app/same 1 1)", "(app/same 1 2)", "(app/same (a 1) (a 1))"],
    ),
    (
        "same/sets",
        "(deduce (?f :syntax/expansion `(app/twice ?x))
           (?f :syntax/form `(app/same ?x ?x)))",
        &["(app/same #{1 2} #{2 1})", "(app/same #{1 2} #{1 3})"],
    ),
    (
        "template/repeated-part",
        "(deduce (?f :syntax/expansion `(app/list ... [?x ?x]))
           (?f :syntax/form `(app/dup ... ?x)))",
        &["(app/dup 1 2)"],
    ),
    (
        "template/part-after-rest",
        "(deduce (?f :syntax/expansion `(app/list ... ?rest ?first))
           (?f :syntax/form `(app/rotate ?first ... ?rest)))",
        &["(app/rotate 1 2 3)"],
    ),
    (
        "template/fresh-variable",
        "(deduce (?f :syntax/expansion `(deduce (?e :t/b ?v) (?e :t/a ?mid) (?mid :t/c ?v)))
           (?f :syntax/form `(app/through ?e ?v)))",
        &["(app/through ?x ?y)"],
    ),
    (
        "unless/form-pattern",
        "(deduce (?f :syntax/expansion `(app/plain ?x))
           (?f :syntax/form `(app/greet ?x))
           (unless (?f :syntax/form `(app/greet :world))))",
        &["(app/greet :world)", "(app/greet :moon)"],
    ),
    (
        "unless/form-pattern-shares-variable",
        "(deduce (?f :syntax/expansion `(app/plain ?x))
           (?f :syntax/form `(app/greet ?x ... ?rest))
           (unless (?f :syntax/form `(app/greet ?x ?x))))",
        &["(app/greet 1 1)", "(app/greet 1 2)"],
    ),
    (
        "unless/gathered-relation",
        "(claim (:t/item* any) :app.t/item)
         (claim (:t/count integer) :app.t/count)
         (deduce (?f :t/item* ?x)
           (?f :syntax/form `(app/bag #{?x ... ?others})))
         (deduce (?f :t/count ?n)
           (?f :syntax/form `(app/bag ?any))
           (?f :t/item* (count ?n)))
         (deduce (?f :syntax/expansion `(app/empty))
           (?f :syntax/form `(app/bag ?any))
           (unless (?f :t/count ?n)))",
        &["(app/bag #{})", "(app/bag #{1 2})"],
    ),
    (
        "fold/gathered-read-again",
        "(claim (:t/item* any) :app.t/item)
         (claim (:t/count integer) :app.t/count)
         (deduce (?f :t/item* ?x)
           (?f :syntax/form `(app/bag #{?x ... ?others})))
         (deduce (?f :t/count ?n)
           (?f :syntax/form `(app/bag ?any))
           (?f :t/item* (count ?n)))
         (deduce (?f :syntax/expansion `(app/counted ?n))
           (?f :syntax/form `(app/bag ?any))
           (?f :t/count ?n))",
        &["(app/bag #{1 2})"],
    ),
    (
        "one/two-rules-one-value",
        "(claim (:t/kind text) :app.t/kind)
         (deduce (?f :t/kind \"a\") (?f :syntax/form `(app/kind ?x)))
         (deduce (?f :t/kind \"b\") (?f :syntax/form `(app/kind ?x)))
         (deduce (?f :syntax/expansion `(app/is ?k))
           (?f :syntax/form `(app/kind ?x))
           (?f :t/kind ?k))",
        &["(app/kind 1)"],
    ),
    (
        "formula/supplied-in-rule",
        "(deduce (?f :syntax/expansion `(app/read ?t))
           (?f :syntax/form `(app/parse ?s))
           ({:text ?s} syntax/read {:at 0 :tree ?t}))",
        &["(app/parse \"(a 1)\")"],
    ),
];

/// The engine's patterns over a list take the items after the ones
/// named, and nothing after those: `[... ?rest ?last]` in a pattern, and
/// in a template.
const PART_AFTER_REST: &str = "1. a part written after `... rest`";

/// A pattern names several members of one set, with `...` or without:
/// each is a `collection/member` of the same entries, and nothing says
/// that two of them are different members, nor that no member is left.
const SET_SEVERAL_MEMBERS: &str = "2. several members of one set";

/// What takes the members of a set, or the entries of a map, that a
/// pattern does not name, read by the rest of the rule: nothing gives a
/// set without some of its members.
const SET_REST_READ: &str = "3. the members a set pattern does not name, read";

/// `... pattern` in a pattern, each part not named to match it and each
/// variable of it to take a list: nothing says "every item of this list
/// matches".
const REPEATED_PATTERN: &str = "4. a pattern each part not named matches";

/// `... template` in a template, written once for each part: nothing
/// builds a list from one value for each item of another.
const REPEATED_TEMPLATE: &str = "5. a template written once for each part";

/// A key a form may leave out: more than three of them in one rule,
/// what took its members read by a premise, or one of a form inside the
/// form read. Nothing says "this field, or nothing where the record has
/// none".
const KEY_LEFT_OUT: &str = "6. a key a form may leave out";

/// The set a premise gathers, written as the parts of a call or a
/// list: nothing gives the members of a set as a list.
const GATHERED_AS_PARTS: &str = "7. a gathered set written as parts in order";

/// One variable taking the parts of a call with no name in one place
/// and its named parts in another.
const REST_TWO_KINDS: &str = "8. one variable taking parts of two kinds";

/// A key of a map that is a variable.
const MAP_KEY_VARIABLE: &str = "9. a map key that is a variable";

/// A quote inside a pattern, which the matcher reads as the form it
/// quotes.
const QUOTE_IN_PATTERN: &str = "10. a quote inside a pattern";

/// A variable named twice is the same value both times on the engine,
/// so two sets written in different orders are the same; the matcher
/// compares the trees as written, and they are not.
const SAME_BY_VALUE: &str = "11. a repeated variable compares by value";

/// Both ways refuse the rule, in different words: the inversion says
/// that no form could fit or nothing could be filled, the engine-alone
/// lowering that it cannot say it yet, or each quotes the rule it
/// lowered to.
const WORDING: &str = "12. both refuse, in different words";

/// The parts of the cases where the two ways differ today, each with
/// its reason: the entry of `design/macros/engine-gaps.md` it belongs
/// to. A case named whole is one whose rules the engine-alone lowering
/// refuses and the inversion accepts. See the [module](self).
const GAPS: &[(&str, &str)] = &[
    (
        "a_form_that_costs_too_much_to_match_is_refused_alone#1",
        SET_SEVERAL_MEMBERS,
    ),
    ("it_reports_what_the_port_costs#1", PART_AFTER_REST),
    ("it_reports_what_the_port_costs#2", PART_AFTER_REST),
    ("it_reports_what_the_port_costs#3", PART_AFTER_REST),
    ("it_reports_what_the_port_costs#4", PART_AFTER_REST),
    ("it_reports_what_the_port_costs#5", PART_AFTER_REST),
    ("it_reports_what_the_port_costs#6", PART_AFTER_REST),
    ("own/formula/supplied-in-rule/rules", WORDING),
    ("own/keys/left-out", SET_REST_READ),
    ("own/keys/pairs-after-parts", REPEATED_PATTERN),
    ("own/rest/each-part", REPEATED_TEMPLATE),
    ("own/rest/part-after", PART_AFTER_REST),
    ("own/rest/pattern-each-part", REPEATED_PATTERN),
    ("own/same/sets/0", SAME_BY_VALUE),
    ("own/set/all-members-no-rest", SET_SEVERAL_MEMBERS),
    ("own/set/gathered-as-parts", GATHERED_AS_PARTS),
    ("own/set/rest-read", SET_REST_READ),
    ("own/set/two-members-named", SET_SEVERAL_MEMBERS),
    ("own/template/part-after-rest", PART_AFTER_REST),
    ("own/template/repeated-part", REPEATED_TEMPLATE),
    ("own/ways/several", SET_SEVERAL_MEMBERS),
    (
        "the_keyword_pairs_after_the_effects_are_keys_of_the_do#1",
        PART_AFTER_REST,
    ),
    (
        "the_keyword_pairs_after_the_effects_are_keys_of_the_do#2",
        PART_AFTER_REST,
    ),
    (
        "the_port_of_the_core_form_gives_what_todays_expander_gives#1",
        PART_AFTER_REST,
    ),
    (
        "the_port_of_the_core_form_gives_what_todays_expander_gives#2",
        PART_AFTER_REST,
    ),
    (
        "the_port_of_the_core_form_lowers_a_rule_to_a_rule#10",
        PART_AFTER_REST,
    ),
    (
        "the_port_of_the_core_form_lowers_a_rule_to_a_rule#11",
        PART_AFTER_REST,
    ),
    (
        "the_port_of_the_core_form_lowers_a_rule_to_a_rule#12",
        PART_AFTER_REST,
    ),
    (
        "the_port_of_the_core_form_lowers_a_rule_to_a_rule#13",
        PART_AFTER_REST,
    ),
    (
        "what_a_rule_may_not_mean_is_refused_by_name#10/rules",
        WORDING,
    ),
    (
        "what_a_rule_may_not_mean_is_refused_by_name#11/rules",
        WORDING,
    ),
    (
        "what_a_rule_may_not_mean_is_refused_by_name#12/rules",
        WORDING,
    ),
    (
        "what_a_rule_may_not_mean_is_refused_by_name#13/rules",
        WORDING,
    ),
    (
        "what_a_rule_may_not_mean_is_refused_by_name#7/rules",
        WORDING,
    ),
    (
        "what_a_rule_may_not_mean_is_refused_by_name#8/rules",
        WORDING,
    ),
    (
        "what_a_rule_may_not_mean_is_refused_by_name#9/rules",
        WORDING,
    ),
    ("what_the_engine_could_not_say_is_said#1", PART_AFTER_REST),
    ("what_the_engine_could_not_say_is_said#12", REST_TWO_KINDS),
    ("what_the_engine_could_not_say_is_said#13", KEY_LEFT_OUT),
    ("what_the_engine_could_not_say_is_said#2", REPEATED_PATTERN),
    ("what_the_engine_could_not_say_is_said#3", SET_REST_READ),
    (
        "what_the_engine_could_not_say_is_said#4",
        SET_SEVERAL_MEMBERS,
    ),
    (
        "what_the_engine_could_not_say_is_said#5",
        SET_SEVERAL_MEMBERS,
    ),
    ("what_the_engine_could_not_say_is_said#6", MAP_KEY_VARIABLE),
    ("what_the_engine_could_not_say_is_said#7", KEY_LEFT_OUT),
    ("what_the_engine_could_not_say_is_said#8", KEY_LEFT_OUT),
    ("what_the_engine_could_not_say_is_said#9", QUOTE_IN_PATTERN),
    (
        "a_form_matched_in_too_many_ways_is_refused_alone#1",
        SET_SEVERAL_MEMBERS,
    ),
];

/// What one way gives for a case: by the part's name, what it came to
/// as it is compared, and as it is shown where it differs.
type Given = BTreeMap<String, (String, String)>;

/// The trees `text` writes.
fn trees(text: &str) -> Result<Vec<Syntax>> {
    Ok(read(text)?
        .iter()
        .map(Syntax::try_from)
        .collect::<Result<_, _>>()?)
}

/// A form as it is compared: by the reference of the value it is kept
/// as, so that two forms are the same where a document that wrote
/// either would mean the same tree, the members of a set and the fields
/// of a struct in whatever order. A form kept as no value is compared
/// by its text.
fn said(form: &Syntax) -> String {
    match form.entity() {
        Ok(entity) => entity.to_string(),
        Err(error) => format!("no value ({error}) {form}"),
    }
}

/// A part that is compared by what it says.
fn plain(said: String) -> (String, String) {
    (said.clone(), said)
}

/// What `eval` gives for `case`.
async fn given(case: &Case, eval: Eval) -> Result<Given> {
    let mut given = Given::new();
    let rules = format!("{}/rules", case.name);
    let written = trees(&case.rules).with_context(|| format!("the rules of {}", case.name))?;
    // One rule alone is lowered alone, as the tests that say what a
    // rule may not mean lower it: nothing claims its relations.
    if case.forms.is_empty() && written.len() == 1 {
        given.insert(
            rules,
            plain(match lower_by(&written[0], eval) {
                Ok(_) => "lowered".into(),
                Err(error) => format!("refused: {error}"),
            }),
        );
        return Ok(given);
    }
    let read = match Rules::of_by(&written, eval) {
        Ok(read) => read,
        Err(error) => {
            given.insert(rules, plain(format!("refused: {error}")));
            return Ok(given);
        }
    };
    given.insert(rules, plain("accepted".into()));
    if case.forms.is_empty() {
        return Ok(given);
    }
    let mut forms = Vec::new();
    for form in &case.forms {
        forms.extend(trees(form).with_context(|| format!("a form of {}", case.name))?);
    }
    let (operator, _profile) = test_session_with_peer().await;
    match read.expand(&forms, &operator).await {
        Err(error) => {
            for at in 0..forms.len() {
                given.insert(
                    format!("{}/{at}", case.name),
                    plain(format!("the engine failed: {error}")),
                );
            }
        }
        Ok(expanded) => {
            for (at, expanded) in expanded.into_iter().enumerate() {
                let came = match expanded {
                    Err(error) => plain(format!("refused: {error}")),
                    Ok(expanded) => {
                        let rest = format!(
                            "through {:?} warnings {:?}",
                            expanded.through, expanded.warnings
                        );
                        (
                            format!(
                                "{:?} {rest}",
                                expanded.forms.iter().map(said).collect::<Vec<_>>()
                            ),
                            format!(
                                "{:?} {rest}",
                                expanded
                                    .forms
                                    .iter()
                                    .map(ToString::to_string)
                                    .collect::<Vec<_>>()
                            ),
                        )
                    }
                };
                given.insert(format!("{}/{at}", case.name), came);
            }
        }
    }
    Ok(given)
}

/// Every case: the ones written here, then the ones the driver wrote
/// down.
fn cases() -> Result<Vec<Case>> {
    let mut cases: Vec<Case> = OWN
        .iter()
        .map(|(name, rules, forms)| Case {
            name: format!("own/{name}"),
            rules: rules.to_string(),
            forms: forms.iter().map(ToString::to_string).collect(),
        })
        .collect();
    let recorded: Vec<Case> =
        serde_json::from_str(include_str!("fixtures/syntax-differential.json"))?;
    cases.extend(recorded);
    Ok(cases)
}

/// Every case evaluated both ways gives the same, but for the parts
/// [`GAPS`] lists, and every part it lists differs.
#[dialog_common::test]
async fn the_engine_alone_and_the_inversion_give_the_same() -> Result<()> {
    let cases = cases()?;
    let mut differing: BTreeMap<String, (String, String)> = BTreeMap::new();
    let mut parts = 0;
    for case in &cases {
        let inverted = given(case, Eval::Inverted).await?;
        let engine = given(case, Eval::Engine).await?;
        let names: BTreeSet<&String> = inverted.keys().chain(engine.keys()).collect();
        for name in names {
            parts += 1;
            let (one, other) = (inverted.get(name), engine.get(name));
            if one.map(|(compared, _)| compared) != other.map(|(compared, _)| compared) {
                let shown = |given: Option<&(String, String)>| match given {
                    Some((_, shown)) => shown.clone(),
                    None => "nothing: the rules were refused".to_string(),
                };
                differing.insert(name.clone(), (shown(one), shown(other)));
            }
        }
    }
    let listed: BTreeMap<&str, &str> = GAPS.iter().copied().collect();
    assert_eq!(listed.len(), GAPS.len(), "a name is listed twice in GAPS");
    let names: BTreeSet<&str> = cases.iter().map(|case| case.name.as_str()).collect();
    // A part is listed by its own name or by the name of its case.
    let case_of = |part: &str| {
        part.rsplit_once('/')
            .map_or("", |(case, _)| case)
            .to_string()
    };
    let mut wrong = Vec::new();
    for (name, (inverted, engine)) in &differing {
        if !listed.contains_key(name.as_str()) && !listed.contains_key(case_of(name).as_str()) {
            wrong.push(format!(
                "{name} differs and GAPS does not list it\n  inverted: {inverted}\n  engine:   \
                 {engine}"
            ));
        }
    }
    for name in listed.keys() {
        let differs = match names.contains(name) {
            true => differing.keys().any(|part| case_of(part) == *name),
            false => differing.contains_key(*name),
        };
        if !differs {
            wrong.push(format!(
                "{name} is listed in GAPS and the two ways give the same for it: take it out of \
                 the table"
            ));
        }
    }
    // What both ways give for the parts whose names start as
    // `SYNTAX_SHOW` says, and every difference with `SYNTAX_GAPS` set,
    // for whoever fills a gap.
    if let Ok(prefix) = std::env::var("SYNTAX_SHOW") {
        for case in &cases {
            if !case.name.starts_with(&prefix) {
                continue;
            }
            let inverted = given(case, Eval::Inverted).await?;
            let engine = given(case, Eval::Engine).await?;
            for (name, (_, shown)) in &inverted {
                let other = engine.get(name).map(|(_, shown)| shown.as_str());
                println!("SHOW {name}\n  inverted: {shown}\n  engine:   {other:?}");
            }
        }
    }
    if std::env::var_os("SYNTAX_GAPS").is_some() {
        for (name, (inverted, engine)) in &differing {
            println!("GAP {name}\n  inverted: {inverted}\n  engine:   {engine}");
        }
    }
    println!(
        "{} cases, {parts} parts compared, {} differ, {} listed",
        cases.len(),
        differing.len(),
        GAPS.len()
    );
    assert!(wrong.is_empty(), "{}", wrong.join("\n\n"));
    Ok(())
}
