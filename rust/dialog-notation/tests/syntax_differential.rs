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
//! where it was only read. It is made of the file by a test here, run
//! by name:
//!
//! ```text
//! SYNTAX_RECORDED=/tmp/record.jsonl cargo test -p dialog-notation \
//!   --test syntax_differential the_fixture_is_made_of_what_the_driver_wrote_down \
//!   -- --ignored
//! ```
//!
//! The fixture holds what the driver was given and nothing of what it
//! answered: what each form comes to is worked out both ways each time
//! the tests here run.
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
use serde::{Deserialize, Serialize};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A text of rules and forms expanded by it.
#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
struct Case {
    name: String,
    rules: String,
    forms: Vec<String>,
}

/// The cases written here: for each gap the inventory lists, the
/// smallest rule and form that shows it, and beside each a case the
/// engine does say, so that a gap is seen to be the one thing.
const OWN: &[(&str, &str, &[&str])] = &[
    // Which rule concluded: the same rows of `:syntax-origin*` both
    // ways. Two rules that give one form two expansions, two that give
    // it one, one expansion of two forms, and one rule written twice.
    (
        "origin/two-expansions",
        "(rule (deduce (?f :syntax-expansion* `(?t :todo/overdue true))) @name :app/overdue
           (?f :syntax-form `(app/overdue ?t)))
         (rule (deduce (?f :syntax-expansion* `(?t :todo/late true))) @name :app/late
           (?f :syntax-form `(app/overdue ?t)))",
        &["(app/overdue todo:1)"],
    ),
    (
        "origin/one-expansion-of-two-rules",
        "(rule (deduce (?f :syntax-expansion* `(?t :todo/overdue true))) @name :app/overdue
           (?f :syntax-form `(app/overdue ?t)))
         (rule (deduce (?f :syntax-expansion* `(?t :todo/overdue true))) @name :app/narrowed
           (?f :syntax-form `(app/overdue ?t))
           (unless (?f :syntax-form `(app/overdue :never))))",
        &["(app/overdue todo:1)", "(app/overdue :never)"],
    ),
    (
        "origin/one-expansion-of-two-forms",
        "(rule (deduce (?f :syntax-expansion* `(?t :todo/overdue true))) @name :app/overdue
           (?f :syntax-form `(app/overdue ?t)))
         (rule (deduce (?f :syntax-expansion* `(?t :todo/overdue true))) @name :app/behind
           (?f :syntax-form `(app/behind ?t)))",
        &["(app/overdue todo:1)", "(app/behind todo:1)"],
    ),
    (
        "origin/one-rule-written-twice",
        "(rule (deduce (?f :syntax-expansion* `(?t :todo/overdue true))) @name :app/overdue
           (?f :syntax-form `(app/overdue ?t)))
         (rule (deduce (?form :syntax-expansion* `(?todo :todo/overdue true))) @name :app/behind
           (?form :syntax-form `(app/overdue ?todo)))",
        &["(app/overdue todo:1)"],
    ),
    (
        "origin/every-kind",
        "(rule (deduce (?f :syntax-concept* `(concept ?name :the ?the :as text))) @name :app/claim
           (?f :syntax-form `(app/text ?name ?the)))
         (rule (deduce (?f :syntax-induction* `(induce {:when #{?when} :assert #{?then}})))
           @name :app/induce
           (?f :syntax-form `(app/when ?when ?then)))
         (rule (deduce (?f :syntax-deduction* `(deduce {:when #{?when} :assert #{?then}})))
           @name :app/deduce
           (?f :syntax-form `(app/when ?when ?then)))
         (rule (deduce (?f :syntax-error* \"app/no is refused\")) @name :app/no
           (?f :syntax-form `(app/no ?x)))
         (rule (deduce (?f :syntax-warning* \"app/old is old\")) @name :app/old
           (?f :syntax-form `(app/old ?x)))
         (rule (deduce (?f :syntax-expansion* `(app/text ?x demo.item/name))) @name :app/old-expand
           (?f :syntax-form `(app/old ?x)))",
        &[
            "(app/text :item/name demo.item/name)",
            "(app/when (?i :item/name ?n) (?i :item/label ?n))",
            "(app/no 1)",
            "(app/old :item/name)",
        ],
    ),
    (
        "rest/last",
        "(rule (deduce (?f :syntax-expansion* `(app/list ?first ... ?rest)))
           (?f :syntax-form `(app/head ?first ... ?rest)))",
        &["(app/head 1 2 3)", "(app/head 1)"],
    ),
    // `... _` is anything else a use has. A struct is one part, alone in a
    // use or beside another.
    (
        "rest/anything-else",
        "(rule (deduce (?f :syntax-expansion* `(app/seen 1))) (?f :syntax-form `(app/any ... _)))
         (rule (deduce (?f :syntax-expansion* `(app/seen ?x))) (?f :syntax-form `(app/one ?x ... _)))
         (rule (deduce (?f :syntax-expansion* `(app/seen ?x))) (?f :syntax-form `(app/end ... _ ?x)))
         (rule (deduce (?f :syntax-expansion* `(app/seen ?a))) (?f :syntax-form `(app/key 1 {:a ?a} ... _)))
         (rule (deduce (?f :syntax-expansion* `(app/seen ?x))) (?f :syntax-form `(app/in (g ?x ... _))))
         (rule (deduce (?f :syntax-expansion* `(app/seen ?x))) (?f :syntax-form `(app/closed ?x)))
         (rule (deduce (?f :syntax-expansion* `(app/none))) (?f :syntax-form `(app/but ... ?x))
           (unless (?f :syntax-form `(app/but 1 ... _))))",
        &[
            "(app/any)",
            "(app/any 1 2)",
            "(app/any {:a 1})",
            "(app/any 1 {:a 1})",
            "(app/one 1)",
            "(app/one 1 2 {:a 1})",
            "(app/one {:a 1})",
            "(app/end 1 2)",
            "(app/key 1 {:a 1})",
            "(app/key 1 {:a 1} 2)",
            "(app/key 1 {:b 2})",
            "(app/in (g 1 {:a 1}))",
            "(app/closed 1)",
            "(app/closed 1 {:a 1})",
            "(app/but 1)",
            "(app/but 2)",
        ],
    ),
    (
        "rest/anything-else-in-each",
        "(rule (deduce (?f :syntax-expansion* `(app/seen ... ?x)))
           (?f :syntax-form `(app/each ... (g ?x ... _))))",
        &["(app/each (g 1 {:a 1}) (g 2))"],
    ),
    // `... ?rest` is the list of the parts, and a struct is one of them, so it
    // fits what `... _` fits.
    (
        "rest/struct-is-a-part",
        "(rule (deduce (?f :syntax-expansion* `(app/list ... ?rest)))
           (?f :syntax-form `(app/some ... ?rest)))",
        &["(app/some 1)", "(app/some 1 {:a 1})", "(app/some {:a 1})"],
    ),
    // A variable for one part takes the struct a use is applied to alone, and
    // an entry of a struct pattern takes what it holds, whatever else it has.
    (
        "part/struct-alone",
        "(rule (deduce (?f :syntax-expansion* `(app/list ?x)))
           (?f :syntax-form `(app/one ?x)))
         (rule (deduce (?f :syntax-expansion* `(app/list ?a)))
           (?f :syntax-form `(app/some {:a ?a ... _})))",
        &[
            "(app/one {:a 1 :b 2})",
            "(app/one 1)",
            "(app/some {:a 1})",
            "(app/some {:a 1 :b 2})",
            "(app/some {:b 2})",
        ],
    ),
    (
        "rest/part-after",
        "(rule (deduce (?f :syntax-expansion* `(app/list ?last ... ?rest)))
           (?f :syntax-form `(app/last ... ?rest ?last)))",
        &["(app/last 1 2 3)", "(app/last 1)"],
    ),
    (
        "rest/each-part",
        "(rule (deduce (?f :syntax-expansion* `(app/list ... (seen ?x))))
           (?f :syntax-form `(app/each ... ?x)))",
        &["(app/each 1 2 3)", "(app/each)"],
    ),
    (
        "rest/pattern-each-part",
        "(rule (deduce (?f :syntax-expansion* `(app/list ... ?x)))
           (?f :syntax-form `(app/unwrap ... (seen ?x))))",
        &["(app/unwrap (seen 1) (seen 2))", "(app/unwrap (seen 1) 2)"],
    ),
    (
        "set/one-member-and-rest",
        "(concept :t/member :the app.t/member :as any)
         (rule (deduce (?f :t/member* ?m))
           (?f :syntax-form `(app/set #{... ?members}))
           (?members collection-member ?m))
         (rule (deduce (?f :syntax-expansion* `(app/members #{... ?all})))
           (?f :syntax-form `(app/set ?any))
           (?f :t/member* ?each) (?all = (distinct ?each)))",
        &["(app/set #{1 2 3})", "(app/set #{})"],
    ),
    (
        "set/gathered-as-parts",
        "(concept :t/member :the app.t/member :as any)
         (rule (deduce (?f :t/member* ?m))
           (?f :syntax-form `(app/set #{... ?members}))
           (?members collection-member ?m))
         (rule (deduce (?f :syntax-expansion* `(app/list ... ?all)))
           (?f :syntax-form `(app/set ?any))
           (?f :t/member* ?each) (?all = (distinct ?each)))",
        &["(app/set #{1 2 3})"],
    ),
    (
        "set/rest-read",
        "(rule (deduce (?f :syntax-expansion* `(app/pair #{... ?m} #{... ?others})))
           (?f :syntax-form `(app/pick #{... (first ?m) ... ?others})))",
        &["(app/pick #{(first 1) 2 3})", "(app/pick #{2 3})"],
    ),
    (
        "set/two-members-named",
        "(rule (deduce (?f :syntax-expansion* `(app/pair #{... ?a} #{... ?b})))
           (?f :syntax-form `(app/both #{... (left ?a) ... (right ?b) ... ?others})))",
        &[
            "(app/both #{(left 1) (right 2) 3})",
            "(app/both #{(left 1)})",
        ],
    ),
    (
        "set/all-members-no-rest",
        "(rule (deduce (?f :syntax-expansion* `(app/pair #{... ?a} #{... ?b})))
           (?f :syntax-form `(app/exactly #{... (left ?a) ... (right ?b)})))",
        &[
            "(app/exactly #{(left 1) (right 2)})",
            "(app/exactly #{(right 2) (left 1)})",
            "(app/exactly #{(left 1) (right 2) 3})",
        ],
    ),
    // What a set pattern means: it parts a set. A part without `...` is
    // a member written out, `... PATTERN` takes every member that fits
    // it, a member is in the most specific part it fits, and one that
    // fits none means no match. Each case is written in both orders of
    // its parts.
    (
        "parted/empty",
        "(rule (deduce (?f :syntax-expansion* `(app/none)))
           (?f :syntax-form `(app/part #{})))",
        &["(app/part #{})", "(app/part #{1})", "(app/part #{1 2})"],
    ),
    (
        "parted/one",
        "(rule (deduce (?f :syntax-expansion* `(app/one)))
           (?f :syntax-form `(app/part #{:one})))",
        &[
            "(app/part #{})",
            "(app/part #{:one})",
            "(app/part #{:one 2})",
        ],
    ),
    (
        "parted/one-pattern",
        "(rule (deduce (?f :syntax-expansion* `(app/one)))
           (?f :syntax-form `(app/part #{(item 1)})))",
        &[
            "(app/part #{(item 1)})",
            "(app/part #{(item 1) (item 2)})",
            "(app/part #{(item 2)})",
            "(app/part #{})",
        ],
    ),
    (
        "parted/two-patterns",
        "(rule (deduce (?f :syntax-expansion* `(app/pair)))
           (?f :syntax-form `(app/part #{(item 1) (other 2)})))",
        &[
            "(app/part #{(item 1) (other 2)})",
            "(app/part #{(other 2) (item 1)})",
            "(app/part #{(item 1)})",
            "(app/part #{(item 1) (other 2) 3})",
            "(app/part #{(item 1) (item 2) (other 2)})",
        ],
    ),
    (
        "parted/two-patterns-other-order",
        "(rule (deduce (?f :syntax-expansion* `(app/pair)))
           (?f :syntax-form `(app/part #{(other 2) (item 1)})))",
        &[
            "(app/part #{(item 1) (other 2)})",
            "(app/part #{(other 2) (item 1)})",
            "(app/part #{(item 1)})",
            "(app/part #{(item 1) (other 2) 3})",
            "(app/part #{(item 1) (item 2) (other 2)})",
        ],
    ),
    (
        "parted/runs",
        "(rule (deduce (?f :syntax-expansion* `(app/parted #{... ?a} #{... [?x ?op]})))
           (?f :syntax-form `(app/part #{... (assert ?a) ... (?op ?x)})))",
        &[
            "(app/part #{(assert 1) (retract 2) (assert 3)})",
            "(app/part #{(retract 2)})",
            "(app/part #{(assert 1)})",
            "(app/part #{})",
            "(app/part #{(assert 1) 5})",
        ],
    ),
    (
        "parted/runs-other-order",
        "(rule (deduce (?f :syntax-expansion* `(app/parted #{... ?a} #{... [?x ?op]})))
           (?f :syntax-form `(app/part #{... (?op ?x) ... (assert ?a)})))",
        &[
            "(app/part #{(assert 1) (retract 2) (assert 3)})",
            "(app/part #{(retract 2)})",
            "(app/part #{(assert 1)})",
            "(app/part #{})",
            "(app/part #{(assert 1) 5})",
        ],
    ),
    (
        "parted/runs-open",
        "(rule (deduce (?f :syntax-expansion* `(app/parted #{... ?a} #{... [?x ?op]})))
           (?f :syntax-form `(app/part #{... (assert ?a) ... (?op ?x) ...})))",
        &[
            "(app/part #{(assert 1) (retract 2) (assert 3)})",
            "(app/part #{(assert 1) 5 (retract 2) :six})",
            "(app/part #{5})",
            "(app/part #{})",
        ],
    ),
    (
        "parted/runs-open-other-order",
        "(rule (deduce (?f :syntax-expansion* `(app/parted #{... ?a} #{... [?x ?op]})))
           (?f :syntax-form `(app/part #{... (?op ?x) ... (assert ?a) ...})))",
        &[
            "(app/part #{(assert 1) (retract 2) (assert 3)})",
            "(app/part #{(assert 1) 5 (retract 2) :six})",
            "(app/part #{5})",
            "(app/part #{})",
        ],
    ),
    // `...` alone is written last, since before a pattern it is that
    // pattern's; `... _` says the same anywhere.
    (
        "parted/runs-open-blank-first",
        "(rule (deduce (?f :syntax-expansion* `(app/parted #{... ?a} #{... [?x ?op]})))
           (?f :syntax-form `(app/part #{... _ ... (?op ?x) ... (assert ?a)})))",
        &[
            "(app/part #{(assert 1) (retract 2) (assert 3)})",
            "(app/part #{(assert 1) 5 (retract 2) :six})",
            "(app/part #{5})",
            "(app/part #{})",
        ],
    ),
    (
        "parted/runs-others",
        "(rule (deduce (?f :syntax-expansion* `(app/parted #{... ?a} #{... ?op} #{... ?other})))
           (?f :syntax-form `(app/part #{... (assert ?a) ... (?op ?x) ... ?other})))",
        &[
            "(app/part #{(assert 1) (retract 2) (assert 3)})",
            "(app/part #{(assert 1) 5 (retract 2) :six})",
            "(app/part #{5})",
            "(app/part #{})",
        ],
    ),
    (
        "parted/runs-others-other-order",
        "(rule (deduce (?f :syntax-expansion* `(app/parted #{... ?a} #{... ?op} #{... ?other})))
           (?f :syntax-form `(app/part #{... ?other ... (?op ?x) ... (assert ?a)})))",
        &[
            "(app/part #{(assert 1) (retract 2) (assert 3)})",
            "(app/part #{(assert 1) 5 (retract 2) :six})",
            "(app/part #{5})",
            "(app/part #{})",
        ],
    ),
    (
        "parted/run-members-read",
        "(concept :t/asserted :the app.t/asserted :as any)
         (rule (deduce (?f :t/asserted* ?fact))
           (?f :syntax-form `(app/part #{... ?effects}))
           (?effects collection-member ?effect)
           (?effect = `(assert ?fact)))
         (rule (deduce (?f :syntax-expansion* `(app/asserted #{... ?all})))
           (?f :syntax-form `(app/part ?any))
           (?f :t/asserted* ?each) (?all = (distinct ?each)))",
        &[
            "(app/part #{(assert 1) (retract 2) (assert 3)})",
            "(app/part #{(retract 2)})",
        ],
    ),
    // Refused where the rule is read, both ways alike: two open maps one
    // member can fit, neither holding the other, and a part of a
    // variable without `...`, which reads as a first member, that a set
    // has none of.
    (
        "parted/open-maps-refused",
        "(rule (deduce (?f :syntax-expansion* `(app/none)))
           (?f :syntax-form `(app/part #{... {:a 1 ... _} ... {:b 2 ... _}})))",
        &["(app/part #{{:a 1}})"],
    ),
    (
        "parted/first-and-rest-refused",
        "(rule (deduce (?f :syntax-expansion* `(app/one ?first)))
           (?f :syntax-form `(app/part #{?first ... ?rest})))",
        &["(app/part #{1 2})"],
    ),
    (
        "parted/equal-parts-refused",
        "(rule (deduce (?f :syntax-expansion* `(app/pair #{... ?p} #{... ?q})))
           (?f :syntax-form `(app/part #{... (a ?p) ... (a ?q)})))",
        &["(app/part #{(a 1) (a 2)})"],
    ),
    // Two open maps written alike hold the same members, whichever is
    // written first (the review's F1).
    (
        "parted/maps-alike-refused",
        "(rule (deduce (?f :syntax-expansion* `(app/parted #{... ?x} #{... ?y})))
           (?f :syntax-form `(app/part #{... {:a ?x ... _} ... {:a ?y ... _}})))",
        &["(app/part #{{:a 1 :b 2} {:a 3}})"],
    ),
    (
        "parted/maps-alike-other-order-refused",
        "(rule (deduce (?f :syntax-expansion* `(app/parted #{... ?x} #{... ?y})))
           (?f :syntax-form `(app/part #{... {:a ?y ... _} ... {:a ?x ... _}})))",
        &["(app/part #{{:a 1 :b 2} {:a 3}})"],
    ),
    // A variable two runs name (F8).
    (
        "parted/shared-variable-refused",
        "(rule (deduce (?f :syntax-expansion* `(app/one #{... ?a})))
           (?f :syntax-form `(app/part #{... (assert ?a) ... (retract ?a)})))",
        &["(app/part #{(assert 1) (retract 1)})"],
    ),
    // What a run took is the same in whatever order the set is written
    // (F2).
    (
        "parted/runs-any-order-of-members",
        "(rule (deduce (?f :syntax-expansion* `(app/parted #{... ?a} #{... ?r})))
           (?f :syntax-form `(app/part #{... (assert ?a) ... (retract ?r)})))",
        &[
            "(app/part #{(retract 9) (assert 3) (assert 1) (retract 2)})",
            "(app/part #{(assert 3) (retract 9) (retract 2) (assert 1)})",
            "(app/part #{(retract 2) (assert 1) (retract 9) (assert 3)})",
        ],
    ),
    // The rest of a set spread into a list is in the set's own order, in
    // whatever order the set is written.
    (
        "parted/others-into-a-list",
        "(rule (deduce (?f :syntax-expansion* `(app/parted [... ?rest])))
           (?f :syntax-form `(app/part #{:first ... ?rest})))",
        &["(app/part #{3 :first 1})", "(app/part #{:first 3 1})"],
    ),
    // A variable written twice in a run is one variable (F6).
    (
        "parted/variable-twice-in-a-run",
        "(rule (deduce (?f :syntax-expansion* `(app/parted #{... ?k} #{... ?p})))
           (?f :syntax-form `(app/part #{... (?k ?k) ... (?p ?q)})))",
        &["(app/part #{(b b) (a b) (a a)})"],
    ),
    // The way out the refusal of two open maps names (F7): the map of
    // the entries of both as a part of its own.
    (
        "parted/map-of-both",
        "(rule (deduce (?f :syntax-expansion* `(app/parted #{... ?x} #{... ?y} #{... ?p})))
           (?f :syntax-form `(app/part #{... {:a (x ?x) ... _} ... {:b (y ?y) ... _}
                                        ... {:a (x ?p) :b (y ?q) ... _}})))",
        &["(app/part #{{:a (x 1) :b (y 2)} {:a (x 3)} {:b (y 4)}})"],
    ),
    // Rules one way accepted and the other refused (F9), which both now
    // accept or both refuse.
    (
        "accepted/call-of-named-parts-beside-a-run",
        "(rule (deduce (?f :syntax-expansion* `(app/parted #{... ?t} #{... ?x})))
           (?f :syntax-form `(app/part #{... (assert {:the ?t}) ... (assert ?x)})))",
        &["(app/part #{(assert {:the 1}) (assert 2)})"],
    ),
    (
        "refused/run-where-one-form-stands",
        "(rule (deduce (?f :syntax-expansion* `(app/parted ?a)))
           (?f :syntax-form `(app/part #{... (assert ?a)})))",
        &["(app/part #{(assert 2) (assert 1)})"],
    ),
    (
        "accepted/run-under-a-key",
        "(rule (deduce (?f :syntax-expansion* `(app/parted #{... ?a})))
           (?f :syntax-form `(app/do {:effect #{... (assert ?a)} ... ?keys})))",
        &["(app/do {:effect #{(assert 1)} :when 2})"],
    ),
    (
        "accepted/run-inside-a-run",
        "(rule (deduce (?f :syntax-expansion* `(app/parted #{... ?a})))
           (?f :syntax-form `(app/part #{... [?a ... ?r]})))",
        &["(app/part #{[1 2 3] [4]})"],
    ),
    (
        "keys/after-positional",
        "(rule (deduce (?f :syntax-expansion* `(app/list ?first ... ?rest)))
           (?f :syntax-form `(app/call ?first ... ?rest)))",
        &["(app/call 1 2 :k 3)", "(app/call 1)"],
    ),
    (
        "keys/pairs-after-parts",
        "(rule (deduce (?f :syntax-expansion* `(app/do {:effect #{... ?fact} ... {?key ?value}})))
           (?f :syntax-form `(app/facts #{... ?fact} ... {?key ?value})))",
        &["(app/facts #{(a) (b)} :when #{(c)})", "(app/facts #{(a)})"],
    ),
    (
        "keys/keyword-named-in-order",
        "(rule (deduce (?f :syntax-expansion* `(app/do {:first ?x :second ?y ... {?key ?value}})))
           (?f :syntax-form `(app/named ?x ?y ... {?key ?value})))",
        &["(app/named :a 1 :b 2)", "(app/named 1 2 :b 2)"],
    ),
    (
        "keys/pair-left-to-later-parts",
        "(rule (deduce (?f :syntax-expansion* `(app/do {:first ?x :second ?y ... {?key ?value}})))
           (?f :syntax-form `(app/later ... {?key ?value} ?x ?y)))",
        &["(app/later :a 1 :b 2)", "(app/later :a 1 3 4)"],
    ),
    (
        "keys/keyword-twice",
        "(rule (deduce (?f :syntax-expansion* `(app/do {:first 1 ... {?key ?value}})))
           (?f :syntax-form `(app/again ... {?key ?value})))",
        &["(app/again :a 1 :a 2)", "(app/again :a 1 :b 2)"],
    ),
    (
        "keys/left-out",
        "(rule (deduce (?f :syntax-expansion* `(app/list ... ?premises)))
           (?f :syntax-form `(app/opt {:when (option #{... ?premises}) ... ?keys})))",
        &["(app/opt {:when #{(a) (b)} :x 1})", "(app/opt {:x 1})"],
    ),
    // A key written under no `(option …)` has to be there, whatever its
    // pattern (#1685).
    (
        "keys/required",
        "(rule (deduce (?f :syntax-expansion* `(app/list ... ?premises)))
           (?f :syntax-form `(app/opt {:when #{... ?premises} ... ?keys})))",
        &["(app/opt {:when #{(a) (b)} :x 1})", "(app/opt {:x 1})"],
    ),
    (
        "keys/required-tell-parts-apart",
        "(rule (deduce (?f :syntax-expansion* `(app/parted #{... ?x} #{... ?y})))
           (?f :syntax-form `(app/part #{... {:a ?x} ... {:b ?y}})))",
        &[
            "(app/part #{{:a 1} {:b 2} {:a 3}})",
            "(app/part #{{:a 1 :b 2}})",
        ],
    ),
    (
        "members/each-pair",
        "(concept :t/pair :the app.t/pair :as any)
         (rule (deduce (?f :t/pair* [?a ?b]))
           (?f :syntax-form `(app/pairs #{... ?members}))
           (?members collection-member ?a)
           (?members collection-member ?b))
         (rule (deduce (?f :syntax-expansion* `(app/list ... ?all)))
           (?f :syntax-form `(app/pairs ?any))
           (?f :t/pair* ?each) (?all = (distinct ?each)))",
        &["(app/pairs #{1 2})"],
    ),
    (
        "set/gathered-among-members",
        "(concept :t/member :the app.t/member :as any)
         (rule (deduce (?f :t/member* ?m))
           (?f :syntax-form `(app/set #{... ?members}))
           (?members collection-member ?m))
         (rule (deduce (?f :syntax-expansion* `(app/both #{:more ... ?all} [:first ... ?all])))
           (?f :syntax-form `(app/set ?any))
           (?f :t/member* ?each) (?all = (distinct ?each)))",
        &["(app/set #{1 (two) 3})", "(app/set #{})"],
    ),
    // Keys a form may leave out, more than a rule for each choice of them
    // could be made for: one written back under a key, one whose members a
    // template spreads, and one of a form inside.
    (
        "keys/many-left-out",
        "(rule (deduce (?f :syntax-expansion* `(assert (?p {:app/name ?name :app/a (option ?a)
             :app/b (option ?b) :app/c (option ?c) :app/d (option ?d) :app/e (option ?e)}))))
           (?f :syntax-form `(app/person ?p {:name ?name :a (option ?a) :b (option ?b)
             :c (option ?c) :d (option ?d) :e (option ?e)})))",
        &[
            "(app/person p:1 {:name \"x\" :a 1 :b 2 :c 3 :d 4 :e 5})",
            "(app/person p:1 {:name \"x\" :b 2 :e (f 5)})",
            "(app/person p:1 {:name \"x\"})",
            "(app/person p:1 {:a 1})",
        ],
    ),
    (
        "keys/many-sets-left-out",
        "(rule (deduce (?f :syntax-expansion* `(app/all #{(p) ... ?a} [... ?b] [... ?c] #{... (is ?d)})))
           (?f :syntax-form `(app/sets {:a (option #{... ?a}) :b (option #{... ?b})
             :c (option #{... ?c}) :d (option #{... ?d})})))",
        &[
            "(app/sets {:a #{1 2} :c #{3} :d #{4 5}})",
            "(app/sets {:b #{1}})",
        ],
    ),
    (
        "keys/left-out-of-a-form-inside",
        "(rule (deduce (?f :syntax-expansion* `(assert (?p :app/name ?name :app/nick (option ?nick)))))
           (?f :syntax-form `(app/add (person ?p {:name ?name :nick (option ?nick)}))))",
        &[
            "(app/add (person p:1 {:name \"x\" :nick \"y\"}))",
            "(app/add (person p:1 {:name \"x\"}))",
        ],
    ),
    (
        "keys/sets-left-out-of-a-map",
        "(rule (deduce (?f :syntax-expansion* `(app/all #{(p) ... ?a} [... ?b] [... ?c] {:z 1 ... ?rest})))
           (?f :syntax-form `(app/sets 1 {:a (option #{... ?a}) :b (option #{... ?b})
             :c (option [... ?c]) :d _ ... ?rest})))",
        &[
            "(app/sets 1 {:a #{1 2} :c [3] :d 4 :e 5})",
            "(app/sets 1 {:b #{1} :d 4})",
            "(app/sets 1 {:b #{1}})",
            "(app/sets 1 {:b 1 :d 4})",
        ],
    ),
    // The keyword pairs of a form one at a time, and the entry of a map
    // whatever its key.
    (
        "pairs/apart",
        "(rule (deduce (?f :syntax-expansion* `(app/do {:effect #{... (assert (?who ?key ?value))}
             :keys [... ?key]})))
           (?f :syntax-form `(app/put ?who ... {?key ?value})))
         (rule (deduce (?f :syntax-expansion* `(app/do {:with [... ?value] ... {?key ?value}})))
           (?f :syntax-form `(app/both ... {?key ?value} ... ?last)))",
        &[
            "(app/put person:1 :app/name \"A\" :app/age 3)",
            "(app/put person:1)",
            "(app/put person:1 2 :app/age 3)",
            "(app/both :b 1 :a (f 2) 3)",
        ],
    ),
    (
        "map/any-key",
        "(rule (deduce (?f :syntax-expansion* `(assert (?who ?key ?value))))
           (?f :syntax-form `(app/each ?who {?key ?value})))",
        &[
            "(app/each person:1 {:app/name \"C\"})",
            "(app/each person:1 {:app/name \"C\" :b 1})",
            "(app/each person:1 {})",
            "(app/each person:1 #{1})",
        ],
    ),
    // A set is no map and a map no set, and what `...` took under two keys, or
    // of two sets, is one.
    (
        "set/of-a-map",
        "(rule (deduce (?f :syntax-expansion* `(app/out #{... ?a}))) (?f :syntax-form `(app/p {:c #{... ?a}})))",
        &["(app/p {:c {:b 1}})", "(app/p {:c {:b 1 :c 1}})", "(app/p {:c {}})", "(app/p {:c #{}})", "(app/p {:c #{1}})"],
    ),
    (
        "set/of-a-map-optional",
        "(rule (deduce (?f :syntax-expansion* `(app/out #{... ?a}))) (?f :syntax-form `(app/p {:a (option #{... ?a}) :b ?b})))",
        &["(app/p {:b 1 :a {:c 1}})", "(app/p {:b 1})", "(app/p {:b 1 :a #{2}})"],
    ),
    (
        "set/of-a-map-beside",
        "(rule (deduce (?f :syntax-expansion* `(app/out ?a))) (?f :syntax-form `(app/p #{1 ... _} ?a)))",
        &["(app/p {:b 1} 2)", "(app/p #{1} 2)", "(app/p #{1 3} 2)"],
    ),
    (
        "set/one-of-a-map",
        "(rule (deduce (?f :syntax-expansion* `(app/out ?m ?a))) (?f :syntax-form `(app/p #{?m} ?a)))",
        &["(app/p {:b 1} 2)", "(app/p #{1} 2)"],
    ),
    (
        "set/of-a-map-in-parts",
        "(rule (deduce (?f :syntax-expansion* `(app/out [... ?x]))) (?f :syntax-form `(app/p ... (in ?x #{... _}))))",
        &["(app/p (in 1 #{1}) (in 2 #{2 3}))", "(app/p (in 1 #{1}) (in 2 {:b 1}))", "(app/p (in 1 #{}))", "(app/p)"],
    ),
    (
        "map/of-a-set",
        "(rule (deduce (?f :syntax-expansion* `(app/out ?a))) (?f :syntax-form `(app/p {... _} ?a)))",
        &["(app/p #{1} 2)", "(app/p #{} 2)", "(app/p {} 2)", "(app/p {:b 1} 2)"],
    ),
    (
        "map/of-a-set-taken",
        "(rule (deduce (?f :syntax-expansion* `(app/out {... ?r} ?a))) (?f :syntax-form `(app/p {... ?r} ?a)))",
        &["(app/p #{1} 2)", "(app/p {:b 1} 2)"],
    ),
    (
        "map/of-a-set-all-optional",
        "(rule (deduce (?f :syntax-expansion* `(app/out {:a (option ?a)} ?b))) (?f :syntax-form `(app/p {:a (option ?a) ... _} ?b)))",
        &["(app/p #{1} 2)", "(app/p {:c 1} 2)", "(app/p {:a 1} 2)"],
    ),
    (
        "map/of-a-set-in-parts",
        "(rule (deduce (?f :syntax-expansion* `(app/out [... ?x]))) (?f :syntax-form `(app/p ... (in ?x {... _}))))",
        &["(app/p (in 1 {}) (in 2 {:a 1}))", "(app/p (in 1 {:a 1}) (in 2 #{1}))", "(app/p)"],
    ),
    (
        "optional/one-run-twice",
        "(rule (deduce (?f :syntax-expansion* `(app/out [... ?a] ?x))) (?f :syntax-form `(app/p {:b (option [... ?a]) :d (option [... ?a]) :x ?x})))",
        &["(app/p {:x 1})", "(app/p {:x 1 :b [2]})", "(app/p {:x 1 :d [2]})", "(app/p {:x 1 :b [2] :d []})", "(app/p {:x 1 :b [2] :d [2]})", "(app/p {:x 1 :b []})"],
    ),
    (
        "optional/run-in-a-set-too",
        "(rule (deduce (?f :syntax-expansion* `(app/out #{... ?a}))) (?f :syntax-form `(app/p {:b (option #{true ... ?a}) :a #{... ?a}})))",
        &["(app/p {:a #{2}})", "(app/p {:a #{}})", "(app/p {:a #{2} :b #{true 2}})", "(app/p {:a #{} :b #{true}})"],
    ),
    (
        "set/empty-and-rest",
        "(rule (deduce (?f :syntax-expansion* `(app/out #{... ?a}))) (?f :syntax-form `(app/p #{... ?a} #{9 ... ?a})))",
        &["(app/p #{} #{9})", "(app/p #{1} #{9 1})", "(app/p #{1} #{9})"],
    ),
    (
        "set/two-empty",
        "(rule (deduce (?f :syntax-expansion* `(app/out #{... ?a}))) (?f :syntax-form `(app/p #{... ?a} #{... ?a})))",
        &["(app/p #{} #{})", "(app/p #{1} #{1})", "(app/p #{1} #{2})"],
    ),
    (
        "map/any-key-beside-one",
        "(rule (deduce (?f :syntax-expansion* `(app/is ?key ?value ?a)))
           (?f :syntax-form `(app/beside 1 {:a ?a ?key ?value})))",
        &[
            "(app/beside 1 {:a 1 :b 2})",
            "(app/beside 1 {:a 1})",
            "(app/beside 1 {:a 1 :b 2 :c 3})",
        ],
    ),
    (
        "map/each-key-as-a-fact",
        "(concept :t/key :the app.t/key :as any)
         (rule (deduce (?f :t/key* [?key ?value])) (?f :syntax-form `(app/every 1 {?key ?value ... _})))
         (rule (deduce (?f :syntax-expansion* `(app/list ... ?all)))
           (?f :syntax-form `(app/every ... _)) (?f :t/key* ?each) (?all = (distinct ?each)))",
        &["(app/every 1 {:a 1 :b 2})", "(app/every 1 {:a 1})"],
    ),
    (
        "keys/left-out-and-asked-for",
        "(rule (deduce (?f :syntax-expansion* `(app/is ?a)))
           (?f :syntax-form `(app/ask {:a (option ?a) :b (option ?b)})) (keyword ?a))
         (rule (deduce (?f :syntax-expansion* `(app/none (is {:b (option ?b)}))))
           (?f :syntax-form `(app/ask {:b (option ?b)})))",
        &[
            "(app/ask {:a :k})",
            "(app/ask {:b 1})",
            "(app/ask {:a :k :b 1})",
        ],
    ),
    (
        "members/expansion-of-each",
        "(rule (deduce (?f :syntax-expansion* `(app/one ?m)))
           (?f :syntax-form `(app/any #{... ?members}))
           (?members collection-member ?m))",
        &["(app/any #{1})", "(app/any #{1 2})"],
    ),
    (
        "same/positional",
        "(rule (deduce (?f :syntax-expansion* `(app/twice ?x)))
           (?f :syntax-form `(app/same ?x ?x)))",
        &["(app/same 1 1)", "(app/same 1 2)", "(app/same (a 1) (a 1))"],
    ),
    (
        "same/sets",
        "(rule (deduce (?f :syntax-expansion* `(app/twice ?x)))
           (?f :syntax-form `(app/same ?x ?x)))",
        &["(app/same #{1 2} #{2 1})", "(app/same #{1 2} #{1 3})"],
    ),
    (
        "same/maps",
        "(rule (deduce (?f :syntax-expansion* `(app/twice ?x)))
           (?f :syntax-form `(app/same ?x ?x)))",
        &[
            "(app/same {:a 1 :b 2} {:b 2 :a 1})",
            "(app/same {:a 1 :b 2} {:b 1 :a 2})",
            "(app/same [1 {:a #{1 2}}] [1.0 {:a #{2.0 1}}])",
        ],
    ),
    // A number in a pattern is that number however either is written.
    (
        "same/numbers",
        "(rule (deduce (?f :syntax-expansion* `(app/one ?x)))
           (?f :syntax-form `(app/n 1 ?x)))
         (rule (deduce (?f :syntax-expansion* `(app/one-too ?x)))
           (?f :syntax-form `(app/m 1.0 ?x)))
         (rule (deduce (?f :syntax-expansion* `(app/inside ?x)))
           (?f :syntax-form `(app/in [1.0 ?x] #{2.0 3})))
         (rule (deduce (?f :syntax-expansion* `(app/twice ?x)))
           (?f :syntax-form `(app/same ?x ?x)))",
        &[
            "(app/n 1 :a)",
            "(app/n 1.0 :a)",
            "(app/n 1.5 :a)",
            "(app/m 1 :a)",
            "(app/m 1.0 :a)",
            "(app/m -1 :a)",
            "(app/in [1 :a] #{3.0 2})",
            "(app/in [1.0 :a] #{2 4})",
            "(app/same 1 1.0)",
            "(app/same 1 1.5)",
            "(app/same 1 \"1\")",
        ],
    ),
    (
        "template/repeated-part",
        "(rule (deduce (?f :syntax-expansion* `(app/list ... [?x ?x])))
           (?f :syntax-form `(app/dup ... ?x)))",
        &["(app/dup 1 2)"],
    ),
    (
        "template/part-after-rest",
        "(rule (deduce (?f :syntax-expansion* `(app/list ... ?rest ?first)))
           (?f :syntax-form `(app/rotate ?first ... ?rest)))",
        &["(app/rotate 1 2 3)"],
    ),
    (
        "template/fresh-variable",
        "(rule (deduce (?f :syntax-expansion* `(rule (deduce (?e :t/b ?v)) (?e :t/a ?mid) (?mid :t/c ?v))))
           (?f :syntax-form `(app/through ?e ?v)))",
        &["(app/through ?x ?y)"],
    ),
    (
        "unless/form-pattern",
        "(rule (deduce (?f :syntax-expansion* `(app/plain ?x)))
           (?f :syntax-form `(app/greet ?x))
           (unless (?f :syntax-form `(app/greet :world))))",
        &["(app/greet :world)", "(app/greet :moon)"],
    ),
    (
        "unless/form-pattern-shares-variable",
        "(rule (deduce (?f :syntax-expansion* `(app/plain ?x)))
           (?f :syntax-form `(app/greet ?x ... ?rest))
           (unless (?f :syntax-form `(app/greet ?x ?x))))",
        &["(app/greet 1 1)", "(app/greet 1 2)"],
    ),
    (
        "unless/gathered-relation",
        "(concept :t/item :the app.t/item :as any)
         (concept :t/count :the app.t/count :as integer)
         (rule (deduce (?f :t/item* ?x))
           (?f :syntax-form `(app/bag #{... ?members}))
           (?members collection-member ?x))
         (rule (deduce (?f :t/count ?n))
           (?f :syntax-form `(app/bag ?any))
           (?f :t/item* ?each) (?n = (count ?each)))
         (rule (deduce (?f :syntax-expansion* `(app/empty)))
           (?f :syntax-form `(app/bag ?any))
           (unless (?f :t/count ?n)))",
        &["(app/bag #{})", "(app/bag #{1 2})"],
    ),
    (
        "fold/gathered-read-again",
        "(concept :t/item :the app.t/item :as any)
         (concept :t/count :the app.t/count :as integer)
         (rule (deduce (?f :t/item* ?x))
           (?f :syntax-form `(app/bag #{... ?members}))
           (?members collection-member ?x))
         (rule (deduce (?f :t/count ?n))
           (?f :syntax-form `(app/bag ?any))
           (?f :t/item* ?each) (?n = (count ?each)))
         (rule (deduce (?f :syntax-expansion* `(app/counted ?n)))
           (?f :syntax-form `(app/bag ?any))
           (?f :t/count ?n))",
        &["(app/bag #{1 2})"],
    ),
    (
        "one/two-rules-one-value",
        "(concept :t/kind :the app.t/kind :as text)
         (rule (deduce (?f :t/kind \"a\")) (?f :syntax-form `(app/kind ?x)))
         (rule (deduce (?f :t/kind \"b\")) (?f :syntax-form `(app/kind ?x)))
         (rule (deduce (?f :syntax-expansion* `(app/is ?k)))
           (?f :syntax-form `(app/kind ?x))
           (?f :t/kind ?k))",
        &["(app/kind 1)"],
    ),
    (
        "formula/supplied-in-rule",
        "(rule (deduce (?f :syntax-expansion* `(app/read ?t)))
           (?f :syntax-form `(app/parse ?s))
           ({:text ?s} syntax-read {:at 0 :tree ?t}))",
        &["(app/parse \"(a 1)\")"],
    ),
    // A rule is told from another by its entity: one rule written more
    // than once is one rule, and a refusal names each rule by its name,
    // or the relation it concludes, and the first characters of its
    // entity, the same both ways.
    (
        "told/one-rule-two-names",
        "(rule (deduce (?f :syntax-expansion* `(app/list ?x))) @name :app/one
           (?f :syntax-form `(app/wrap ?x)))
         (rule (deduce (?form :syntax-expansion* `(app/list ?part))) @name :app/other
           (?form :syntax-form `(app/wrap ?part)))",
        &["(app/wrap 1)"],
    ),
    (
        "told/one-rule-no-name-twice",
        "(rule (deduce (?f :syntax-expansion* `(app/list ?x)))
           (?f :syntax-form `(app/wrap ?x)))
         (rule (deduce (?form :syntax-expansion* `(app/list ?part)))
           (?form :syntax-form `(app/wrap ?part)))",
        &["(app/wrap 1)"],
    ),
    (
        "told/two-rules-one-name",
        "(rule (deduce (?f :syntax-expansion* `(app/list ?x))) @name :app/one
           (?f :syntax-form `(app/wrap ?x)))
         (rule (deduce (?f :syntax-expansion* `(app/pair ?x ?x))) @name :app/one
           (?f :syntax-form `(app/wrap ?x)))",
        &["(app/wrap 1)"],
    ),
    (
        "told/two-rules-no-name",
        "(rule (deduce (?f :syntax-expansion* `(app/list ?x)))
           (?f :syntax-form `(app/wrap ?x)))
         (rule (deduce (?f :syntax-expansion* `(app/pair ?x ?x)))
           (?f :syntax-form `(app/wrap ?x)))",
        &["(app/wrap 1)"],
    ),
    (
        "told/a-rule-twice-and-another",
        "(rule (deduce (?f :syntax-expansion* `(app/list ?x)))
           (?f :syntax-form `(app/wrap ?x)))
         (rule (deduce (?f :syntax-expansion* `(app/pair ?x ?x))) @name :app/pair
           (?f :syntax-form `(app/wrap ?x)))
         (rule (deduce (?form :syntax-expansion* `(app/list ?part))) @name :app/list
           (?form :syntax-form `(app/wrap ?part)))",
        &["(app/wrap 1)"],
    ),
    (
        "told/premises-in-another-order",
        "(concept :t/member :the app.t/member :as any)
         (rule (deduce (?f :t/member* ?m)) @name :app/member
           (?f :syntax-form `(app/set #{... ?members}))
           (?members collection-member ?m))
         (rule (deduce (?f :syntax-expansion* `(app/members #{... ?all}))) @name :app/gather
           (?f :syntax-form `(app/set ?any))
           (?f :t/member* ?each) (?all = (distinct ?each)))
         (rule (deduce (?form :syntax-expansion* `(app/members #{... ?every})))
           (?form :t/member* ?each) (?every = (distinct ?each))
           (?form :syntax-form `(app/set ?whole)))
         (rule (deduce (?form :t/member* ?one))
           (?form :syntax-form `(app/set #{... ?every}))
           (?every collection-member ?one))",
        &["(app/set #{1 2 3})", "(app/set #{})"],
    ),
    (
        "told/an-expansion-and-a-result",
        "(rule (deduce (?f :syntax-expansion* `(app/list ?x)))
           (?f :syntax-form `(app/wrap ?x)))
         (rule (deduce (?f :syntax-induction* `(induce {:assert #{(?x :t/seen true)}}))) @name :app/seen
           (?f :syntax-form `(app/wrap ?x)))",
        &["(app/wrap t:1)"],
    ),
];

/// What took the members of a set read as one value by a premise that is
/// not about its members: the engine holds it as the list of them.
const READ_AS_ONE: &str = "6. what took the members of a set, read as one value";

/// A variable for the key of a map beside other entries, `{:a ?a ?key ?value}`
/// and `{?key ?value ... _}`: the notation's matcher takes it in a map of
/// that entry alone, and the engine reads it.
const ANY_KEY: &str = "9. a map key that is a variable, beside other entries";

/// A form's keyword pairs are read out once where the form is kept,
/// from its first keyword on, and the notation's matcher reads them
/// from where the pattern says `... {?key ?value}`. The two differ for
/// a pattern that names a keyword's place in order before the pairs, for
/// one that names parts after them which the last pairs would fill, and
/// for a form that says a keyword twice, which is kept with no pairs
/// read out.
const PAIRS_BY_PATTERN: &str = "13. keyword pairs read from where the pattern says";

/// A part of a set that holds a map or a set, beside other parts: the
/// engine-alone lowering tells a part by one pattern over a member, and
/// such a part is told by more than one.
const PART_HOLDS_A_MAP: &str = "14. a part of a set that holds a map or a set";

/// A rule one way accepts and the other refuses, found by the review of
/// the set pattern (its F9): `...` inside a pattern written after `...`,
/// which the notation's matcher does not say and the engine does.
const ONE_WAY_ACCEPTS: &str = "15. a rule one way accepts and the other refuses";

/// Both ways refuse the rule, in different words: the inversion says
/// that no form could fit or nothing could be filled, the engine-alone
/// lowering that it cannot say it yet, or each quotes the rule it
/// lowered to.
const WORDING: &str = "12. both refuse, in different words";

/// Two rules that conclude one value of a relation from one form, stored
/// in one commit: the rule whose entity sorts later gives the value
/// (#2149), and the inversion lowers each rule to another rule, of another
/// entity, so the two ways may keep different ones.
const TIE_BY_ENTITY: &str = "16. two rules of one value stored together, told by their entities";

/// The parts of the cases where the two ways differ today, each with
/// its reason: the entry of `design/macros/engine-gaps.md` it belongs
/// to. A case named whole is one whose rules the engine-alone lowering
/// refuses and the inversion accepts. See the [module](self).
const GAPS: &[(&str, &str)] = &[
    ("own/one/two-rules-one-value/0", TIE_BY_ENTITY),
    ("own/keys/keyword-named-in-order/0", PAIRS_BY_PATTERN),
    ("own/keys/keyword-twice/0", PAIRS_BY_PATTERN),
    ("own/keys/pair-left-to-later-parts/0", PAIRS_BY_PATTERN),
    ("own/map/any-key-beside-one/0", ANY_KEY),
    ("own/map/each-key-as-a-fact/0", ANY_KEY),
    ("own/map/each-key-as-a-fact/1", ANY_KEY),
    ("own/parted/map-of-both", PART_HOLDS_A_MAP),
    ("own/accepted/run-inside-a-run", ONE_WAY_ACCEPTS),
    ("own/rest/anything-else-in-each", ONE_WAY_ACCEPTS),
    ("own/set/of-a-map-in-parts", ONE_WAY_ACCEPTS),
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
    ("what_the_engine_could_not_say_is_said#12", READ_AS_ONE),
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
                            read.names(&expanded.through),
                            expanded.warnings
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

/// What each form of a `parted/` case of [`OWN`] comes to, whichever
/// way it is evaluated: the one form it expands to, or `None` where no
/// rule takes it. The two ways are not only alike, they give what was
/// decided a set pattern means.
const PARTED: &[(&str, &[Option<&str>])] = &[
    ("parted/empty", &[Some("(app/none)"), None, None]),
    ("parted/one", &[None, Some("(app/one)"), None]),
    ("parted/one-pattern", &[Some("(app/one)"), None, None, None]),
    (
        "parted/two-patterns",
        &[Some("(app/pair)"), Some("(app/pair)"), None, None, None],
    ),
    (
        "parted/two-patterns-other-order",
        &[Some("(app/pair)"), Some("(app/pair)"), None, None, None],
    ),
    (
        "parted/runs",
        &[
            Some("(app/parted #{1 3} #{[2 retract]})"),
            Some("(app/parted #{} #{[2 retract]})"),
            Some("(app/parted #{1} #{})"),
            Some("(app/parted #{} #{})"),
            None,
        ],
    ),
    (
        "parted/runs-other-order",
        &[
            Some("(app/parted #{1 3} #{[2 retract]})"),
            Some("(app/parted #{} #{[2 retract]})"),
            Some("(app/parted #{1} #{})"),
            Some("(app/parted #{} #{})"),
            None,
        ],
    ),
    (
        "parted/runs-open",
        &[
            Some("(app/parted #{1 3} #{[2 retract]})"),
            Some("(app/parted #{1} #{[2 retract]})"),
            Some("(app/parted #{} #{})"),
            Some("(app/parted #{} #{})"),
        ],
    ),
    (
        "parted/runs-open-other-order",
        &[
            Some("(app/parted #{1 3} #{[2 retract]})"),
            Some("(app/parted #{1} #{[2 retract]})"),
            Some("(app/parted #{} #{})"),
            Some("(app/parted #{} #{})"),
        ],
    ),
    (
        "parted/runs-open-blank-first",
        &[
            Some("(app/parted #{1 3} #{[2 retract]})"),
            Some("(app/parted #{1} #{[2 retract]})"),
            Some("(app/parted #{} #{})"),
            Some("(app/parted #{} #{})"),
        ],
    ),
    (
        "parted/runs-others",
        &[
            Some("(app/parted #{1 3} #{retract} #{})"),
            Some("(app/parted #{1} #{retract} #{5 :six})"),
            Some("(app/parted #{} #{} #{5})"),
            Some("(app/parted #{} #{} #{})"),
        ],
    ),
    (
        "parted/runs-others-other-order",
        &[
            Some("(app/parted #{1 3} #{retract} #{})"),
            Some("(app/parted #{1} #{retract} #{5 :six})"),
            Some("(app/parted #{} #{} #{5})"),
            Some("(app/parted #{} #{} #{})"),
        ],
    ),
    (
        "parted/runs-any-order-of-members",
        &[
            Some("(app/parted #{1 3} #{2 9})"),
            Some("(app/parted #{1 3} #{2 9})"),
            Some("(app/parted #{1 3} #{2 9})"),
        ],
    ),
    (
        "parted/others-into-a-list",
        &[Some("(app/parted [1 3])"), Some("(app/parted [1 3])")],
    ),
    (
        "parted/variable-twice-in-a-run",
        &[Some("(app/parted #{a b} #{a})")],
    ),
];

/// A set pattern parts a set, the same whichever way the rule is
/// evaluated and in whichever order its parts are written: a part
/// without `...` is a member written out, `... PATTERN` takes every
/// member that fits it, `assert` is taken by the part that names it
/// and not by the part that takes any operator, a member that fits no
/// part means no match, and `...` and `... ?other` let the others
/// through.
#[dialog_common::test]
async fn a_set_pattern_parts_a_set_the_same_both_ways() -> Result<()> {
    for (name, expected) in PARTED {
        let (_, rules, forms) = OWN
            .iter()
            .find(|(own, _, _)| own == name)
            .with_context(|| format!("the case {name}"))?;
        assert_eq!(forms.len(), expected.len(), "{name}");
        let written = trees(rules)?;
        let mut asked = Vec::new();
        for form in *forms {
            asked.extend(trees(form)?);
        }
        for eval in [Eval::Inverted, Eval::Engine] {
            let read = Rules::of_by(&written, eval)
                .map_err(|error| anyhow::anyhow!("{name} by {eval:?}: {error}"))?;
            let (operator, _profile) = test_session_with_peer().await;
            let expanded = read.expand(&asked, &operator).await?;
            for ((form, expanded), expected) in forms.iter().zip(expanded).zip(*expected) {
                let came: Option<Vec<String>> = match expanded {
                    Ok(expanded) => Some(expanded.forms.iter().map(said).collect()),
                    Err(
                        dialog_notation::Error::Unknown(_) | dialog_notation::Error::Lacking(..),
                    ) => None,
                    Err(error) => anyhow::bail!("{name} by {eval:?}: {form}: {error}"),
                };
                let expected = match expected {
                    Some(text) => Some(trees(text)?.iter().map(said).collect::<Vec<_>>()),
                    None => None,
                };
                assert_eq!(
                    came, expected,
                    "{name} by {eval:?}: {form} comes to {expected:?}"
                );
            }
        }
    }
    Ok(())
}

/// A set pattern whose parts do not say which of them holds a member
/// is refused where the rule is read, the same both ways, each with the
/// engine's own reason.
#[dialog_common::test]
async fn a_set_pattern_that_cannot_part_a_set_is_refused_both_ways() -> Result<()> {
    use dialog_notation::{CollectedError, Error};
    use dialog_query::SetPatternError;
    for eval in [Eval::Inverted, Eval::Engine] {
        for (name, equal) in [
            ("parted/open-maps-refused", true),
            ("parted/maps-alike-refused", true),
            ("parted/maps-alike-other-order-refused", true),
            ("parted/equal-parts-refused", true),
            ("parted/first-and-rest-refused", false),
        ] {
            let (_, rules, _) = OWN
                .iter()
                .find(|(own, _, _)| *own == name)
                .with_context(|| format!("the case {name}"))?;
            let refused = Rules::of_by(&trees(rules)?, eval).map(|_| ());
            assert!(
                matches!(
                    (&refused, equal),
                    (
                        Err(Error::SetPattern(
                            _,
                            SetPatternError::EqualSpecificity { .. }
                        )),
                        true
                    ) | (
                        Err(Error::SetPattern(_, SetPatternError::VariablePart { .. })),
                        false
                    )
                ),
                "{name} by {eval:?}: {refused:?}"
            );
        }
        // A variable two runs name.
        let (_, rules, _) = OWN
            .iter()
            .find(|(own, _, _)| *own == "parted/shared-variable-refused")
            .context("the case parted/shared-variable-refused")?;
        let refused = Rules::of_by(&trees(rules)?, eval).map(|_| ());
        assert!(
            matches!(
                &refused,
                Err(Error::Collected(CollectedError::Premise { name, .. })) if &**name == "a"
            ),
            "by {eval:?}: {refused:?}"
        );
    }
    Ok(())
}

/// The rows of `:syntax-origin*` `eval` gives for `case`, each as it is
/// compared and as it is shown: the form, the kind, what was concluded
/// and the entity of the rule. `None` where the rules are refused or
/// the engine fails.
async fn origin(case: &Case, eval: Eval) -> Result<Option<BTreeMap<String, String>>> {
    let written = trees(&case.rules).with_context(|| format!("the rules of {}", case.name))?;
    let Ok(read) = Rules::of_by(&written, eval) else {
        return Ok(None);
    };
    let mut forms = Vec::new();
    for form in &case.forms {
        forms.extend(trees(form).with_context(|| format!("a form of {}", case.name))?);
    }
    let (operator, _profile) = test_session_with_peer().await;
    let Ok((_, rows)) = read.expand_with_origin(&forms, &operator).await else {
        return Ok(None);
    };
    Ok(Some(
        rows.iter()
            .map(|row| {
                (
                    format!(
                        "{} {} {} {}",
                        said(&row.form),
                        row.relation.kind(),
                        said(&row.concluded),
                        row.rule
                    ),
                    format!(
                        "{} {} {} {}",
                        row.form,
                        row.relation.kind(),
                        row.concluded,
                        row.rule
                    ),
                )
            })
            .collect(),
    ))
}

/// Which rule concluded is the same both ways: for every case the two
/// ways expand alike, each gives the same rows of `:syntax-origin*`,
/// about each written form, each form it was expanded to and each form
/// inside one, with the same entity for the rule. A case [`GAPS`] lists
/// a part of is left out: there the two ways do not conclude the same,
/// so neither do they say the same of what they concluded.
#[dialog_common::test]
async fn the_origin_of_every_conclusion_is_the_same_both_ways() -> Result<()> {
    let cases = cases()?;
    let listed: BTreeSet<&str> = GAPS
        .iter()
        .map(
            |(name, _)| match cases.iter().any(|case| case.name == *name) {
                true => *name,
                false => name.rsplit_once('/').map_or(*name, |(case, _)| case),
            },
        )
        .collect();
    let (mut compared, mut rows) = (0, 0);
    let mut wrong = Vec::new();
    for case in &cases {
        if case.forms.is_empty() || listed.contains(case.name.as_str()) {
            continue;
        }
        let (Some(inverted), Some(engine)) = (
            origin(case, Eval::Inverted).await?,
            origin(case, Eval::Engine).await?,
        ) else {
            continue;
        };
        compared += 1;
        rows += engine.len();
        if inverted.keys().ne(engine.keys()) {
            let only = |one: &BTreeMap<String, String>, other: &BTreeMap<String, String>| {
                one.iter()
                    .filter(|(key, _)| !other.contains_key(*key))
                    .map(|(_, shown)| format!("    {shown}"))
                    .collect::<Vec<_>>()
                    .join("\n")
            };
            wrong.push(format!(
                "{}\n  the inversion alone:\n{}\n  the engine alone:\n{}",
                case.name,
                only(&inverted, &engine),
                only(&engine, &inverted)
            ));
        }
    }
    println!("{compared} cases compared, {rows} rows of origin");
    assert!(wrong.is_empty(), "{}", wrong.join("\n\n"));
    assert!(rows > 0, "some case concludes something");
    Ok(())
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

/// One line of what the driver wrote down (`SYNTAX_RECORD`): a text of
/// rules read, and the forms expanded by it, none where it was only
/// read, with the test that asked.
#[cfg(not(target_arch = "wasm32"))]
#[derive(Deserialize)]
struct Line {
    test: String,
    rules: String,
    forms: Vec<String>,
}

/// The cases of the fixture made of the lines the driver wrote down:
/// for each test, each distinct pair of rules and forms once in the
/// order it was first written, a text of rules left out where it was
/// only read and some test expanded forms by it, named `test#n` from
/// one. The tests are in the order of their names.
#[cfg(not(target_arch = "wasm32"))]
fn recorded(lines: &str) -> Result<Vec<Case>> {
    let mut tests: BTreeMap<String, Vec<(String, Vec<String>)>> = BTreeMap::new();
    for line in lines.lines().filter(|line| !line.trim().is_empty()) {
        let line: Line = serde_json::from_str(line)?;
        let pairs = tests.entry(line.test).or_default();
        let pair = (line.rules, line.forms);
        if !pairs.contains(&pair) {
            pairs.push(pair);
        }
    }
    // Every text of rules some test expanded forms by.
    let expanded: BTreeSet<&str> = tests
        .values()
        .flatten()
        .filter(|(_, forms)| !forms.is_empty())
        .map(|(rules, _)| rules.as_str())
        .collect();
    let mut cases = Vec::new();
    for (test, pairs) in &tests {
        let kept = pairs
            .iter()
            .filter(|(rules, forms)| !forms.is_empty() || !expanded.contains(rules.as_str()));
        for (at, (rules, forms)) in kept.enumerate() {
            cases.push(Case {
                name: format!("{test}#{}", at + 1),
                rules: rules.clone(),
                forms: forms.clone(),
            });
        }
    }
    Ok(cases)
}

/// Makes `fixtures/syntax-differential.json` again of the file
/// `SYNTAX_RECORDED` names, which the driver wrote while the tests of
/// `tests/syntax_rules_engine.rs` ran with `SYNTAX_RECORD` naming it
/// (see the [module](self)). It asserts nothing and is run by name when
/// those tests change.
///
/// Native only: it reads and writes files of the repository, which a
/// test in a browser cannot. Nothing covers it there, and nothing has
/// to: the fixture it writes is read on both
/// (`the_engine_alone_and_the_inversion_give_the_same`).
#[cfg(not(target_arch = "wasm32"))]
#[test]
#[ignore = "writes the fixture; run by name with SYNTAX_RECORDED naming what the driver wrote"]
fn the_fixture_is_made_of_what_the_driver_wrote_down() -> Result<()> {
    let from = std::env::var_os("SYNTAX_RECORDED")
        .context("SYNTAX_RECORDED names the file the driver wrote")?;
    let cases = recorded(&std::fs::read_to_string(&from)?)?;
    let mut written = Vec::new();
    let mut serializer = serde_json::Serializer::with_formatter(
        &mut written,
        serde_json::ser::PrettyFormatter::with_indent(b" "),
    );
    cases.serialize(&mut serializer)?;
    let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/syntax-differential.json");
    std::fs::write(&fixture, written)?;
    println!("{} cases written to {}", cases.len(), fixture.display());
    Ok(())
}

/// The fixture's cases are made of the driver's lines as the module
/// says: a pair once, a text only read left out where a test expanded
/// by it, and each case named by its test and its place.
#[cfg(not(target_arch = "wasm32"))]
#[test]
fn what_the_driver_wrote_down_is_made_into_cases() -> Result<()> {
    let line = |test: &str, rules: &str, forms: &[&str]| {
        serde_json::json!({ "test": test, "rules": rules, "forms": forms }).to_string()
    };
    let lines = [
        line("later", "(r 1)", &[]),
        line("earlier", "(r 2)", &[]),
        line("later", "(r 1)", &["(a)"]),
        line("later", "(r 1)", &["(a)"]),
        line("later", "(r 3)", &[]),
        line("later", "(r 1)", &["(b)", "(c)"]),
        line("other", "(r 1)", &[]),
        line("other", "(r 4)", &[]),
    ]
    .join("\n");
    let case = |name: &str, rules: &str, forms: &[&str]| Case {
        name: name.to_string(),
        rules: rules.to_string(),
        forms: forms.iter().map(ToString::to_string).collect(),
    };
    assert_eq!(
        recorded(&lines)?,
        [
            case("earlier#1", "(r 2)", &[]),
            case("later#1", "(r 1)", &["(a)"]),
            case("later#2", "(r 3)", &[]),
            case("later#3", "(r 1)", &["(b)", "(c)"]),
            case("other#1", "(r 4)", &[]),
        ]
    );
    Ok(())
}
