//! One rule is one rule however it is written: every spelling of it is
//! stored under one entity, so two replicas whose authors wrote it
//! differently hold one rule and not two (#1526, #1541).
//!
//! Each case here is written with a constant in place and tied by `=`,
//! either side first, its premises in every order and its variables
//! renamed, in each form a rule is written in.
//!
//! [`WHOLE`] lists rules whose spellings differ in more than that: the row
//! beside the map, a layer, a name, a `retract`. [`MACROS`] lists rules
//! about syntax, and [`SEVERAL`] rules that conclude or write several facts.
//!
//! A view, and a concept with a field that counts or gathers, are stored as
//! several rules: `tests/lists.rs` holds that the spelling of one does not
//! change them.
//!
//! This is not every spelling. Left out: arithmetic (an exchanged sum, `{:of ?n :with 1}` and `{:of 1 :with ?n}`, among it), `coalesce`,
//! a constant under a key or in a list, a variable a type is written on, which keeps its `=`, a number read as two
//! types, a head field named
//! in digits, and a body that arrives already stored, which nothing here
//! lifts.

use std::collections::BTreeSet;

use anyhow::{Result, anyhow};
use dialog_notation::compiler::check;
use dialog_notation::syntax_rules::stored;
use dialog_notation::{Analyzer, Step, Syntax, read};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

#[path = "support/spellings.rs"]
mod spellings;
use spellings::spellings;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "(concept :c/b :the xyz.c/b :as text)
    (concept :c/go :the xyz.c/go :as text)
    (concept :c/other :the xyz.c/other :as any)
    (concept :c/s :the xyz.c/s :as text)
    (concept :c/k :the xyz.c/k :as keyword)
    (concept :c/word :the xyz.c/word :as symbol)
    (concept :c/n :the xyz.c/n :as integer)
    (concept :c/m :the xyz.c/m :as integer)
    (concept :c/r :the xyz.c/r :as {:x text})
    (concept :c/card :the xyz.c/card :as {:name text :nick (option text)})
    (concept :c/page :the xyz.c/page :as {:html any})
    (concept :k/v :the xyz.k/v :as {:v text})
    (concept :k/any :the xyz.k/any :as {:v any})
    (concept :k/last :the xyz.k/last :as {:at any :item any})
    (concept :k/all :the xyz.k/all :as {:k text :all any})
    (concept :q/new :the xyz.q/new :as any)
    (concept :out/v :the xyz.out/v :as any)";

/// What a rule is written as, what it concludes at `VALUE` and its
/// premises at `%`.
const FORMS: [(&str, &str); 5] = [
    ("assert", "(rule (deduce (?t :out/v* VALUE)) %)"),
    (
        "assert, a record",
        "(rule (deduce (?t :k/any* {:v VALUE})) %)",
    ),
    (
        "deduce, core",
        "(deduce {:when #{%} :assert #{(?t :out/v* VALUE)}})",
    ),
    (
        "effect",
        "(rule (?t :c/go! ?o) @name :app/e % (assert (?t :out/v* VALUE)))",
    ),
    (
        "induce, core",
        "(induce {:when #{%} :assert #{(?t :out/v* VALUE)}})",
    ),
];

/// A rule: what it is called, and the ways it is written, each what it
/// concludes, or the whole form in [`WHOLE`], and its premises.
type Case = (
    &'static str,
    &'static [(&'static str, &'static [&'static str])],
);

const B: &str = "(?t :c/b ?b)";

const CASES: &[Case] = &[
    (
        "a keyword concluded",
        &[
            (":tui", &[B]),
            ("?v", &[B, "(?v = :tui)"]),
            ("?v", &[B, "(:tui = ?v)"]),
            ("?v", &[B, "(?v = ?w)", "(?w = :tui)"]),
        ],
    ),
    (
        "a text concluded",
        &[
            ("\"a\"", &[B]),
            ("?v", &[B, "(?v = \"a\")"]),
            ("?v", &[B, "(\"a\" = ?v)"]),
        ],
    ),
    (
        "a symbol concluded",
        &[
            ("'foo/bar", &[B]),
            ("`foo/bar", &[B]),
            ("?v", &[B, "(?v = 'foo/bar)"]),
            ("?v", &[B, "('foo/bar = ?v)"]),
            ("?v", &[B, "(`foo/bar = ?v)"]),
            ("?v", &[B, "(?v = ?w)", "(?w = 'foo/bar)"]),
            ("?v", &[B, "(?v = 'foo/bar)", "(?v = `foo/bar)"]),
        ],
    ),
    (
        "a symbol of no domain concluded",
        &[
            ("'option", &[B]),
            ("?v", &[B, "(?v = 'option)"]),
            ("?v", &[B, "('option = ?v)"]),
        ],
    ),
    (
        "a boolean concluded",
        &[
            ("true", &[B]),
            ("?v", &[B, "(?v = true)"]),
            ("?v", &[B, "(true = ?v)"]),
        ],
    ),
    (
        "an entity concluded",
        &[
            ("n:1", &[B]),
            ("?v", &[B, "(?v = n:1)"]),
            ("?v", &[B, "(n:1 = ?v)"]),
        ],
    ),
    (
        "a keyword read",
        &[
            ("?b", &[B, "(?t :c/k :tui)"]),
            ("?b", &[B, "(?t :c/k ?k)", "(?k = :tui)"]),
            ("?b", &[B, "(?t :c/k ?k)", "(:tui = ?k)"]),
        ],
    ),
    (
        "a symbol read",
        &[
            ("?b", &[B, "(?t :c/word 'foo/bar)"]),
            ("?b", &[B, "(?t :c/word ?w)", "(?w = 'foo/bar)"]),
            ("?b", &[B, "(?t :c/word ?w)", "(`foo/bar = ?w)"]),
        ],
    ),
    (
        "a symbol read as any value",
        &[
            ("?b", &[B, "(?t :c/other 'foo/bar)"]),
            ("?b", &[B, "(?t :c/other ?w)", "(?w = 'foo/bar)"]),
        ],
    ),
    (
        "a symbol read under `unless`",
        &[
            ("?b", &[B, "(unless (?t :c/word 'foo/bar))"]),
            ("?b", &[B, "(unless (?t :c/word ?w))", "(?w = 'foo/bar)"]),
        ],
    ),
    (
        "a symbol in a list",
        &[
            ("?b", &[B, "(?t :c/other ['foo/bar ?x])"]),
            ("?b", &[B, "(?t :c/other [?w ?x])", "(?w = 'foo/bar)"]),
        ],
    ),
    (
        "a text read under `unless`",
        &[
            ("?b", &[B, "(unless (?t :c/s \"a\"))"]),
            ("?b", &[B, "(unless (?t :c/s ?s))", "(?s = \"a\")"]),
        ],
    ),
    (
        "a text in a pattern",
        &[
            ("?b", &[B, "(?t :c/r {:x \"a\"})"]),
            ("?b", &[B, "(?t :c/r {:x ?x})", "(?x = \"a\")"]),
        ],
    ),
    (
        "two variables tied",
        &[
            ("?b", &[B, "(?t :c/s ?b)"]),
            ("?b", &[B, "(?t :c/s ?s)", "(?b = ?s)"]),
            ("?b", &[B, "(?t :c/s ?s)", "(?s = ?b)"]),
            ("?s", &[B, "(?t :c/s ?s)", "(?s = ?b)"]),
        ],
    ),
    (
        "an order turned",
        &[
            ("?b", &[B, "(?t :c/n ?n)", "(?n > 3)"]),
            ("?b", &[B, "(?t :c/n ?n)", "(3 < ?n)"]),
        ],
    ),
    (
        "an order of two reads turned",
        &[
            ("?b", &[B, "(?t :c/n ?n)", "(?t :c/m ?m)", "(?n >= ?m)"]),
            ("?b", &[B, "(?t :c/n ?n)", "(?t :c/m ?m)", "(?m <= ?n)"]),
        ],
    ),
    (
        "a number concluded",
        &[
            ("3", &[B]),
            ("?v", &[B, "(?v = 3)"]),
            ("?v", &[B, "(3 = ?v)"]),
            ("?v", &[B, "(?v = ?w)", "(?w = 3)"]),
        ],
    ),
    (
        "a number compared with",
        &[
            ("?b", &[B, "(?t :c/n ?n)", "(?n > 3)"]),
            ("?b", &[B, "(?t :c/n ?n)", "(?n > ?m)", "(?m = 3)"]),
        ],
    ),
    (
        "a number read",
        &[
            ("?b", &[B, "(?t :c/n 3)"]),
            ("?b", &[B, "(?t :c/n ?n)", "(?n = 3)"]),
        ],
    ),
];

/// The entity of the rule `text` is, beside [`CLAIMS`].
fn rule(text: &str) -> Result<String> {
    let checked = check(&Analyzer::new()?, &format!("{CLAIMS}\n{text}"));
    if let Some(refused) = checked.refusals().next() {
        return Err(anyhow!("{text}: {}", refused.message));
    }
    let rules: BTreeSet<String> = checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this().to_string()),
            Step::Induce(rule) => Some(rule.this().to_string()),
            _ => None,
        })
        .collect();
    match rules.is_empty() {
        true => Err(anyhow!("{text}: no rule")),
        false => Ok(rules.into_iter().collect::<Vec<_>>().join(" ")),
    }
}

/// Rules of the forms that a rule about layers, a named rule and a partial
/// record take, each a list of spellings of one rule, a whole form with its
/// premises at `%`. The row and the map of a rule are among them, and so are
/// a `concept` and a `rule` with the primitive form each stands for.
const WHOLE: &[Case] = &[
    (
        "a list made for the head alone",
        &[
            ("(rule (deduce (?t :out/v [?b 1])) %)", &[B]),
            ("(rule (deduce (?t :out/v ?w)) %)", &[B, "(?w = [?b 1])"]),
            ("(rule (deduce (?t :out/v ?w)) %)", &[B, "([?b 1] = ?w)"]),
            (
                "(rule (deduce (?t :out/v ?w)) %)",
                &[B, "(?w = [?b ?n])", "(?n = 1)"],
            ),
            (
                "(deduce {:when #{%} :assert #{(?t :out/v ?w)}})",
                &[B, "(?w = [?b 1])"],
            ),
        ],
    ),
    (
        "a record made for the head alone",
        &[
            (
                "(rule (deduce (?t :c/card {:name ?b :nick \"n\"})) %)",
                &[B],
            ),
            (
                "(rule (deduce (?t :c/card ?w)) %)",
                &[B, "(?w = {:nick \"n\" :name ?b})"],
            ),
            (
                "(deduce {:when #{%} :assert #{(?t :c/card ?w)}})",
                &[B, "(?w = {:name ?b :nick \"n\"})"],
            ),
        ],
    ),
    (
        "a set and a form made for the head alone",
        &[
            ("(rule (deduce (?t :out/v [#{1 2} `(app/f ?b)])) %)", &[B]),
            (
                "(rule (deduce (?t :out/v [?s ?f])) %)",
                &[B, "(?s = #{1 2})", "(?f = `(app/f ?b))"],
            ),
        ],
    ),
    (
        "a list in a list made for the head alone",
        &[
            ("(rule (deduce (?t :out/v [[?b 1] 2])) %)", &[B]),
            (
                "(rule (deduce (?t :out/v [?w 2])) %)",
                &[B, "(?w = [?b 1])"],
            ),
            (
                "(rule (deduce (?t :out/v ?u)) %)",
                &[B, "(?w = [?b 1])", "(?u = [?w 2])"],
            ),
        ],
    ),
    (
        "an empty set made for the head alone",
        &[
            ("(rule (deduce (?t :out/v #{})) %)", &[B]),
            ("(rule (deduce (?t :out/v ?w)) %)", &[B, "(?w = #{})"]),
            ("(rule (deduce (?t :out/v ?w)) %)", &[B, "(#{} = ?w)"]),
            (
                "(deduce {:when #{%} :assert #{(?t :out/v ?w)}})",
                &[B, "(?w = #{})"],
            ),
        ],
    ),
    (
        "an empty set in a list made for the head alone",
        &[
            ("(rule (deduce (?t :out/v [?b #{}])) %)", &[B]),
            (
                "(rule (deduce (?t :out/v ?w)) %)",
                &[B, "(?w = [?b ?e])", "(?e = #{})"],
            ),
        ],
    ),
    (
        "a list made for what a rule writes",
        &[
            ("(rule (?t :c/go! ?o) % (assert (?t :out/v [?o 1])))", &[B]),
            (
                "(rule (?t :c/go! ?o) % (assert (?t :out/v ?w)))",
                &[B, "(?w = [?o 1])"],
            ),
        ],
    ),
    (
        "a number concluded of a type, in the row and the map",
        &[
            ("(rule (deduce (?t :c/n 3)) %)", &[B]),
            ("(rule (deduce (?t :c/n ?v)) %)", &[B, "(?v = 3)"]),
            ("(deduce {:when #{%} :assert #{(?t :c/n 3)}})", &[B]),
            (
                "(deduce {:when #{%} :assert #{(?t :c/n ?v)}})",
                &[B, "(?v = 3)"],
            ),
        ],
    ),
    (
        "a number written, tied",
        &[
            (
                "(rule (?t :c/go! ?o) @name :app/e % (assert (?t :c/n 3)))",
                &[B],
            ),
            (
                "(rule (?t :c/go! ?o) @name :app/e % (assert (?t :c/n ?v)))",
                &[B, "(3 = ?v)"],
            ),
        ],
    ),
    (
        "a record picked by a field",
        &[
            (
                "(rule (deduce (?t :k/last {:at (max ?o) :item ?b})) %)",
                &[B, "(?t :c/other* ?o)"],
            ),
            (
                "(rule (deduce (?t :k/last {:at (max ?o) :item ?b})) %)",
                &[B, "(?t :c/other* ?o)"],
            ),
            (
                "(deduce {:when #{%} :assert #{(?t :k/last (max {:at ?o :item ?b} :by ?o))}})",
                &[B, "(?t :c/other* ?o)"],
            ),
            (
                "(deduce {:when #{%} :assert #{(?t :k/last (max ?r :by ?o))}})",
                &[B, "(?t :c/other* ?o)", "(?r = {:at ?o :item ?b})"],
            ),
        ],
    ),
    (
        "a record picked with a constant in it",
        &[
            (
                "(rule (deduce (?t :k/last {:at (max ?o) :item \"b\"})) %)",
                &["(?t :c/b \"b\")", "(?t :c/other* ?o)"],
            ),
            (
                "(rule (deduce (?t :k/last {:at (max ?o) :item ?b})) %)",
                &[B, "(?t :c/other* ?o)", "(?b = \"b\")"],
            ),
            (
                "(deduce {:when #{%} :assert #{(?t :k/last (max {:at ?o :item ?b} :by ?o))}})",
                &[B, "(?t :c/other* ?o)", "(?b = \"b\")"],
            ),
        ],
    ),
    (
        "a value picked by itself",
        &[
            (
                "(deduce {:when #{%} :assert #{(?t :out/v* (min ?o))}})",
                &["(?t :c/other* ?o)"],
            ),
            (
                "(deduce {:when #{%} :assert #{(?t :out/v* (min ?o :by ?o))}})",
                &["(?t :c/other* ?o)"],
            ),
        ],
    ),
    (
        "a constant beside a count",
        &[
            (
                "(deduce {:when #{%} :assert #{(?t :out/v* (count ?o)) (?t :c/k :red)}})",
                &["(?t :c/other* _)", "(?t :c/other* ?o)"],
            ),
            (
                "(deduce {:when #{%} :assert #{(?t :out/v* (count ?o)) (?t :c/k ?k)}})",
                &["(?t :c/other* _)", "(?t :c/other* ?o)", "(?k = :red)"],
            ),
            (
                "(deduce {:when #{%} :assert #{(?t :out/v* (count ?o)) (?t :c/k ?k)}})",
                &["(?t :c/other* _)", "(?t :c/other* ?o)", "(:red = ?k)"],
            ),
        ],
    ),
    (
        "a count about one thing",
        &[
            (
                "(deduce {:when #{%} :assert #{(cfg:1 :out/v* (count ?t))}})",
                &[B],
            ),
            (
                "(deduce {:when #{%} :assert #{(?c :out/v* (count ?t))}})",
                &[B, "(?c = cfg:1)"],
            ),
        ],
    ),
    (
        "a layer read",
        &[
            (
                "(rule (deduce (?t :out/v* ?b)) %)",
                &["(?t :c/b ?b :in :session)"],
            ),
            (
                "(rule (deduce (?t :out/v* ?b)) %)",
                &["(?t :c/b ?b :in ?l)", "(?l = :session)"],
            ),
            (
                "(deduce {:when #{%} :assert #{(?t :out/v* ?b)}})",
                &["(?t :c/b ?b :in :session)"],
            ),
            (
                "(deduce {:when #{%} :assert #{(?t :out/v* ?b)}})",
                &["(?t :c/b ?b :in ?l)", "(:session = ?l)"],
            ),
        ],
    ),
    (
        "a layer concluded in",
        &[
            ("(rule (deduce (?t :out/v* ?b :in :session)) %)", &[B]),
            (
                "(rule (deduce (?t :out/v* ?b :in ?l)) %)",
                &[B, "(?l = :session)"],
            ),
            (
                "(deduce {:when #{%} :assert #{(?t :out/v* ?b :in :session)}})",
                &[B],
            ),
            (
                "(deduce {:when #{%} :assert #{(?t :out/v* ?b :in ?l)}})",
                &[B, "(:session = ?l)"],
            ),
        ],
    ),
    (
        "a layer an effect writes in",
        &[
            (
                "(rule (?t :c/go! ?b) % (assert (?t :out/v* ?b :in :session)))",
                &["(?t :c/k _)"],
            ),
            (
                "(rule (?t :c/go! ?b) % (assert (?t :out/v* ?b :in ?l)))",
                &["(?t :c/k _)", "(?l = :session)"],
            ),
        ],
    ),
    (
        "a layer said to be memory",
        &[
            ("(rule (deduce (?t :out/v* ?b :in :memory)) %)", &[B]),
            ("(rule (deduce (?t :out/v* ?b)) %)", &[B]),
            (
                "(rule (deduce (?t :out/v* ?b)) %)",
                &["(?t :c/b ?b :in :memory)"],
            ),
        ],
    ),
    (
        "a name said of it",
        &[
            ("(rule (deduce (?t :out/v* :tui)) @name :app/r %)", &[B]),
            ("(rule (deduce (?t :out/v* ?v)) %)", &[B, "(?v = :tui)"]),
            (
                "(deduce {:when #{%} :assert #{(?t :out/v* ?v)}} @name :app/s)",
                &[B, "(?v = :tui)"],
            ),
        ],
    ),
    (
        "a concept and the map it stands for",
        &[
            ("(rule (deduce (?t :k/v* {:v \"a\"})) %)", &[B]),
            ("(rule (deduce (?t :k/v* {:v ?v})) %)", &[B, "(?v = \"a\")"]),
            ("(rule (deduce (?t :k/v* {:v \"a\"})) %)", &[B]),
            (
                "(deduce {:when #{%} :assert #{(?t :k/v* {:v \"a\"})}})",
                &[B],
            ),
            (
                "(deduce {:when #{%} :assert #{(?t :k/v* {:v ?v})}})",
                &[B, "(?v = \"a\")"],
            ),
        ],
    ),
    (
        "an effect and the map it stands for",
        &[
            (
                "(rule (?t :c/go! ?b) % (assert (?t :out/v* :tui)))",
                &["(?t :c/k _)"],
            ),
            (
                "(rule (?t :c/go! ?b) % (assert (?t :out/v* ?v)))",
                &["(?t :c/k _)", "(?v = :tui)"],
            ),
            (
                "(induce {:when #{%} :assert #{(?t :out/v* ?v)} :on :c/go!})",
                &["(?t :c/go! ?b)", "(?t :c/k _)", "(:tui = ?v)"],
            ),
        ],
    ),
    (
        "what an effect retracts",
        &[
            (
                "(rule (?t :c/go! ?b) % (retract (?t :c/s \"a\")))",
                &["(?t :c/k _)"],
            ),
            (
                "(rule (?t :c/go! ?b) % (retract (?t :c/s ?s)))",
                &["(?t :c/k _)", "(?s = \"a\")"],
            ),
        ],
    ),
    (
        "a record read with more in it",
        &[
            (
                "(rule (deduce (?t :out/v* ?b)) %)",
                &[B, "(?t :c/r {:x \"a\" ... _})"],
            ),
            (
                "(deduce {:when #{%} :assert #{(?t :out/v* ?b)}})",
                &[B, "(?t :c/r {:x ?x ... _})", "(?x = \"a\")"],
            ),
        ],
    ),
    (
        "a member that may be missing, tied",
        &[
            (
                "(rule (deduce (?t :out/v* ?b)) %)",
                &["(?t :c/card {:name ?b :nick \"a\"})"],
            ),
            (
                "(rule (deduce (?t :out/v* ?b)) %)",
                &["(?t :c/card {:name ?b :nick (option ?n)})", "(?n = \"a\")"],
            ),
            (
                "(deduce {:when #{%} :assert #{(?t :out/v* ?b)}})",
                &["(?t :c/card {:name ?b :nick (option ?n)})", "(\"a\" = ?n)"],
            ),
        ],
    ),
    (
        "a fact that may be missing, tied",
        &[
            ("(rule (deduce (?t :out/v* ?b)) %)", &[B, "(?t :c/s \"a\")"]),
            (
                "(rule (deduce (?t :out/v* ?b)) %)",
                &[B, "(?t :c/s (option ?s))", "(?s = \"a\")"],
            ),
            (
                "(deduce {:when #{%} :assert #{(?t :out/v* ?b)}})",
                &[B, "(?t :c/s (option ?s))", "(?s = \"a\")"],
            ),
        ],
    ),
    (
        "two variables of a head tied",
        &[
            (
                "(rule (deduce (?t :out/v* {:a ?b :b ?b})) %)",
                &[B, "(?t :c/s ?b)"],
            ),
            (
                "(rule (deduce (?t :out/v* {:a ?b :b ?s})) %)",
                &[B, "(?t :c/s ?s)", "(?b = ?s)"],
            ),
            (
                "(deduce {:when #{%} :assert #{(?t :out/v* {:a ?b :b ?s})}})",
                &[B, "(?t :c/s ?s)", "(?s = ?b)"],
            ),
        ],
    ),
    (
        "two writes of an effect tied",
        &[
            (
                "(rule (?t :c/go! ?b) % (assert (?t :out/v* ?b)) (retract (?t :c/other* ?b)))",
                &["(?t :c/s ?b)"],
            ),
            (
                "(rule (?t :c/go! ?b) % (assert (?t :out/v* ?b)) (retract (?t :c/other* ?s)))",
                &["(?t :c/s ?s)", "(?b = ?s)"],
            ),
        ],
    ),
    (
        "a count of values of a constant",
        &[
            (
                "(rule (deduce (?t :out/v* (count ?s))) %)",
                &["(?t :c/other* _)", "(?t :c/k :tui)", "(?t :c/other* ?s)"],
            ),
            (
                "(rule (deduce (?t :out/v* (count ?s))) %)",
                &[
                    "(?t :c/other* _)",
                    "(?t :c/k ?k)",
                    "(?t :c/other* ?s)",
                    "(?k = :tui)",
                ],
            ),
            (
                "(deduce {:when #{%} :assert #{(?t :out/v* (count ?s))}})",
                &[
                    "(?t :c/other* _)",
                    "(?t :c/k ?k)",
                    "(?t :c/other* ?s)",
                    "(:tui = ?k)",
                ],
            ),
            (
                "(rule (deduce (?t :out/v* (count ?s))) %)",
                &[
                    "(?t :c/other* _)",
                    "(?t :c/k ?k)",
                    "(?t :c/other* ?s)",
                    "(:tui = ?k)",
                ],
            ),
        ],
    ),
    (
        "a count of the values that are a constant",
        &[
            (
                "(rule (deduce (?t :out/v* (count ?o))) %)",
                &["(?t :c/other* _)", "(?t :c/other* ?o)", "(?o = \"a\")"],
            ),
            (
                "(rule (deduce (?t :out/v* (count ?o))) %)",
                &["(?t :c/other* _)", "(?t :c/other* ?o)", "(\"a\" = ?o)"],
            ),
            (
                "(rule (deduce (?t :out/v* (count ?p))) %)",
                &[
                    "(?t :c/other* _)",
                    "(?t :c/other* ?o)",
                    "(\"a\" = ?o)",
                    "(?o = ?p)",
                ],
            ),
            (
                "(deduce {:when #{%} :assert #{(?t :out/v* (count ?o))}})",
                &["(?t :c/other* _)", "(?t :c/other* ?o)", "(\"a\" = ?o)"],
            ),
        ],
    ),
    (
        "a count in a layer",
        &[
            (
                "(rule (deduce (?t :out/v* (count ?o) :in :session)) %)",
                &["(?t :c/other* _)", "(?t :c/other* ?o)"],
            ),
            (
                "(rule (deduce (?t :out/v* (count ?o) :in ?l)) %)",
                &["(?t :c/other* _)", "(?t :c/other* ?o)", "(?l = :session)"],
            ),
            (
                "(deduce {:when #{%} :assert #{(?t :out/v* (count ?o) :in ?l)}})",
                &["(?t :c/other* _)", "(?t :c/other* ?o)", "(:session = ?l)"],
            ),
        ],
    ),
    (
        "a greatest beside the member it is of",
        &[
            (
                "(rule (deduce (?t :k/last {:at (max ?n) :item ?o})) %)",
                &["(?t :c/n ?n)", "(?t :c/other* ?o)"],
            ),
            (
                "(rule (deduce (?t :k/last {:at (max ?n) :item ?i})) %)",
                &["(?t :c/n ?n)", "(?t :c/other* ?o)", "(?o = ?i)"],
            ),
            (
                "(rule (deduce (?t :k/last {:at (max ?m) :item ?o})) %)",
                &["(?t :c/n ?n)", "(?t :c/other* ?o)", "(?m = ?n)"],
            ),
        ],
    ),
];

/// The rules of [`WHOLE`] are one each, in whichever form.
#[dialog_common::test]
fn it_stores_a_rule_as_one_in_the_row_and_the_map() -> Result<()> {
    let mut wrong = Vec::new();
    for (case, ways) in WHOLE {
        let mut entities = BTreeSet::new();
        for (form, premises) in *ways {
            let mut own = BTreeSet::new();
            for (text, _) in spellings(form, premises) {
                match rule(&text) {
                    Ok(rule) => {
                        own.insert(rule);
                    }
                    Err(error) => wrong.push(format!("{case}: {error}")),
                }
            }
            entities.extend(own);
        }
        if entities.len() != 1 {
            wrong.push(format!("{case}: {} entities", entities.len()));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// Every spelling of a rule is one entity in every form, but for a number a
/// `deduce` concludes (#1281).
#[dialog_common::test]
fn it_stores_every_spelling_of_a_rule_as_one() -> Result<()> {
    let mut wrong = Vec::new();
    for (case, ways) in CASES {
        for (form, written) in FORMS {
            let mut entities = BTreeSet::new();
            for (value, premises) in *ways {
                for (text, _) in spellings(&written.replace("VALUE", value), premises) {
                    match rule(&text) {
                        Ok(rule) => {
                            entities.insert(rule);
                        }
                        Err(error) => wrong.push(format!("{case}, {form}: {error}")),
                    }
                }
            }
            if entities.len() != 1 {
                wrong.push(format!("{case}, {form}: {} entities", entities.len()));
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// A value made by `=` is put in its place only where that says the same. A
/// record a premise reads may hold more than is written of it, and is that
/// record alone after `=`; a `retract` names what is stored; a head that gathers
/// tells its rows by the variables it names; and what may be missing is said of
/// a variable.
#[dialog_common::test]
async fn it_keeps_a_made_value_that_says_something_else_in_its_place() -> Result<()> {
    for (made, placed) in [
        (
            "(rule (deduce (?t :out/v true)) (?t :c/card ?w) (?w = {:name \"a\"}))",
            "(rule (deduce (?t :out/v true)) (?t :c/card {:name \"a\"}))",
        ),
        (
            "(rule (deduce (?t :out/v (count ?w))) (?t :c/b _) (?t :c/b* ?b) (?w = [?b 1]))",
            "(rule (deduce (?t :out/v (count ?b))) (?t :c/b _) (?t :c/b* ?b))",
        ),
        (
            "(rule (?t :c/go! ?o) (?w = [?o 1]) (retract (?t :c/other ?w)))",
            "(rule (?t :c/go! ?o) (assert (?t :c/other [?o 1])))",
        ),
    ] {
        assert_ne!(rule(made)?, rule(placed)?, "{made}");
    }
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    for text in [
        "(assert (t:1 :c/card {:name \"a\"})) (assert (t:2 :c/card {:name \"a\" :nick \"n\"}))",
        "(rule (deduce (?t :out/v \"tied\")) (?t :c/card ?w) (?w = {:name \"a\"}))",
        "(rule (deduce (?t :c/other \"placed\")) (?t :c/card {:name \"a\"}))",
    ] {
        notebook.submit(text).await?;
    }
    let (tied, _) = notebook.submit("(select (?t :out/v ?v))").await?;
    assert_eq!(tied, ["(t:1 :out/v \"tied\")"]);
    let (placed, _) = notebook.submit("(select (?t :c/other ?v))").await?;
    assert_eq!(placed.len(), 2, "{placed:?}");
    Ok(())
}

/// The spellings of a rule of several facts, a `(deduce …)` or an `(assert …)`
/// each, several relations in one, or the map, each of them one rule.
const SEVERAL: &[(&str, &[&str])] = &[
    (
        "two facts deduced",
        &[
            "(rule (deduce (?t :c/s ?b)) (deduce (?t :c/k :red)) (?t :c/b ?b))",
            "(rule (deduce (?t :c/k :red)) (deduce (?t :c/s ?b)) (?t :c/b ?b))",
            "(rule (deduce (?t :c/s ?b :c/k :red)) (?t :c/b ?b))",
            "(rule (deduce (?t :c/k :red :c/s ?b)) (?t :c/b ?b))",
            "(rule (?t :c/b ?b) (deduce (?t :c/s ?b :c/k :red)))",
            "(rule (deduce (?t :c/s ?b :c/k ?k)) (?t :c/b ?b) (?k = :red))",
            "(rule (deduce (?x :c/s ?y :c/k :red)) @name :app/r (?x :c/b ?y))",
            "(deduce {:when #{(?t :c/b ?b)} :assert #{(?t :c/s ?b) (?t :c/k :red)}})",
            "(deduce {:when #{(?t :c/b ?b)} :assert #{(?t :c/k :red :c/s ?b)}})",
        ],
    ),
    (
        "three facts deduced",
        &[
            "(rule (deduce (?t :c/s ?b :c/k :red :out/v ?b)) (?t :c/b ?b))",
            "(rule (deduce (?t :out/v ?b)) (deduce (?t :c/s ?b :c/k :red)) (?t :c/b ?b))",
            "(rule (deduce (?t :c/k :red)) (deduce (?t :c/s ?b)) (deduce (?t :out/v ?b)) (?t :c/b ?b))",
            "(deduce {:when #{(?t :c/b ?b)} :assert #{(?t :c/s ?b) (?t :out/v ?b) (?t :c/k :red)}})",
        ],
    ),
    (
        "one of them of every value",
        &[
            "(rule (deduce (?t :c/s ?b)) (deduce (?t :out/v* ?b)) (?t :c/b ?b))",
            "(rule (deduce (?t :c/s ?b :out/v* ?b)) (?t :c/b ?b))",
            "(rule (deduce (?t :out/v* ?b :c/s ?b)) (?t :c/b ?b))",
            "(deduce {:when #{(?t :c/b ?b)} :assert #{(?t :c/s ?b) (?t :out/v* ?b)}})",
        ],
    ),
    (
        "one of them a count",
        &[
            "(rule (deduce (?t :c/s ?b)) (deduce (?t :out/v (count ?o))) (?t :c/b ?b) (?t :c/other* ?o))",
            "(rule (deduce (?t :c/s ?b :out/v (count ?o))) (?t :c/b ?b) (?t :c/other* ?o))",
            "(rule (deduce (?t :out/v (count ?o) :c/s ?b)) (?t :c/b ?b) (?t :c/other* ?o))",
            "(deduce {:when #{(?t :c/b ?b) (?t :c/other* ?o)} :assert #{(?t :c/s ?b) (?t :out/v (count ?o))}})",
        ],
    ),
    (
        "one of them a relation in full",
        &[
            "(rule (deduce (?t :c/s ?b)) (deduce (?t :q/new ?b)) (?t :c/b ?b))",
            "(rule (deduce (?t :c/s ?b :q/new ?b)) (?t :c/b ?b))",
        ],
    ),
    (
        "one fact said twice",
        &[
            "(rule (deduce (?t :c/s ?b)) (?t :c/b ?b))",
            "(rule (deduce (?t :c/s ?b :c/s ?b)) (?t :c/b ?b))",
            "(rule (deduce (?t :c/s ?b)) (deduce (?t :c/s ?b)) (?t :c/b ?b))",
        ],
    ),
    (
        "two facts written",
        &[
            "(rule (assert (?t :c/s ?b)) (assert (?t :c/k :red)) (?t :c/b ?b))",
            "(rule (assert (?t :c/s ?b :c/k :red)) (?t :c/b ?b))",
            "(rule (assert (?t :c/k :red :c/s ?b)) (?t :c/b ?b))",
        ],
    ),
    (
        "a list bound by an `=`",
        &[
            "(rule (deduce (?t :c/s ?b)) (deduce (?t :c/page {:html ?h})) (?t :c/b ?b) (?h = [:p ?b]))",
            "(rule (deduce (?t :c/page {:html ?h} :c/s ?b)) (?h = [:p ?b]) (?t :c/b ?b))",
            "(rule (deduce (?t :c/s ?b :c/page {:html [:p ?b]})) (?t :c/b ?b))",
        ],
    ),
    (
        "a list two facts hold",
        &[
            "(rule (deduce (?t :out/v ?h)) (deduce (?t :c/page {:html ?h})) (?t :c/b ?b) (?h = [:p ?b]))",
            "(rule (deduce (?t :out/v [:p ?b] :c/page {:html [:p ?b]})) (?t :c/b ?b))",
        ],
    ),
    (
        "variables of two facts tied",
        &[
            "(rule (deduce (?t :c/s ?a)) (deduce (?t :out/v ?b)) (?t :c/b ?a) (?a = ?b))",
            "(rule (deduce (?t :c/s ?a)) (deduce (?t :out/v ?b)) (?t :c/b ?b) (?b = ?a))",
            "(rule (deduce (?t :c/s ?a :out/v ?a)) (?t :c/b ?a))",
            "(deduce {:when #{(?t :c/b ?a) (?a = ?b)} :assert #{(?t :c/s ?a) (?t :out/v ?b)}})",
        ],
    ),
];

/// Several facts are one rule in every spelling, and in either order.
#[dialog_common::test]
fn it_stores_several_facts_as_one_rule_in_every_spelling() -> Result<()> {
    for (case, ways) in SEVERAL {
        let mut entities = BTreeSet::new();
        for text in *ways {
            entities.insert(rule(text)?);
        }
        let one = entities.iter().all(|rules| !rules.contains(' '));
        assert!(entities.len() == 1 && one, "{case}: {entities:?}");
    }
    Ok(())
}

/// A rule that writes several facts is stored as it was before a rule that
/// deduces several was one: the type a fact is claimed as is said by the fact.
#[dialog_common::test]
fn it_stores_a_rule_that_writes_several_facts_as_it_did() -> Result<()> {
    let claims = "(concept :c/more :the xyz.c/more :as any)
                  (concept :c/flag :the xyz.c/flag :as boolean)";
    let mut moved = Vec::new();
    for (writes, stored) in [
        (
            "(assert (?t :c/n ?n)) (retract (?t :c/flag true))",
            "induce:1:Acfpoq5hPjwg4hqszMa6Qy6K4YxMLaYrxK8evhByKEtC",
        ),
        (
            "(assert (?t :c/n ?n)) (assert (?t :c/flag true))",
            "induce:1:9KaY6Sh8iMgT5o6CVFJQjskvb1gJ1UqfokRBPZfB3eWj",
        ),
    ] {
        let text = format!("{claims} (rule (?t :c/other ?n) (?t :c/more ?n) {writes})");
        let now = rule(&text)?;
        if now != stored {
            moved.push(format!("{writes} {now}"));
        }
    }
    assert!(moved.is_empty(), "{moved:#?}");
    Ok(())
}

/// Two rules of one body are two, each of what it says.
#[dialog_common::test]
fn it_stores_two_rules_of_one_body_as_two() -> Result<()> {
    let two =
        "(rule (deduce (?t :c/s ?b)) (?t :c/b ?b)) (rule (deduce (?t :c/k :red)) (?t :c/b ?b))";
    assert_eq!(rule(two)?.split(' ').count(), 2);
    Ok(())
}

/// The rules about syntax of one meaning, each list the spellings of one.
const MACROS: &[(&str, &[&str])] = &[
    (
        "a constant in the form read",
        &[
            "(deduce {:when #{(?f :syntax-form `(app/p ?x :tui))} :assert #{(?f :syntax-expansion* `(app/q ?x))}})",
            "(deduce {:when #{(?f :syntax-form `(app/p ?x ?y)) (?y = :tui)} :assert #{(?f :syntax-expansion* `(app/q ?x))}})",
            "(deduce {:when #{(:tui = ?a) (?f :syntax-form `(app/p ?b ?a))} :assert #{(?f :syntax-expansion* `(app/q ?b))}})",
            "(rule (deduce (?f :syntax-expansion* `(app/q ?x))) (?f :syntax-form `(app/p ?x ?y)) (?y = :tui))",
        ],
    ),
    (
        "one variable read twice",
        &[
            "(deduce {:when #{(?f :syntax-form `(app/p ?x ?x))} :assert #{(?f :syntax-expansion* `(app/q ?x))}})",
            "(deduce {:when #{(?f :syntax-form `(app/p ?x ?y)) (?x = ?y)} :assert #{(?f :syntax-expansion* `(app/q ?x))}})",
            "(deduce {:when #{(?f :syntax-form `(app/p ?x ?y)) (?y = ?x)} :assert #{(?f :syntax-expansion* `(app/q ?y))}})",
        ],
    ),
    (
        "a constant in what it expands to",
        &[
            "(deduce {:when #{(?f :syntax-form `(app/p ?x))} :assert #{(?f :syntax-expansion* `(app/q ?x :tui))}})",
            "(deduce {:when #{(?f :syntax-form `(app/p ?x)) (?y = :tui)} :assert #{(?f :syntax-expansion* `(app/q ?x ?y))}})",
            "(rule (deduce (?f :syntax-expansion* `(app/q ?x :tui))) (?f :syntax-form `(app/p ?x)))",
        ],
    ),
    (
        "a key the form may leave out, asked for",
        &[
            "(deduce {:when #{(?f :syntax-form `(app/p {:b ?b :a :tui}))} :assert #{(?f :syntax-expansion* `(app/q ?b))}})",
            "(deduce {:when #{(?f :syntax-form `(app/p {:b ?b :a (option ?a)})) (?a = :tui)} :assert #{(?f :syntax-expansion* `(app/q ?b))}})",
            "(rule (deduce (?f :syntax-expansion* `(app/q ?b))) (?f :syntax-form `(app/p {:b ?b :a (option ?a)})) (:tui = ?a))",
        ],
    ),
    (
        "a word of a type in the form read",
        &[
            "(deduce {:when #{(?f :syntax-form `(app/p ?n (text :tui)))} :assert #{(?f :syntax-expansion* `(app/q ?n))}})",
            "(deduce {:when #{(?f :syntax-form `(app/p ?n (text ?v))) (?v = :tui)} :assert #{(?f :syntax-expansion* `(app/q ?n))}})",
        ],
    ),
];

/// A head that folds keeps two of its variables that are tied: a value is
/// gathered from the rows of the variable it is, and every other fact beside
/// a count holds a variable of its own. A constant tied to what a count is of
/// or to one a spread repeats is kept so too, and every rule here answers alike
/// with a constant beside the count, or about it, tied or not.
#[dialog_common::test]
async fn it_keeps_the_ties_of_a_head_that_folds() -> Result<()> {
    let facts = r#"(assert (t:1 :c/b "x" :c/s "x" :c/other* "x")) (assert (t:1 :c/other* "y"))
        (assert (t:2 :c/b "x" :c/s "y" :c/other* "z")) (assert (t:3 :c/b "q"))"#;
    let claims = "(concept :o/a :the xyz.o/a :as any) (concept :o/b :the xyz.o/b :as any) (concept :o/n :the xyz.o/n :as any) (concept :o/page :the xyz.o/page :as any)
        (concept :c/item :the xyz.c.item :as {text text}) (assert (t:1 :c/item* {\"one\" \"x\" }))
        (assert (t:1 :c/item* {\"two\" \"y\"}))";
    let gathered = r#"(rule (deduce (?t :k/all {:k "s" :all (FOLD ?p)})) (?t :c/b _) (?t :c/b* ?k) (?t :c/other* ?p) (?k = ?p))"#;
    let tied = "(deduce {:when #{(?t :c/b ?b) (?t :c/s ?s) (?t :c/other* ?o) (?b = ?s)}
                         :assert #{(?t :o/a ?b) (?t :o/b ?s) (?t :o/n (count ?o))}})";
    let fixed = r#"(deduce {:when #{(?t :c/b ?b) (?t :c/other* ?o) (?b = "x")}
                            :assert #{(?t :o/a ?b) (?t :o/n (count ?o))}})"#;
    let alone = "(deduce {:when #{(?t :c/other* ?o) (?t = t:1)} :assert #{(?t :o/n (count ?o))}})";
    let row = "(rule (deduce (?t :o/n (count ?o))) (?t :c/other* ?o) (?t = t:1))";
    let rows = r#"(deduce {:when #{(?t :c/b ?b) (?t :c/other* ?x) (?x = "x")}
                           :assert #{(?t :o/page {:title ?b :items [... (distinct {:text ?x})]})}})"#;
    let keyed = "(deduce {:when #{(?t :c/b ?b) (?t :c/item* {?at ?x}) TIE}
                          :assert #{(?t :o/page {:title ?b :items (list {:text ?x} :by ?at)})}})";
    let nested = r#"(deduce {:when #{(?t :c/b ?b) (?t :c/s ?y) (?t :c/other* ?x) (?y = "x")}
        :assert #{(?t :o/page {:title ?b :items [... (distinct {:kind ?y :of [... (distinct {:text ?x})]})]})}})"#;
    let listed: &[&str] = &[
        r#"(t:1 :o/page {:items [{:text "x"}] :title "x"})"#,
        r#"(t:2 :o/page {:items [] :title "x"})"#,
        r#"(t:3 :o/page {:items [] :title "q"})"#,
    ];
    let cases: Vec<(String, &str, &[&str])> = vec![
        (
            keyed.replace("TIE", r#"(?at = "one")"#),
            "(select (?t :o/page ?r))",
            listed,
        ),
        (
            nested.into(),
            "(select (?t :o/page ?r))",
            &[
                r#"(t:1 :o/page {:items [{:kind "x" :of [{:text "x"} {:text "y"}]}] :title "x"})"#,
                r#"(t:2 :o/page {:items [] :title "x"})"#,
                r#"(t:3 :o/page {:items [] :title "q"})"#,
            ],
        ),
        (alone.into(), "(select (?t :o/n ?n))", &["(t:1 :o/n 2)"]),
        (row.into(), "(select (?t :o/n ?n))", &["(t:1 :o/n 2)"]),
        (rows.into(), "(select (?t :o/page ?r))", listed),
        (
            gathered.replace("FOLD", "distinct"),
            "(select (?t :k/all ?r))",
            &[
                r#"(t:1 :k/all {:all #{"x"} :k "s"})"#,
                r#"(t:2 :k/all {:all #{} :k "s"})"#,
                r#"(t:3 :k/all {:all #{} :k "s"})"#,
            ],
        ),
        (
            gathered.replace("FOLD", "count"),
            "(select (?t :k/all ?r))",
            &[
                r#"(t:1 :k/all {:all 1 :k "s"})"#,
                r#"(t:2 :k/all {:all 0 :k "s"})"#,
                r#"(t:3 :k/all {:all 0 :k "s"})"#,
            ],
        ),
        (tied.into(), "(select (?t :o/n ?n))", &["(t:1 :o/n 2)"]),
        (tied.into(), "(select (?t :o/b ?b))", &[r#"(t:1 :o/b "x")"#]),
        (
            fixed.into(),
            "(select (?t :o/n ?n))",
            &["(t:1 :o/n 2)", "(t:2 :o/n 1)"],
        ),
    ];
    for (rule, ask, expected) in cases {
        let mut notebook = Notebook::open().await?;
        for text in [CLAIMS, claims, facts, &rule] {
            notebook.submit(text).await?;
        }
        assert_eq!(notebook.submitted(ask).await?.0, expected, "{rule}");
    }
    Ok(())
}

/// A row a head repeats says the same with a constant in place and tied, in
/// the row of premises and in the map: which rows there are does not turn on
/// how a value was written.
#[dialog_common::test]
async fn it_repeats_the_same_rows_in_every_spelling() -> Result<()> {
    let facts = r#"(assert (t:1 :c/b "x" :c/s "x" :c/other* "x")) (assert (t:1 :c/other* "y"))
        (assert (t:2 :c/b "x" :c/s "y" :c/other* "z")) (assert (t:3 :c/b "q"))"#;
    let page = "(concept :o/page :the xyz.o/page :as any)";
    let head = "(?t :o/page {:title ?b :items [... (distinct {:text ?x :kind KIND})]})";
    let of = "(?t :o/page {:title ?b :items [... (distinct {:text ?x})]})";
    for (head, ways) in [
        (
            head,
            [
                (r#""x""#, r#"(?t :c/b ?b) (?t :c/other* ?x) (?t :c/s "x")"#),
                (
                    "?y",
                    r#"(?t :c/b ?b) (?t :c/other* ?x) (?t :c/s ?y) (?y = "x")"#,
                ),
            ],
        ),
        (
            of,
            [
                ("", r#"(?t :c/b ?b) (?t :c/s "x") (?x :c/other* "x")"#),
                (
                    "",
                    r#"(?t :c/b ?b) (?t :c/s ?q) (?x :c/other* ?q) (?q = "x")"#,
                ),
            ],
        ),
    ] {
        let mut answers = BTreeSet::new();
        for (kind, premises) in ways {
            let head = head.replace("KIND", kind);
            for rule in [
                format!("(rule (deduce {head}) {premises})"),
                format!("(deduce {{:when #{{{premises}}} :assert #{{{head}}}}})"),
            ] {
                let mut notebook = Notebook::open().await?;
                for text in [CLAIMS, page, facts, &rule] {
                    notebook.submit(text).await?;
                }
                let rows = notebook.submitted("(select (?t :o/page ?r))").await?.0;
                assert_eq!(rows.len(), 1, "{rule}: {rows:?}");
                assert!(rows[0].starts_with("(t:1 "), "{rule}: {rows:?}");
                answers.insert(rows);
            }
        }
        assert_eq!(answers.len(), 1, "{answers:?}");
    }
    Ok(())
}

/// Code concluded as data, `'(app/x ?b)`, says no variable of the rule's, so
/// what the rule ties to one of that name changes nothing of it.
#[dialog_common::test]
fn it_puts_nothing_into_quoted_code() -> Result<()> {
    let mut entities = BTreeSet::new();
    for text in [
        "(rule (deduce (?t :out/v* '(app/x ?b))) (?t :c/b \"a\"))",
        "(rule (deduce (?t :out/v* '(app/x ?b))) (?t :c/b ?b) (?b = \"a\"))",
        "(deduce {:when #{(\"a\" = ?b) (?t :c/b ?b)} :assert #{(?t :out/v* '(app/x ?b))}})",
    ] {
        entities.insert(rule(text)?);
    }
    assert_eq!(entities.len(), 1, "{entities:?}");
    let other = rule("(rule (deduce (?t :out/v* '(app/x \"a\"))) (?t :c/b \"a\"))")?;
    assert!(!entities.contains(&other));
    Ok(())
}

/// A rule about syntax is one entity in every spelling, as one over data is.
#[dialog_common::test]
fn it_stores_every_spelling_of_a_rule_about_syntax_as_one() -> Result<()> {
    for (case, ways) in MACROS {
        let mut entities = BTreeSet::new();
        for text in *ways {
            let tree = Syntax::try_from(&read(text)?[0])?;
            let rule = stored(&tree, &[]).map_err(|error| anyhow!("{text}: {error}"))?;
            entities.insert(rule.entity().to_string());
        }
        assert_eq!(entities.len(), 1, "{case}: {entities:?}");
    }
    Ok(())
}
