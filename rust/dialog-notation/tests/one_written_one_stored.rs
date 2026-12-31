//! One rule that is written is one rule that is stored, however it is
//! written: each case here is one rule in every spelling the guide allows, and
//! a program that is given all of them holds one record.
//!
//! - **What is counted** is what a repository holds: the bodies under
//!   `dialog.rule/source`, after every spelling of a case was applied to it.
//!   Beside that each spelling is compiled by itself, its premises in every
//!   order and its variables renamed, for how many records it makes and under
//!   which names.
//! - **That two spellings mean the same** is asked and not assumed: each way of
//!   a rule that deduces answers [`FACTS`] alike.
//! - [`APART`] names each case that is not one yet, with what it is today and why. One
//!   that changes fails until its row is changed or taken off.
//! - [`TWO`] holds pairs that look alike and are two rules.
//!
//! `one_rule.rs` ties constants and variables by `=` in more ways than are
//! here, and holds the forms of a rule about syntax.

use std::collections::BTreeSet;

use anyhow::{Result, anyhow, ensure};
use dialog_corpus::{Fact, Selector, Value};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Step};
use futures_util::TryStreamExt as _;

#[path = "support/session.rs"]
mod session;
use session::Notebook;
#[path = "support/spellings.rs"]
mod spellings;
use spellings::spellings;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = r#"
(concept :c/b :the xyz.c/b :as text)
(concept :c/s :the xyz.c/s :as text)
(concept :c/tag :the xyz.c/tag :as text)
(concept :c/k :the xyz.c/k :as keyword)
(concept :c/word :the xyz.c/word :as symbol)
(concept :c/to :the xyz.c/to :as entity)
(concept :c/n :the xyz.c/n :as integer)
(concept :c/m :the xyz.c/m :as integer)
(concept :c/up :the xyz.c/up :as natural)
(concept :c/f :the xyz.c/f :as float)
(concept :c/any :the xyz.c/any :as any)
(concept :c/flag :the xyz.c/flag :as boolean)
(concept :c/card :the xyz.c/card :as {:name text :size integer :nick (option text)})
(concept :c/go :the xyz.c/go :as {:item entity :by text})
(concept :o/v :the xyz.o/v :as any)
(concept :o/w :the xyz.o/w :as any)
(concept :o/text :the xyz.o/text :as text)
(concept :o/int :the xyz.o/int :as integer)
(concept :o/float :the xyz.o/float :as float)
(concept :o/card :the xyz.o/card :as {:n any :m any})
(concept :o/page :the xyz.o/page :as {:html any})
"#;

const FACTS: &str = r#"
(assert (t:1 :c/b "a" :c/s "a" :c/k :tui :c/word 'foo/bar :c/to t:2 :c/n 2 :c/m 3 :c/up 2 :c/f 2.5 :c/any 2 :c/flag true))
(assert (t:2 :c/b "b" :c/s "c" :c/k :red :c/word 'foo/baz :c/to t:1 :c/n 5 :c/m 4 :c/up 7 :c/f 2.0 :c/any "x" :c/flag false))
(assert (t:3 :c/b "c" :c/n 2 :c/m 2 :c/to t:1))
(assert (t:1 :c/tag* "x")) (assert (t:1 :c/tag* "y")) (assert (t:2 :c/tag* "x"))
(assert (t:1 :c/card {:name "a" :size 2 :nick "n"}))
(assert (t:2 :c/card {:name "b" :size 3}))
"#;

/// The relations a rule here deduces, or a view draws.
const SAYS: [&str; 7] = [
    ":o/v", ":o/w", ":o/text", ":o/int", ":o/float", ":o/card", ":o/page",
];

/// Rules about syntax that some cases are written by.
const MACROS: &str = "
(rule (deduce (?form :syntax-expansion* `(rule (_ ?command {:item ?item})
                                           (?item ?flag ?value)
                                           (?value boolean-not ?flipped)
                                           (assert (?item ?flag ?flipped)))))
  (?form :syntax-form `(m/toggle ?command ?flag)))
(rule (deduce (?form :syntax-expansion* `(rule (deduce (?t ?to ?v)) (?t ?from ?v))))
  (?form :syntax-form `(m/copy ?from ?to)))
";

/// A rule: which axis it is about, what it is, and the ways it is written, each
/// a form with its premises at `%`.
struct Case {
    axis: &'static str,
    what: &'static str,
    ways: &'static [(&'static str, &'static [&'static str])],
}

const fn case(
    axis: &'static str,
    what: &'static str,
    ways: &'static [(&'static str, &'static [&'static str])],
) -> Case {
    Case { axis, what, ways }
}

const V: &str = "(rule (deduce (?t :o/v ?b)) %)";
const B: &str = "(?t :c/b ?b)";
const N: &str = "(?t :c/n ?n)";
const TAG: &str = "(?t :c/tag* ?g)";
const GO: &str = "(_ :c/go! {:item ?t :by ?b})";

const CASES: &[Case] = &[
    case(
        "several facts",
        "two facts, a `deduce` each or one, beside the conditions or behind them",
        &[
            (
                "(rule (deduce (?t :o/v ?b)) (deduce (?t :o/int ?n)) %)",
                &[B, N],
            ),
            (
                "(rule (deduce (?t :o/int ?n)) (deduce (?t :o/v ?b)) %)",
                &[B, N],
            ),
            ("(rule (deduce (?t :o/v ?b :o/int ?n)) %)", &[B, N]),
            ("(rule (deduce (?t :o/int ?n :o/v ?b)) %)", &[B, N]),
            ("(rule % (deduce (?t :o/v ?b :o/int ?n)))", &[B, N]),
            (
                "(rule (deduce (?t :o/v ?b)) % (deduce (?t :o/int ?n)))",
                &[B, N],
            ),
            (
                "(deduce {:when #{%} :assert #{(?t :o/v ?b) (?t :o/int ?n)}})",
                &[B, N],
            ),
            (
                "(deduce {:assert #{(?t :o/int ?n :o/v ?b)} :when #{%}})",
                &[B, N],
            ),
        ],
    ),
    case(
        "several facts",
        "facts of two entities",
        &[
            (
                "(rule (deduce (?t :o/v ?b)) (deduce (?u :o/w* ?b)) %)",
                &[B, "(?t :c/to ?u)"],
            ),
            (
                "(rule (deduce (?u :o/w* ?b)) (deduce (?t :o/v ?b)) %)",
                &[B, "(?t :c/to ?u)"],
            ),
            (
                "(deduce {:when #{%} :assert #{(?u :o/w* ?b) (?t :o/v ?b)}})",
                &[B, "(?t :c/to ?u)"],
            ),
        ],
    ),
    case(
        "conditions",
        "one written twice",
        &[
            (V, &[B, N, "(?n > 1)"]),
            (V, &[B, N, "(?n > 1)", "(?n > 1)"]),
            (V, &[B, B, N, "(?n > 1)"]),
        ],
    ),
    case(
        "conditions",
        "a value nobody asks for, with a name or `_`",
        &[(V, &[B, "(?t :c/s _)"]), (V, &[B, "(?t :c/s ?unused)"])],
    ),
    case(
        "conditions",
        "an order turned round, `(?n > 3)` and `(3 < ?n)`",
        &[(V, &[B, N, "(?n > 3)"]), (V, &[B, N, "(3 < ?n)"])],
    ),
    case(
        "conditions",
        "an order of two values turned round",
        &[
            (V, &[B, N, "(?t :c/m ?m)", "(?n >= ?m)"]),
            (V, &[B, N, "(?t :c/m ?m)", "(?m <= ?n)"]),
        ],
    ),
    case(
        "conditions",
        "a sum with its two parts exchanged",
        &[
            (
                "(rule (deduce (?t :o/int ?z)) %)",
                &[N, "(?t :c/m ?m)", "({:of ?n :with ?m} math-sum ?z)"],
            ),
            (
                "(rule (deduce (?t :o/int ?z)) %)",
                &[N, "(?t :c/m ?m)", "({:with ?m :of ?n} math-sum ?z)"],
            ),
            (
                "(rule (deduce (?t :o/int ?z)) %)",
                &[N, "(?t :c/m ?m)", "({:of ?m :with ?n} math-sum ?z)"],
            ),
        ],
    ),
    case(
        "conditions",
        "a value written in its place or tied by `=`",
        &[
            (V, &[B, "(?t :c/k :tui)"]),
            (V, &[B, "(?t :c/k ?k)", "(?k = :tui)"]),
            (V, &[B, "(?t :c/k ?k)", "(:tui = ?k)"]),
        ],
    ),
    case(
        "conditions",
        "two values that are one, by one name or by `=`",
        &[
            (V, &[B, "(?t :c/s ?b)"]),
            (V, &[B, "(?t :c/s ?s)", "(?s = ?b)"]),
            (V, &[B, "(?t :c/s ?s)", "(?b = ?s)"]),
        ],
    ),
    case(
        "count",
        "in the head",
        &[
            ("(rule (deduce (?t :o/v (count ?g))) %)", &[B, TAG]),
            ("(rule % (deduce (?t :o/v (count ?g))))", &[B, TAG]),
            (
                "(deduce {:when #{%} :assert #{(?t :o/v (count ?g))}})",
                &[B, TAG],
            ),
        ],
    ),
    case(
        "count",
        "a count in the head or after `=`",
        &[
            ("(rule (deduce (?t :o/v (count ?g))) %)", &[B, TAG]),
            (
                "(rule (deduce (?t :o/v ?z)) %)",
                &[B, TAG, "(?z = (count ?g))"],
            ),
            (
                "(rule (deduce (?t :o/v ?z)) %)",
                &[B, TAG, "((count ?g) = ?z)"],
            ),
        ],
    ),
    case(
        "count",
        "a set in the head or after `=`",
        &[
            ("(rule (deduce (?t :o/v (distinct ?g))) %)", &[B, TAG]),
            (
                "(rule (deduce (?t :o/v ?z)) %)",
                &[B, TAG, "(?z = (distinct ?g))"],
            ),
        ],
    ),
    case(
        "count",
        "a count and a set in one record",
        &[
            (
                "(rule (deduce (?t :o/card {:n (count ?g) :m (distinct ?g)})) %)",
                &[B, TAG],
            ),
            (
                "(rule (deduce (?t :o/card {:m (distinct ?g) :n (count ?g)})) %)",
                &[B, TAG],
            ),
            (
                "(deduce {:when #{%} :assert #{(?t :o/card {:n (count ?g) :m (distinct ?g)})}})",
                &[B, TAG],
            ),
        ],
    ),
    case(
        "count",
        "a count beside another fact",
        &[
            (
                "(rule (deduce (?t :o/v (count ?g))) (deduce (?t :o/w ?b)) %)",
                &[B, TAG],
            ),
            ("(rule (deduce (?t :o/w ?b :o/v (count ?g))) %)", &[B, TAG]),
            (
                "(deduce {:when #{%} :assert #{(?t :o/w ?b) (?t :o/v (count ?g))}})",
                &[B, TAG],
            ),
        ],
    ),
    case(
        "max, min",
        "the greatest in the head, by itself or `:by` itself",
        &[
            (
                "(rule (deduce (?u :o/v (max ?n))) %)",
                &["(?t :c/to ?u)", N],
            ),
            (
                "(rule (deduce (?u :o/v (max ?n :by ?n))) %)",
                &["(?t :c/to ?u)", N],
            ),
            (
                "(deduce {:when #{%} :assert #{(?u :o/v (max ?n))}})",
                &["(?t :c/to ?u)", N],
            ),
        ],
    ),
    case(
        "max, min",
        "the least in the head, by itself or `:by` itself",
        &[
            (
                "(rule (deduce (?u :o/v (min ?n))) %)",
                &["(?t :c/to ?u)", N],
            ),
            (
                "(rule (deduce (?u :o/v (min ?n :by ?n))) %)",
                &["(?t :c/to ?u)", N],
            ),
        ],
    ),
    case(
        "max, min",
        "the greatest in the head or after `=`",
        &[
            (
                "(rule (deduce (?u :o/v (max ?n))) %)",
                &["(?t :c/to ?u)", N],
            ),
            (
                "(rule (deduce (?u :o/v ?z)) %)",
                &["(?t :c/to ?u)", N, "(?z = (max ?n))"],
            ),
        ],
    ),
    case(
        "max, min",
        "the record with the greatest",
        &[
            (
                "(rule (deduce (?u :o/card {:n (max ?n) :m ?t})) %)",
                &["(?t :c/to ?u)", N],
            ),
            (
                "(rule (deduce (?u :o/card {:m ?t :n (max ?n)})) %)",
                &["(?t :c/to ?u)", N],
            ),
            (
                "(rule (deduce (?u :o/card (max {:n ?n :m ?t} :by ?n))) %)",
                &["(?t :c/to ?u)", N],
            ),
        ],
    ),
    case(
        "max, min",
        "the greatest of one relation, read by a condition or concluded",
        &[
            ("(rule (deduce (?t :o/v ?z)) %)", &["(?t :c/tag* (max ?z))"]),
            ("(rule (deduce (?t :o/v (max ?g))) %)", &[TAG]),
        ],
    ),
    case(
        "option",
        "what may be missing, with something in its place",
        &[
            (
                V,
                &[
                    "(?t :c/n _)",
                    "(?t :c/s (option ?s))",
                    "({:source ?s :fallback \"-\"} coalesce ?b)",
                ],
            ),
            (
                V,
                &[
                    "(?t :c/n _)",
                    "(?t :c/s (option ?s))",
                    "({:fallback \"-\" :source ?s} dialog/coalesce ?b)",
                ],
            ),
        ],
    ),
    case(
        "option",
        "one that has to be there after all, by its type or plain",
        &[
            ("(rule (deduce (?t :o/text ?s)) %)", &[B, "(?t :c/s ?s)"]),
            (
                "(rule (deduce (?t :o/text ?s)) %)",
                &[B, "(?t :c/s (option ?s))", "(text ?s)"],
            ),
        ],
    ),
    case(
        "option",
        "one that is there or not, and nobody asks which",
        &[(V, &[B]), (V, &[B, "(?t :c/s (option _))"])],
    ),
    case(
        "option",
        "a member that may be missing, at either place of the record",
        &[
            (
                "(rule (deduce (?t :o/card {:n ?n :m [?n (option ?k)]})) %)",
                &["(?t :c/card {:name ?n :nick (option ?k)})"],
            ),
            (
                "(rule (deduce (?t :o/card {:m [?n (option ?k)] :n ?n})) %)",
                &["(?t :c/card {:nick (option ?k) :name ?n})"],
            ),
        ],
    ),
    case(
        "one clause or several",
        "several relations of one entity in one condition",
        &[
            (
                "(rule (deduce (?t :o/card {:n ?b :m ?n})) %)",
                &["(?t :c/b ?b :c/n ?n)"],
            ),
            (
                "(rule (deduce (?t :o/card {:n ?b :m ?n})) %)",
                &["(?t :c/n ?n :c/b ?b)"],
            ),
            ("(rule (deduce (?t :o/card {:n ?b :m ?n})) %)", &[B, N]),
        ],
    ),
    case(
        "one clause or several",
        "a record read at once, in either order, and with a rest",
        &[
            (
                "(rule (deduce (?t :o/card {:n ?b :m ?n})) %)",
                &["(?t :c/card {:name ?b :size ?n})"],
            ),
            (
                "(rule (deduce (?t :o/card {:n ?b :m ?n})) %)",
                &["(?t :c/card {:size ?n :name ?b})"],
            ),
            (
                "(rule (deduce (?t :o/card {:n ?b :m ?n})) %)",
                &["(?t :c/card {:name ?b :size ?n ... _})"],
            ),
        ],
    ),
    case(
        "one clause or several",
        "a record read member by member",
        &[
            (
                "(rule (deduce (?t :o/card {:n ?b :m ?n})) %)",
                &["(?t :c/card {:name ?b :size ?n})"],
            ),
            (
                "(rule (deduce (?t :o/card {:n ?b :m ?n})) %)",
                &["(?t :c/card {:name ?b})", "(?t :c/card {:size ?n})"],
            ),
        ],
    ),
    case(
        "one clause or several",
        "a record read in its place or tied by `=`",
        &[
            (
                "(rule (deduce (?t :o/card {:n ?b :m ?n})) %)",
                &["(?t :c/card {:name ?b :size ?n})"],
            ),
            (
                "(rule (deduce (?t :o/card {:n ?b :m ?n})) %)",
                &["(?t :c/card ?c)", "(?c = {:name ?b :size ?n ... _})"],
            ),
        ],
    ),
    case(
        "names",
        "a formula by its short name and in full",
        &[
            (V, &["(?t :c/flag ?f)", "(?f boolean-not ?b)"]),
            (V, &["(?t :c/flag ?f)", "(?f dialog/boolean-not ?b)"]),
        ],
    ),
    case(
        "names",
        "a check by its short name and in full",
        &[(V, &[B, N, "(?n > 2)"]), (V, &[B, N, "(?n dialog/> 2)"])],
    ),
    case(
        "names",
        "the memory layer, said or left out",
        &[
            (V, &[B]),
            (V, &["(?t :c/b ?b :in :memory)"]),
            ("(rule (deduce (?t :o/v ?b :in :memory)) %)", &[B]),
        ],
    ),
    case(
        "names",
        "a type the concept says already",
        &[(V, &[B]), (V, &["(?t :c/b (text ?b))"])],
    ),
    case(
        "names",
        "a type the concept says already, as a condition of its own",
        &[(V, &[B]), (V, &[B, "(text ?b)"])],
    ),
    case(
        "names",
        "short names and the primitive form",
        &[
            (V, &[B]),
            ("(deduce {:when #{%} :assert #{(?t :o/v ?b)}})", &[B]),
            (
                "(deduce {:when #{%} :assert #{(?t :o/v ?b)}})",
                &["(:memory claim-one {:the :xyz.c/b :of ?t :is (text ?b)})"],
            ),
            (
                "(deduce {:when #{%} :assert #{(?t :o/v ?b)}})",
                &["(:memory dialog/claim-one {:the :xyz.c/b :of ?t :is (text ?b)})"],
            ),
        ],
    ),
    case(
        "names",
        "what is said about a rule, `@name` and a comment",
        &[
            (V, &[B]),
            ("(rule (deduce (?t :o/v ?b)) @name :app/r %)", &[B]),
            ("; What it is for.\n(rule (deduce (?t :o/v ?b)) %)", &[B]),
            ("(rule\n  (deduce (?t :o/v ?b)) ; its head\n  %)", &[B]),
        ],
    ),
    case(
        "numbers",
        "`2` and `2.0` read as an integer",
        &[
            (V, &[B, "(?t :c/n 2)"]),
            (V, &[B, "(?t :c/n 2.0)"]),
            (V, &[B, "(?t :c/n (integer 2))"]),
            (V, &[B, N, "(?n = 2)"]),
            (V, &[B, N, "(?n = 2.0)"]),
        ],
    ),
    case(
        "numbers",
        "`2` and `2.0` read as a natural",
        &[(V, &[B, "(?t :c/up 2)"]), (V, &[B, "(?t :c/up 2.0)"])],
    ),
    case(
        "numbers",
        "`2` and `2.0` read as a float",
        &[(V, &[B, "(?t :c/f 2)"]), (V, &[B, "(?t :c/f 2.0)"])],
    ),
    case(
        "numbers",
        "`2` and `2.0` read as any value",
        &[(V, &[B, "(?t :c/any 2)"]), (V, &[B, "(?t :c/any 2.0)"])],
    ),
    case(
        "numbers",
        "`2` and `2.0` concluded as an integer",
        &[
            ("(rule (deduce (?t :o/int 2)) %)", &[B]),
            ("(rule (deduce (?t :o/int 2.0)) %)", &[B]),
            ("(rule (deduce (?t :o/int ?z)) %)", &[B, "(?z = 2)"]),
            ("(deduce {:when #{%} :assert #{(?t :o/int 2)}})", &[B]),
        ],
    ),
    case(
        "numbers",
        "`2` and `2.0` concluded as any value",
        &[
            ("(rule (deduce (?t :o/v 2)) %)", &[B]),
            ("(rule (deduce (?t :o/v 2.0)) %)", &[B]),
        ],
    ),
    case(
        "numbers",
        "a number concluded by the map, in its place or tied by `=`",
        &[
            ("(deduce {:when #{%} :assert #{(?t :o/int 2)}})", &[B]),
            (
                "(deduce {:when #{%} :assert #{(?t :o/int ?z)}})",
                &[B, "(?z = 2)"],
            ),
        ],
    ),
    case(
        "numbers",
        "`2` and `2.0` compared with",
        &[(V, &[B, N, "(?n > 2)"]), (V, &[B, N, "(?n > 2.0)"])],
    ),
    case(
        "symbols",
        "a symbol read, by either quote",
        &[
            (V, &[B, "(?t :c/word 'foo/bar)"]),
            (V, &[B, "(?t :c/word `foo/bar)"]),
        ],
    ),
    case(
        "symbols",
        "a symbol read, in its place or tied by `=`",
        &[
            (V, &[B, "(?t :c/word 'foo/bar)"]),
            (V, &[B, "(?t :c/word ?w)", "(?w = 'foo/bar)"]),
        ],
    ),
    case(
        "symbols",
        "a symbol concluded, in its place or tied by `=`",
        &[
            ("(rule (deduce (?t :o/v 'foo/bar)) %)", &[B]),
            ("(rule (deduce (?t :o/v ?w)) %)", &[B, "(?w = 'foo/bar)"]),
        ],
    ),
    case(
        "symbols",
        "a symbol concluded, by either quote",
        &[
            ("(rule (deduce (?t :o/v 'foo/bar)) %)", &[B]),
            ("(rule (deduce (?t :o/v `foo/bar)) %)", &[B]),
        ],
    ),
    case(
        "macros",
        "an effect out of a macro, and by hand",
        &[
            ("(m/toggle :c/go! :c/flag)", &[]),
            (
                "(rule (_ :c/go! {:item ?i}) % (assert (?i :c/flag ?x)))",
                &["(?i :c/flag ?d)", "(?d boolean-not ?x)"],
            ),
        ],
    ),
    case(
        "macros",
        "a deduction out of a macro, and by hand",
        &[("(m/copy :c/b :o/v)", &[]), (V, &[B])],
    ),
    case(
        "views",
        "`view/html` and the rule it stands for",
        &[
            (
                "(view/html (?t :o/page [:li {:class \"x\" :title ?b} ?b]) %)",
                &[B, N],
            ),
            (
                "(view/html (?t :o/page [:li {:title ?b :class \"x\"} ?b]) %)",
                &[B, N],
            ),
            (
                "(rule (deduce (?t :o/page {:html [:li {:class \"x\" :title ?b} ?b]})) %)",
                &[B, N],
            ),
        ],
    ),
    case(
        "views",
        "a view with rows in it",
        &[
            (
                "(view/html (?t :o/page [:ul ... (distinct [:li ?g])]) %)",
                &[B, TAG],
            ),
            (
                "(rule (deduce (?t :o/page {:html [:ul ... (distinct [:li ?g])]})) %)",
                &[B, TAG],
            ),
        ],
    ),
    case(
        "views",
        "a view with a count in it",
        &[
            ("(view/html (?t :o/page [:p ?b (count ?g)]) %)", &[B, TAG]),
            (
                "(rule (deduce (?t :o/page {:html [:p ?b (count ?g)]})) %)",
                &[B, TAG],
            ),
        ],
    ),
    case(
        "lists",
        "a list in the order of a value",
        &[
            ("(rule (deduce (?t :o/v [... {?g [?g ?g]}])) %)", &[B, TAG]),
            ("(rule % (deduce (?t :o/v [... {?g [?g ?g]}])))", &[B, TAG]),
            (
                "(deduce {:when #{%} :assert #{(?t :o/v [... {?g [?g ?g]}])}})",
                &[B, TAG],
            ),
        ],
    ),
    case(
        "effects",
        "two writes, in one `assert` or two",
        &[
            ("(rule % (assert (?t :o/v ?b :c/flag true)))", &[GO]),
            ("(rule % (assert (?t :c/flag true :o/v ?b)))", &[GO]),
            (
                "(rule % (assert (?t :o/v ?b)) (assert (?t :c/flag true)))",
                &[GO],
            ),
            (
                "(rule (assert (?t :c/flag true)) % (assert (?t :o/v ?b)))",
                &[GO],
            ),
            (
                "(induce {:when #{%} :assert #{(?t :c/flag true :o/v ?b)} :on :c/go!})",
                &[GO],
            ),
        ],
    ),
    case(
        "effects",
        "a write and what is taken back",
        &[
            (
                "(rule % (assert (?t :o/v ?b)) (retract (?t :c/s _)))",
                &[GO, "(?t :c/n _)"],
            ),
            (
                "(rule % (retract (?t :c/s _)) (assert (?t :o/v ?b)))",
                &[GO, "(?t :c/n _)"],
            ),
            (
                "(rule (retract (?t :c/s _)) (assert (?t :o/v ?b)) %)",
                &[GO, "(?t :c/n _)"],
            ),
        ],
    ),
    case(
        "effects",
        "one that reads no command",
        &[
            ("(rule % (assert (?t :o/v ?b)))", &[B, N]),
            ("(rule (assert (?t :o/v ?b)) %)", &[B, N]),
            (
                "(induce {:when #{%} :assert #{(?t :o/v ?b)} :on #{:c/b :c/n}})",
                &[B, N],
            ),
            (
                "(induce {:when #{%} :assert #{(?t :o/v ?b)} :on #{:c/n :c/b}})",
                &[B, N],
            ),
        ],
    ),
    case(
        "effects",
        "the row and the map, with `:on _`",
        &[
            ("(rule % (assert (?t :o/v ?b)))", &[GO]),
            ("(induce {:when #{%} :assert #{(?t :o/v ?b)} :on _})", &[GO]),
        ],
    ),
    case(
        "effects",
        "one condition, and an `induce` with no `:on`, which fires on all it reads",
        &[
            ("(rule % (assert (?t :o/v ?b)))", &[GO]),
            ("(induce {:when #{%} :assert #{(?t :o/v ?b)}})", &[GO]),
        ],
    ),
    case(
        "effects",
        "a command, by `!` or by its channel",
        &[
            ("(rule % (assert (?t :o/v ?b)))", &[GO]),
            (
                "(rule % (assert (?t :o/v ?b)))",
                &["(_ :c/go {:item ?t :by ?b} :in :channel)"],
            ),
        ],
    ),
    case(
        "unless",
        "one fact that must not be there",
        &[
            (V, &[B, N, "(unless (?t :c/s _))"]),
            (
                "(deduce {:when #{%} :assert #{(?t :o/v ?b)}})",
                &[B, N, "(unless (?t :c/s _))"],
            ),
        ],
    ),
    case(
        "unless",
        "two facts under one `unless` or one each",
        &[
            (V, &[B, "(unless (?t :c/s _) (?t :c/flag true))"]),
            (V, &[B, "(unless (?t :c/flag true) (?t :c/s _))"]),
            (
                V,
                &[B, "(unless (?t :c/s _))", "(unless (?t :c/flag true))"],
            ),
        ],
    ),
    case(
        "unless",
        "one fact of two relations under `unless`",
        &[
            (V, &[B, "(unless (?t :c/s _ :c/flag true))"]),
            (V, &[B, "(unless (?t :c/flag true :c/s _))"]),
        ],
    ),
];

/// The cases that are not one record under one name, by what they are, with
/// what is seen of them and why.
const APART: &[(&str, Apart, &str)] = &[
    (
        "a count in the head or after `=`",
        apart(24, 1, 1, 1),
        LATER,
    ),
    ("a set in the head or after `=`", apart(12, 1, 1, 1), LATER),
    (
        "the greatest in the head or after `=`",
        apart(12, 1, 1, 1),
        LATER,
    ),
    ("a count and a set in one record", apart(0, 3, 1, 3), STEPS),
    ("a view with rows in it", apart(0, 2, 1, 2), STEPS),
    ("a view with a count in it", apart(0, 2, 1, 2), STEPS),
    ("a list in the order of a value", apart(0, 2, 1, 2), STEPS),
    ("`2` and `2.0` read as an integer", apart(0, 1, 1, 2), TWICE),
    ("`2` and `2.0` read as a natural", apart(0, 1, 1, 2), TWICE),
    ("`2` and `2.0` read as a float", apart(0, 1, 1, 2), TWICE),
    ("`2` and `2.0` read as any value", apart(0, 1, 1, 2), TWICE),
    ("`2` and `2.0` compared with", apart(0, 1, 1, 2), TWICE),
    (
        "`2` and `2.0` concluded as any value",
        Apart {
            answers: 2,
            ..apart(0, 1, 2, 2)
        },
        SPELLED,
    ),
    (
        "a number concluded by the map, in its place or tied by `=`",
        apart(0, 1, 2, 2),
        TIED,
    ),
    (
        "a symbol read, in its place or tied by `=`",
        apart(0, 1, 2, 2),
        TIED,
    ),
    (
        "a symbol concluded, in its place or tied by `=`",
        apart(0, 1, 2, 2),
        TIED,
    ),
    (
        "an order turned round, `(?n > 3)` and `(3 < ?n)`",
        apart(0, 1, 2, 2),
        OPEN,
    ),
    (
        "an order of two values turned round",
        apart(0, 1, 2, 2),
        OPEN,
    ),
    (
        "a sum with its two parts exchanged",
        apart(0, 1, 2, 2),
        OPEN,
    ),
    (
        "the greatest of one relation, read by a condition or concluded",
        apart(0, 1, 2, 2),
        OPEN,
    ),
    (
        "one that has to be there after all, by its type or plain",
        apart(0, 1, 2, 2),
        OPEN,
    ),
    (
        "one that is there or not, and nobody asks which",
        apart(0, 1, 2, 2),
        OPEN,
    ),
    ("a record read member by member", apart(0, 1, 2, 2), OPEN),
    (
        "a record read in its place or tied by `=`",
        apart(0, 1, 2, 2),
        OPEN,
    ),
    (
        "a type the concept says already, as a condition of its own",
        apart(0, 1, 2, 2),
        OPEN,
    ),
    (
        "one condition, and an `induce` with no `:on`, which fires on all it reads",
        apart(0, 1, 2, 2),
        OPEN,
    ),
];

/// A spelling that is not built yet: a gather after `=` (#2715).
const LATER: &str = "not built yet, #2715";
/// What a rule gathers is a record of its own (#2715).
const STEPS: &str = "gathered in a record of its own, #2715";
/// One name, and a body for each way its number is written.
const TWICE: &str = "one name that holds two bodies, #1045";
/// The number is concluded as it is written, so the two answer `2` and `2.0`.
const SPELLED: &str = "stored and answered as the number is written, #1045";
/// A constant tied by `=` that is not put in the variable's place.
const TIED: &str = "a constant tied by `=` is kept";
/// The answers are the same, and the guide does not say that the rules are.
const OPEN: &str = "alike in what it answers, and the guide says nothing of it";

/// Two rules that look alike and are two.
const TWO: &[(&str, &str, &str)] = &[
    (
        "a star read, or none",
        "(rule (deduce (?t :o/v* ?g)) (?t :c/tag* ?g))",
        "(rule (deduce (?t :o/v* ?g)) (?t :c/tag ?g))",
    ),
    (
        "a star concluded, or none",
        "(rule (deduce (?t :o/v* ?b)) (?t :c/b ?b))",
        "(rule (deduce (?t :o/v ?b)) (?t :c/b ?b))",
    ),
    (
        "a star written, or none",
        "(rule (?t :c/b ?b) (assert (?t :o/v* ?b)))",
        "(rule (?t :c/b ?b) (assert (?t :o/v ?b)))",
    ),
    (
        "another layer read",
        "(rule (deduce (?t :o/v ?b)) (?t :c/b ?b))",
        "(rule (deduce (?t :o/v ?b)) (?t :c/b ?b :in :session))",
    ),
    (
        "another layer concluded in",
        "(rule (deduce (?t :o/v ?b)) (?t :c/b ?b))",
        "(rule (deduce (?t :o/v ?b :in :session)) (?t :c/b ?b))",
    ),
    (
        "another layer written in",
        "(rule (?t :c/b ?b) (assert (?t :o/v ?b)))",
        "(rule (?t :c/b ?b) (assert (?t :o/v ?b :in :session)))",
    ),
    (
        "deduced or written",
        "(rule (deduce (?t :o/v ?b)) (?t :c/b ?b))",
        "(rule (assert (?t :o/v ?b)) (?t :c/b ?b))",
    ),
    (
        "written or taken back",
        "(rule (?t :c/b ?b) (assert (?t :o/v ?b)))",
        "(rule (?t :c/b ?b) (retract (?t :o/v ?b)))",
    ),
    (
        "a symbol or a name",
        "(rule (deduce (?t :o/v 'foo/bar)) (?t :c/b _))",
        "(rule (deduce (?t :o/v :foo/bar)) (?t :c/b _))",
    ),
    (
        "a symbol or a text",
        "(rule (deduce (?t :o/v 'foo/bar)) (?t :c/b _))",
        "(rule (deduce (?t :o/v \"foo/bar\")) (?t :c/b _))",
    ),
    (
        "a number or a text",
        "(rule (deduce (?t :o/v 2)) (?t :c/b _))",
        "(rule (deduce (?t :o/v \"2\")) (?t :c/b _))",
    ),
    (
        "a value there, or perhaps",
        "(rule (deduce (?t :o/v [?b ?s])) (?t :c/b ?b) (?t :c/s ?s))",
        "(rule (deduce (?t :o/v [?b (option ?s)])) (?t :c/b ?b) (?t :c/s (option ?s)))",
    ),
    (
        "a count or a set",
        "(rule (deduce (?t :o/v (count ?g))) (?t :c/tag* ?g))",
        "(rule (deduce (?t :o/v (distinct ?g))) (?t :c/tag* ?g))",
    ),
    (
        "the greatest or the least",
        "(rule (deduce (?t :o/v (max ?g))) (?t :c/tag* ?g))",
        "(rule (deduce (?t :o/v (min ?g))) (?t :c/tag* ?g))",
    ),
    (
        "a count of one or of the other",
        "(rule (deduce (?u :o/v (count ?t))) (?t :c/to ?u) (?t :c/tag* ?g))",
        "(rule (deduce (?u :o/v (count ?g))) (?t :c/to ?u) (?t :c/tag* ?g))",
    ),
    (
        "an `induce` that fires on a command, or on all it reads",
        "(induce {:when #{(_ :c/go! {:item ?t :by ?b}) (?t :c/n _)} :assert #{(?t :o/v ?b)} :on _})",
        "(induce {:when #{(_ :c/go! {:item ?t :by ?b}) (?t :c/n _)} :assert #{(?t :o/v ?b)}})",
    ),
    (
        "not both, or neither",
        "(rule (deduce (?t :o/v ?b)) (?t :c/b ?b) (unless (?t :c/s _ :c/flag true)))",
        "(rule (deduce (?t :o/v ?b)) (?t :c/b ?b) (unless (?t :c/s _) (?t :c/flag true)))",
    ),
    (
        "the memory layer, or any",
        "(rule (deduce (?t :o/v ?b)) (?t :c/b ?b))",
        "(rule (deduce (?t :o/v ?b)) (?t :c/b ?b :in _))",
    ),
    (
        "one entity or two",
        "(rule (deduce (?t :o/v ?b)) (?t :c/b ?b) (?t :c/s _))",
        "(rule (deduce (?t :o/v ?b)) (?t :c/b ?b) (_ :c/s _))",
    ),
    (
        "greater, or no less",
        "(rule (deduce (?t :o/v ?n)) (?t :c/n ?n) (?n > 3))",
        "(rule (deduce (?t :o/v ?n)) (?t :c/n ?n) (?n >= 3))",
    ),
    (
        "a difference turned round",
        "(rule (deduce (?t :o/v ?z)) (?t :c/n ?n) (?t :c/m ?m) ({:of ?n :subtract ?m} math-difference ?z))",
        "(rule (deduce (?t :o/v ?z)) (?t :c/n ?n) (?t :c/m ?m) ({:of ?m :subtract ?n} math-difference ?z))",
    ),
    (
        "the members exchanged",
        "(rule (deduce (?t :o/card {:n ?b :m ?s})) (?t :c/b ?b) (?t :c/s ?s))",
        "(rule (deduce (?t :o/card {:m ?b :n ?s})) (?t :c/b ?b) (?t :c/s ?s))",
    ),
    (
        "a list in one order or another",
        "(rule (deduce (?t :o/v [... {?n ?u}])) (?t :c/b _) (?u :c/to ?t) (?u :c/n ?n) (?u :c/m ?m))",
        "(rule (deduce (?t :o/v [... {?m ?u}])) (?t :c/b _) (?u :c/to ?t) (?u :c/n ?n) (?u :c/m ?m))",
    ),
    (
        "a macro given another name",
        "(m/copy :c/b :o/v)",
        "(m/copy :c/s :o/v)",
    ),
    (
        "one more fact",
        "(rule (deduce (?t :o/v ?b)) (?t :c/b ?b))",
        "(rule (deduce (?t :o/v ?b :o/w ?b)) (?t :c/b ?b))",
    ),
];

/// How far a case is from one record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Apart {
    /// How many spellings are refused.
    refused: usize,
    /// The most records one spelling makes.
    records: usize,
    /// How many names the case has in all, a name being all records of one
    /// spelling.
    names: usize,
    /// The bodies a repository holds that was given every way.
    held: usize,
    /// How many different answers the ways give.
    answers: usize,
}

const fn apart(refused: usize, records: usize, names: usize, held: usize) -> Apart {
    Apart {
        refused,
        records,
        names,
        held,
        answers: 1,
    }
}

/// One rule, one record, one name.
const ONE: Apart = apart(0, 1, 1, 1);

/// What is seen of a case.
struct Seen {
    /// The spellings, each way in every order and by two sets of names.
    spellings: usize,
    apart: Apart,
    /// Each refusal, each name with the first way that is stored by it, and
    /// answers that differ.
    notes: Vec<String>,
}

/// A program that was told the concepts and the macros.
async fn told() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    for text in [CLAIMS, MACROS] {
        notebook.submit(text).await?;
    }
    Ok(notebook)
}

/// The records `text` is stored as, by name, each once.
async fn records(notebook: &Notebook, text: &str) -> Result<BTreeSet<String>> {
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let text = format!("{CLAIMS}\n{text}");
    let checked = match text.contains("(m/") {
        true => {
            dialog_notation::check(&analyzer, &notebook.branch, &text, &notebook.operator).await?
        }
        false => check(&analyzer, &text),
    };
    if let Some(refused) = checked.refusals().next() {
        return Err(anyhow!("{}", refused.message));
    }
    let steps = checked.steps();
    if steps.iter().any(|step| matches!(step, Step::Shaped(_))) {
        // A value with repeats in it: what a repository holds of it.
        let mut alone = told().await?;
        let before = bodies(&alone).await?;
        alone.submit(&text).await?;
        let after = bodies(&alone).await?;
        let made = after.difference(&before);
        return Ok(made.map(|(rule, _)| rule.clone()).collect());
    }
    let rules: BTreeSet<String> = steps
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this().to_string()),
            Step::Induce(rule) => Some(rule.this().to_string()),
            _ => None,
        })
        .collect();
    ensure!(!rules.is_empty(), "no rule");
    Ok(rules)
}

/// The rule bodies `notebook` holds, each with the entity it is of.
async fn bodies(notebook: &Notebook) -> Result<BTreeSet<(String, String)>> {
    let bodies = Selector::new().the("dialog.rule/source".parse()?);
    let bodies = notebook.branch.claims().select(bodies).to_owned();
    let bodies: Vec<Fact> = bodies
        .perform(&notebook.operator)
        .await?
        .try_collect()
        .await?;
    let bodies = bodies.into_iter().map(|body| {
        let said = match &body.is {
            Value::Bytes(bytes) => String::from_utf8_lossy(bytes).into_owned(),
            other => format!("{other:?}"),
        };
        (body.of.to_string(), said)
    });
    Ok(bodies.collect())
}

/// How many rule bodies `notebook` holds.
async fn held(notebook: &Notebook) -> Result<usize> {
    Ok(bodies(notebook).await?.len())
}

/// What `text` answers of [`FACTS`], in every relation it may say.
async fn answers(text: &str) -> Result<Vec<String>> {
    let mut notebook = told().await?;
    notebook.submit(FACTS).await?;
    notebook.submit(text).await?;
    // Another program answers, by what is stored alone.
    notebook.reopen(&[CLAIMS])?;
    let mut said = Vec::new();
    for relation in SAYS {
        let ask = format!("(select (?e {relation}* ?v))");
        said.extend(notebook.submit(&ask).await?.0);
    }
    Ok(said)
}

/// What is seen of `case`.
async fn seen(case: &Case) -> Result<Seen> {
    let mut all = told().await?;
    let before = held(&all).await?;
    let mut notes: Vec<String> = Vec::new();
    let (mut spelled, mut refused, mut most) = (0, 0, 0);
    let mut names: BTreeSet<BTreeSet<String>> = BTreeSet::new();
    let mut answered: BTreeSet<Vec<String>> = BTreeSet::new();
    for (form, premises) in case.ways {
        for (at, (text, _)) in spellings(form, premises).into_iter().enumerate() {
            spelled += 1;
            let made = match records(&all, &text).await {
                Ok(made) => made,
                Err(error) => {
                    refused += 1;
                    if at == 0 {
                        notes.push(format!("refused: {text}: {error:#}"));
                    }
                    continue;
                }
            };
            most = most.max(made.len());
            if !names.contains(&made) {
                notes.push(format!("{made:?}: {text}"));
                names.insert(made);
            }
            if at == 0 {
                all.submit(&text).await?;
                let deduces = !["assert (", "retract (", "induce {", "m/toggle"]
                    .iter()
                    .any(|word| text.contains(word));
                if deduces {
                    answered.insert(answers(&text).await?);
                }
            }
        }
    }
    let stored = bodies(&all).await?;
    for (rule, body) in &stored {
        if stored.iter().filter(|(other, _)| other == rule).count() > 1 {
            notes.push(format!("{rule} holds {body}"));
        }
    }
    let effect = answered.is_empty();
    if answered.len() > 1 {
        notes.push(format!("answers: {answered:#?}"));
    }
    ensure!(
        effect || answered.iter().all(|said| !said.is_empty()),
        "{}: it answers nothing",
        case.what
    );
    Ok(Seen {
        spellings: spelled,
        apart: Apart {
            answers: answered.len().max(1),
            ..apart(refused, most, names.len(), stored.len() - before)
        },
        notes,
    })
}

/// Each rule about `axis` is one record under one name, in every spelling, but
/// for those of [`APART`], which are what is said there.
async fn stores_one_of_each(axis: &str) -> Result<()> {
    let mut wrong = Vec::new();
    for case in CASES.iter().filter(|case| case.axis == axis) {
        let Seen {
            spellings,
            apart,
            notes,
        } = seen(case).await?;
        let known = APART.iter().find(|(what, ..)| *what == case.what);
        let (known, why) = known.map_or((ONE, ""), |(_, known, why)| (*known, *why));
        let Apart {
            refused,
            records,
            names,
            held,
            answers,
        } = apart;
        println!(
            "| {axis} | {} | {spellings} | {refused} | {records} | {names} | {held} | {answers} | {why} |",
            case.what
        );
        if known != apart {
            wrong.push(format!(
                "{}: {apart:?}, not {known:?}\n  {}",
                case.what,
                notes.join("\n  ")
            ));
        }
    }
    ensure!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// What the rules are about, each with a test of its own.
const AXES: [&str; 14] = [
    "several facts",
    "conditions",
    "count",
    "max, min",
    "option",
    "one clause or several",
    "names",
    "numbers",
    "symbols",
    "macros",
    "views",
    "lists",
    "effects",
    "unless",
];

#[dialog_common::test]
async fn it_stores_one_rule_of_several_facts() -> Result<()> {
    stores_one_of_each("several facts").await
}

#[dialog_common::test]
async fn it_stores_one_rule_of_its_conditions() -> Result<()> {
    stores_one_of_each("conditions").await
}

#[dialog_common::test]
async fn it_stores_one_rule_of_a_count() -> Result<()> {
    stores_one_of_each("count").await
}

#[dialog_common::test]
async fn it_stores_one_rule_of_the_greatest_and_the_least() -> Result<()> {
    stores_one_of_each("max, min").await
}

#[dialog_common::test]
async fn it_stores_one_rule_of_what_may_be_missing() -> Result<()> {
    stores_one_of_each("option").await
}

#[dialog_common::test]
async fn it_stores_one_rule_of_one_clause_or_several() -> Result<()> {
    stores_one_of_each("one clause or several").await
}

#[dialog_common::test]
async fn it_stores_one_rule_of_short_and_full_names() -> Result<()> {
    stores_one_of_each("names").await
}

#[dialog_common::test]
async fn it_stores_one_rule_of_a_number() -> Result<()> {
    stores_one_of_each("numbers").await
}

#[dialog_common::test]
async fn it_stores_one_rule_of_a_symbol() -> Result<()> {
    stores_one_of_each("symbols").await
}

#[dialog_common::test]
async fn it_stores_one_rule_of_a_macro() -> Result<()> {
    stores_one_of_each("macros").await
}

#[dialog_common::test]
async fn it_stores_one_rule_of_a_view() -> Result<()> {
    stores_one_of_each("views").await
}

#[dialog_common::test]
async fn it_stores_one_rule_of_a_list() -> Result<()> {
    stores_one_of_each("lists").await
}

#[dialog_common::test]
async fn it_stores_one_rule_of_an_effect() -> Result<()> {
    stores_one_of_each("effects").await
}

#[dialog_common::test]
async fn it_stores_one_rule_of_an_absence() -> Result<()> {
    stores_one_of_each("unless").await
}

/// No case is left out by the tests above, and none is said to be apart that is
/// not there.
#[dialog_common::test]
fn it_asks_every_case() {
    for case in CASES {
        assert!(AXES.contains(&case.axis), "{}", case.axis);
    }
    for (what, ..) in APART {
        assert!(CASES.iter().any(|case| case.what == *what), "{what}");
    }
}

/// Two rules that look alike are stored as two.
#[dialog_common::test]
async fn it_stores_two_rules_that_look_alike_as_two() -> Result<()> {
    let mut wrong = Vec::new();
    for (what, one, other) in TWO {
        let mut all = told().await?;
        let before = held(&all).await?;
        let mut names = Vec::new();
        for text in [one, other] {
            match records(&all, text).await {
                Ok(made) => names.push(made),
                Err(error) => wrong.push(format!("{what}: {text}: {error:#}")),
            }
        }
        if names.len() < 2 {
            continue;
        }
        for text in [one, other] {
            all.submit(text).await?;
        }
        let held = held(&all).await? - before;
        println!("| {what} | {held} |");
        if names[0] == names[1] || held < 2 {
            wrong.push(format!("{what}: {held} held, {names:?}"));
        }
    }
    println!("{} pairs", TWO.len());
    ensure!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}
