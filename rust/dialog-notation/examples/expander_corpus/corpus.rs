//! What the corpus holds: the macros the repository defines for the old
//! expander, each written both ways, and forms that use them.
//!
//! This file is data. It names no expander, so what ran the old one
//! and what runs the driver (`driver.rs`) read the same corpus. `design/macros/expander-inventory.md` lists every place these
//! macros were taken from.

/// One macro, or a few that are used together.
pub struct Macro {
    /// What the corpus calls it: the first half of a case's name.
    pub name: &'static str,
    /// The test or file it was taken from.
    pub source: &'static str,
    /// Its rules as the old expander reads them. Empty where the rules
    /// are the prelude's own.
    pub old: &'static str,
    /// The same macro as rules about syntax, as decided.
    pub new: &'static str,
    /// What the engine alone has to learn before it reads
    /// [`new`](Self::new), or why there is nothing there to read; `None`
    /// where both ways of evaluating read it.
    pub waits: Option<&'static str>,
    /// The forms that use it.
    pub cases: &'static [Case],
}

/// A form, and what differs about it under the decided notation.
pub struct Case {
    /// What the form shows: the second half of the case's name.
    pub what: &'static str,
    /// The form as the old expander takes it.
    pub form: &'static str,
    /// The form in the decided notation, where it is spelled otherwise:
    /// what is said about a form is `@key value`, which no rule carries
    /// (#1407, #1540), and a keyword among the parts is a part.
    pub respelled: Option<&'static str>,
    /// What the form comes to in the decided notation, where a decision
    /// changes it. `None` where it is what the old expander gives,
    /// `expected.txt`.
    pub decided: Option<Decided>,
}

/// A result a decision changes.
pub struct Decided {
    /// The core forms, or `None` where the form is refused.
    pub forms: Option<&'static str>,
    /// The decision.
    pub why: &'static str,
}

const fn same(what: &'static str, form: &'static str) -> Case {
    Case {
        what,
        form,
        respelled: None,
        decided: None,
    }
}

const fn refused(what: &'static str, form: &'static str, why: &'static str) -> Case {
    Case {
        what,
        form,
        respelled: None,
        decided: Some(Decided { forms: None, why }),
    }
}

const COMPUTED_NAMES: &str = "a relation whose name is computed from another's, and an elector \
                              that belongs to a claim (#1413)";

/// Every macro of the corpus.
pub const CORPUS: &[Macro] = &[
    Macro {
        name: "view",
        source: "tests/view.rs, tests/query_word.rs (`app/query`)",
        old: r#"(deduce {:when #{(expand (app/view ?head ?premise))}
         :assert #{(syntax (rule (deduce ?head) ?premise))}} @name :app/view)"#,
        new: r#"(rule (deduce (?f :syntax-expansion* `(rule (deduce ?head) ?premise)))
  (?f :syntax-form `(app/view ?head ?premise)))"#,
        waits: None,
        cases: &[
            same(
                "a short name",
                "(app/view (?c :card/heading {:title ?t}) (?c :card/title ?t))",
            ),
            same(
                "a relation in full",
                "(app/view (?c :xyz.card/heading {:title ?t}) (?c :card/title ?t))",
            ),
            same(
                "one part too few",
                "(app/view (?c :card/heading {:title ?t}))",
            ),
            same(
                "one part too many",
                "(app/view (?c :card/heading {:title ?t}) (?c :card/title ?t) (?c :card/open true))",
            ),
        ],
    },
    Macro {
        name: "memo-kind",
        source: "tests/notation.rs (`app/memo-kind` twice, `app/my-kind` twice)",
        old: r#"(deduce {:when #{(expand (app/memo-kind ?name))}
         :assert #{(syntax (rule (deduce (?t ?name {:text ?x})) (?t :memo/text ?x)))}} @name :app/memo-kind)"#,
        new: r#"(rule (deduce (?f :syntax-expansion* `(rule (deduce (?t ?name {:text ?x})) (?t :memo/text ?x))))
  (?f :syntax-form `(app/memo-kind ?name)))"#,
        waits: None,
        cases: &[
            same("a short name", "(app/memo-kind :memo/note)"),
            same("a relation in full", "(app/memo-kind :xyz.memo/note)"),
            same("a starred relation", "(app/memo-kind :memo/note*)"),
        ],
    },
    Macro {
        name: "memo-claim",
        source: "src/check.rs, tests/descriptions.rs (`app/declare-text`)",
        old: r#"(deduce {:when #{(expand (app/memo-claim ?rel ?the))}
         :assert #{(syntax (concept ?rel :the ?the :as text))}} @name :app/memo-claim)"#,
        new: r#"(rule (deduce (?f :syntax-concept* `(concept ?rel :the ?the :as text)))
  (?f :syntax-form `(app/memo-claim ?rel ?the)))"#,
        waits: None,
        cases: &[same("a claim", "(app/memo-claim :memo/note xyz.memo/text)")],
    },
    Macro {
        name: "frob",
        source: "tests/display_macro.rs (`app/frob`)",
        old: r#"(deduce {:when #{(expand (app/frob ?r ?the))}
         :assert #{(syntax (concept ?r :the ?the :as {:page entity}))}} @name :command)"#,
        new: r#"(rule (deduce (?f :syntax-concept* `(concept ?r :the ?the :as {:page entity})))
  (?f :syntax-form `(app/frob ?r ?the)))"#,
        waits: None,
        cases: &[same(
            "a claim of a record",
            "(app/frob :app/go demo.app/go)",
        )],
    },
    Macro {
        name: "declare-pair",
        source: "tests/descriptions.rs",
        old: r#"(deduce {:when #{(expand (app/declare-pair ?r ?s))}
         :assert #{(syntax (concept ?r :the app.test/id :as entity))
                   (syntax (concept ?s :the app.test/title :as text))}} @name :declare-pair)"#,
        new: r#"(deduce {:when #{(?f :syntax-form `(app/declare-pair ?r ?s))}
         :assert #{(?f :syntax-concept* `(concept ?r :the app.test/id :as entity))
                   (?f :syntax-concept* `(concept ?s :the app.test/title :as text))}})"#,
        waits: None,
        cases: &[same(
            "two claims",
            "(app/declare-pair :test/id :test/title)",
        )],
    },
    Macro {
        name: "pair",
        source: "tests/notation.rs (`app/pair` twice)",
        old: r#"(deduce {:when #{(expand (app/pair ?a ?b))}
         :assert #{(syntax (rule (deduce (?t ?a ?x)) (?t :c/k ?x)))
                   (syntax (deduce {:when #{(?t :c/k ?x)}
                                    :assert #{(?t ?b ?x)} :name ?b}))}} @name :app/pair)"#,
        new: r#"(deduce {:when #{(?f :syntax-form `(app/pair ?a ?b))}
         :assert #{(?f :syntax-expansion* `(rule (deduce (?t ?a ?x)) (?t :c/k ?x)))
                   (?f :syntax-expansion* `(deduce {:when #{(?t :c/k ?x)}
                                                    :assert #{(?t ?b ?x)}}))}})"#,
        waits: None,
        cases: &[same("a concept and a rule", "(app/pair :k/p :k/n)")],
    },
    Macro {
        name: "mc",
        source: "tests/notation.rs (`app/mc`, four tests)",
        old: r#"(deduce {:when #{(expand (app/mc ?n ?f ?a))}
         :assert #{(syntax (concept ?n :the ?f :as {:x natural}))
                   (syntax (rule (deduce (?t ?a ?y)) (?t :c/k ?y)))}} @name :app/mc)"#,
        new: r#"(deduce {:when #{(?g :syntax-form `(app/mc ?n ?f ?a))}
         :assert #{(?g :syntax-expansion* `(concept ?n :the ?f :as {:x natural}))
                   (?g :syntax-expansion* `(rule (deduce (?t ?a ?y)) (?t :c/k ?y)))}})"#,
        waits: None,
        cases: &[same("a claim and a concept", "(app/mc :k/a xyz.k/a :k/b)")],
    },
    Macro {
        name: "both",
        source: "tests/retract_rule.rs",
        old: r#"(deduce {:when #{(expand (app/both ?a ?b))}
         :assert #{(syntax (rule (deduce (?t ?a {:m ?y})) (?t :c/k ?y)))
                   (syntax (rule (deduce (?t ?b {:m ?y})) (?t :c/k ?y)))}} @name :both)"#,
        new: r#"(deduce {:when #{(?f :syntax-form `(app/both ?a ?b))}
         :assert #{(?f :syntax-expansion* `(rule (deduce (?t ?a {:m ?y})) (?t :c/k ?y)))
                   (?f :syntax-expansion* `(rule (deduce (?t ?b {:m ?y})) (?t :c/k ?y)))}})"#,
        waits: None,
        cases: &[
            same("two concepts", "(app/both :k/w* :k/z*)"),
            same("one concept twice", "(app/both :k/w* :k/w*)"),
        ],
    },
    Macro {
        name: "toggle",
        source: "tests/phases.rs",
        old: r#"(deduce {:when #{(expand (app/toggle ?flag ?command))}
         :assert #{(syntax (rule (_ ?command {:item ?item})
                             (?item ?flag ?was)
                             (?was boolean-not ?flipped)
                             (assert (?item ?flag ?flipped))))}} @name :grocery/toggle)"#,
        new: r#"(rule (deduce (?f :syntax-expansion* `(rule (_ ?command {:item ?item})
                                        (?item ?flag ?was)
                                        (?was boolean-not ?flipped)
                                        (assert (?item ?flag ?flipped)))))
  (?f :syntax-form `(app/toggle ?flag ?command)))"#,
        waits: None,
        cases: &[Case {
            what: "an effect with variables of its own",
            form: "(app/toggle :grocery/done :grocery/toggle!)",
            respelled: None,
            decided: Some(Decided {
                forms: Some(
                    "(induce {:when #{(_ :grocery/toggle! {:item ?item_own})
                                      (?item_own :grocery/done ?was_own)
                                      (?was_own boolean-not ?flipped_own)}
                              :assert #{(?item_own :grocery/done ?flipped_own)}
                              :on _})",
                ),
                why: "#2132: the order of a rule's parts says nothing, so what fires it is told \
                      from all of them",
            }),
        }],
    },
    Macro {
        name: "title",
        source: "tests/query_word.rs (`app/title`, `app/aaa`)",
        old: r#"(deduce {:when #{(expand (app/title))}
         :assert #{(syntax (assert (card:a :card/title "one")))}} @name :app/title)
(deduce {:when #{(expand (app/title ?c))}
         :assert #{(syntax (assert (?c :card/title "two")))}} @name :app/title-one)"#,
        new: r#"(rule (deduce (?f :syntax-expansion* `(assert (card:a :card/title "one"))))
  (?f :syntax-form `(app/title)))
(rule (deduce (?f :syntax-expansion* `(assert (?c :card/title "two"))))
  (?f :syntax-form `(app/title ?c)))"#,
        waits: None,
        cases: &[
            same("no part", "(app/title)"),
            same("one part", "(app/title card:b)"),
            same(
                "two parts, which no rule takes",
                "(app/title card:b card:c)",
            ),
        ],
    },
    Macro {
        name: "title-each",
        source: "tests/query_word.rs (`app/title*`, a starred word)",
        old: r#"(deduce {:when #{(expand (app/title*))}
         :assert #{(syntax (assert (card:a :card/title "one")))}} @name :app/one)
(deduce {:when #{(expand (app/title*))}
         :assert #{(syntax (assert (card:b :card/title "two")))}} @name :app/two)"#,
        new: r#"(rule (deduce (?f :syntax-expansion* `(assert (card:a :card/title "one"))))
  (?f :syntax-form `(app/title*)))
(rule (deduce (?f :syntax-expansion* `(assert (card:b :card/title "two"))))
  (?f :syntax-form `(app/title*)))"#,
        waits: None,
        cases: &[same("two rules take one form", "(app/title*)")],
    },
    Macro {
        name: "mark",
        source: "tests/phases.rs (`app/mark`), as two clauses of one text",
        old: r#"(deduce {:when #{(expand (app/mark ?x))}
         :assert #{(syntax (assert (?x :grocery/done true)))}} @name :mark)
(deduce {:when #{(expand (app/mark ?x ... _))}
         :assert #{(syntax (assert (?x :grocery/done false)))}} @name :mark-many)"#,
        new: r#"(rule (deduce (?f :syntax-expansion* `(assert (?x :grocery/done true))))
  (?f :syntax-form `(app/mark ?x)))
(rule (deduce (?f :syntax-expansion* `(assert (?x :grocery/done false))))
  (?f :syntax-form `(app/mark ?x ... _)))"#,
        waits: None,
        cases: &[
            Case {
                what: "both patterns fit",
                form: "(app/mark item:1)",
                respelled: None,
                decided: Some(Decided {
                    forms: Some(
                        "(assert (item:1 :grocery/done true)) \
                         (assert (item:1 :grocery/done false))",
                    ),
                    why: "#1235, #1692: every rule that fits takes part and nothing is said by \
                          the order of writing; two rules that differ are a warning",
                }),
            },
            same("the second alone fits", "(app/mark item:1 item:2)"),
        ],
    },
    Macro {
        name: "display-both",
        source: "tests/display_macro.rs (`app/both`, `app/nest`)",
        old: r#"(deduce {:when #{(expand (app/both ?form))}
         :assert #{(syntax ?form)
                   (syntax (assert (app:main :app/title "Home")))}} @name :both)
(deduce {:when #{(expand (app/nest ?form))}
         :assert #{(syntax (app/both ?form))}} @name :nest)"#,
        new: r#"(deduce {:when #{(?f :syntax-form `(app/both ?form))}
         :assert #{(?f :syntax-expansion* ?form)
                   (?f :syntax-expansion* `(assert (app:main :app/title "Home")))}})
(rule (deduce (?f :syntax-expansion* `(app/both ?form)))
  (?f :syntax-form `(app/nest ?form)))"#,
        waits: None,
        cases: &[
            same(
                "the form given and one more",
                "(app/both (rule (deduce (?p :app/name {:t ?t})) (?p :app/title ?t)))",
            ),
            same(
                "through another macro",
                "(app/nest (rule (deduce (?p :app/name {:t ?t})) (?p :app/title ?t)))",
            ),
            same(
                "a macro inside its own use",
                "(app/both (app/both (assert (app:main :app/open true))))",
            ),
        ],
    },
    Macro {
        name: "page",
        source: "tests/display_macro.rs (`app/page`)",
        old: r#"(deduce {:when #{(expand (app/page ?p ?t ?m))}
         :assert #{(syntax (view/html (?p :app/page ?m) (?p :app/title ?t)))}} @name :page)"#,
        new: r#"(rule (deduce (?f :syntax-expansion* `(view/html (?p :app/page ?m) (?p :app/title ?t))))
  (?f :syntax-form `(app/page ?p ?t ?m)))"#,
        waits: None,
        cases: &[
            same("markup given", "(app/page ?p ?t [:h1 ?t])"),
            same(
                "a handler in the markup given",
                "(app/page ?p ?t [:h1 {:onclick (:app/open! {:page ?p})} ?t])",
            ),
            same(
                "a handler that reads what no event has",
                "(app/page ?p ?t [:h1 {:onclick (:app/open! {:page .target.nope})} ?t])",
            ),
        ],
    },
    Macro {
        name: "pages",
        source: "tests/display_macro.rs (`app/pages`)",
        old: r#"(deduce {:when #{(expand (app/pages ?p ?t ?m))}
         :assert #{(syntax (view/html (?p :app/page [:h1 ?t]) (?p :app/title ?t)))
                   (syntax (rule (deduce (?p :app/aside {:html ?m})) (?p :app/title ?t)))}} @name :pages)"#,
        new: r#"(deduce {:when #{(?f :syntax-form `(app/pages ?p ?t ?m))}
         :assert #{(?f :syntax-expansion* `(view/html (?p :app/page [:h1 ?t]) (?p :app/title ?t)))
                   (?f :syntax-expansion* `(rule (deduce (?p :app/aside {:html ?m})) (?p :app/title ?t)))}})"#,
        waits: None,
        cases: &[same("a view and a concept", "(app/pages ?p ?t [:h2 ?t])")],
    },
    Macro {
        name: "go-page",
        source: "tests/display_macro.rs (`app/go-page`)",
        old: r#"(deduce {:when #{(expand (app/go-page ?p ?t ?m))}
         :assert #{(syntax (concept :app/go :the demo.app/go :as {:page entity}))
                   (syntax (view/html (?p :app/page ?m) (?p :app/title ?t)))}} @name :go-page)"#,
        new: r#"(deduce {:when #{(?f :syntax-form `(app/go-page ?p ?t ?m))}
         :assert #{(?f :syntax-expansion* `(concept :app/go :the demo.app/go :as {:page entity}))
                   (?f :syntax-expansion* `(view/html (?p :app/page ?m) (?p :app/title ?t)))}})"#,
        waits: None,
        cases: &[same(
            "a claim and a view that invokes it",
            "(app/go-page app:main ?t [:h1 {:onclick (:app/go! {:page app:main})} ?t])",
        )],
    },
    Macro {
        name: "panel",
        source: "tests/display_macro.rs (`app/panel`)",
        old: r#"(deduce {:when #{(expand (app/panel ?p))}
         :assert #{(syntax (view/html (?p :app/aside [:h1 {:onclick (:app/open! {:page ?p})} ?t])
                             (?p :app/title ?t)))}} @name :panel)"#,
        new: r#"(rule (deduce (?f :syntax-expansion*
             `(view/html (?p :app/aside [:h1 {:onclick (:app/open! {:page ?p})} ?t])
                (?p :app/title ?t))))
  (?f :syntax-form `(app/panel ?p)))"#,
        waits: None,
        cases: &[same("a handler of the macro's own", "(app/panel app:main)")],
    },
    Macro {
        name: "greet",
        source: "tests/refusal_codes.rs, tests/supplied.rs",
        old: r#"(deduce {:when #{(expand (app/greet ?who)) (:keyword ?who)}
         :assert #{(refusal ?who "is a keyword, and a greeting names someone" :app/keyword-greeted)}} @name :app/greet)
(deduce {:when #{(expand (app/greet ?who)) (:vector ?who)}
         :assert #{(refusal ?who "is a list, and a greeting names someone" :app/list-greeted)}} @name :app/greet)
(deduce {:when #{(expand (app/greet ?who))}
         :assert #{(refusal ?who "is not greeted yet")}} @name :app/greet)"#,
        new: r#"(rule (deduce (?f :syntax-error* {:at ?who :reason "is a keyword, and a greeting names someone"}))
  (?f :syntax-form `(app/greet ?who))
  (keyword ?who))
(rule (deduce (?f :syntax-error* {:at ?who :reason "is a list, and a greeting names someone"}))
  (?f :syntax-form `(app/greet ?who))
  (list ?who))
(rule (deduce (?f :syntax-error* {:at ?who :reason "is not greeted yet"}))
  (?f :syntax-form `(app/greet ?who))
  (unless (keyword ?who))
  (unless (list ?who)))"#,
        waits: None,
        cases: &[
            same("a keyword", "(app/greet :someone)"),
            same("a list", "(app/greet [\"someone\"])"),
            same("text", "(app/greet \"someone\")"),
        ],
    },
    Macro {
        name: "twice",
        source: "tests/phases.rs (`app/twice`), tests/phases.rs (`app/nothing`)",
        old: r#"(deduce {:when #{(expand (app/twice ?a))}
         :assert #{(syntax (assert ?a)) (syntax (frobnicate ?a))}} @name :twice)
(deduce {:when #{(expand (app/nothing ?x))}
         :assert #{(syntax (frobnicate ?x))}} @name :app/nothing)"#,
        new: r#"(deduce {:when #{(?f :syntax-form `(app/twice ?a))}
         :assert #{(?f :syntax-expansion* `(assert ?a))
                   (?f :syntax-expansion* `(frobnicate ?a))}})
(rule (deduce (?f :syntax-expansion* `(frobnicate ?x)))
  (?f :syntax-form `(app/nothing ?x)))"#,
        waits: None,
        cases: &[
            same(
                "one of two is no form",
                "(app/twice (item:1 :grocery/done true))",
            ),
            same("the one is no form", "(app/nothing 1)"),
        ],
    },
    Macro {
        name: "endless",
        source: "tests/phases.rs (`app/grow`, `app/nest`), tests/match_bound.rs (`app/loop`)",
        old: r#"(deduce {:when #{(expand (app/grow ?x))}
         :assert #{(syntax (app/grow [?x ?x]))}} @name :grow)
(deduce {:when #{(expand (app/deepen ?x))}
         :assert #{(syntax (app/deepen [[[[[[[[?x]]]]]]]]))}} @name :deepen)
(deduce {:when #{(expand (app/again ?x))}
         :assert #{(syntax (app/again ?x))}} @name :again)"#,
        new: r#"(rule (deduce (?f :syntax-expansion* `(app/grow [?x ?x])))
  (?f :syntax-form `(app/grow ?x)))
(rule (deduce (?f :syntax-expansion* `(app/deepen [[[[[[[[?x]]]]]]]])))
  (?f :syntax-form `(app/deepen ?x)))
(rule (deduce (?f :syntax-expansion* `(app/again ?x)))
  (?f :syntax-form `(app/again ?x)))"#,
        waits: None,
        cases: &[
            same("a form that doubles", "(app/grow 1)"),
            same("a form that deepens", "(app/deepen 1)"),
            same("a form that comes to itself", "(app/again 1)"),
        ],
    },
    Macro {
        name: "core-form",
        source: "tests/fixtures/core-form.clj",
        old: include_str!("../../tests/fixtures/core-form.clj"),
        new: CORE_FORM,
        waits: None,
        cases: CORE_FORM_CASES,
    },
    Macro {
        name: "core-form-keys",
        source: "tests/fixtures/core-form-keys.clj",
        old: include_str!("../../tests/fixtures/core-form-keys.clj"),
        new: CORE_FORM,
        waits: None,
        cases: &[
            same(
                "do of keys",
                "(app/do {:assert #{(?i :item/tag* ?b)} :retract #{(?i :item/tag* ?a)}
     :when #{(_ :item/retag! {:item ?i :from ?a :to ?b})}})",
            ),
            same(
                "do of keys that asserts and derives",
                "(app/do {:assert #{(?i :item/tag* ?n)} :deduce #{(?i :item/named ?n)} :when #{(?i :item/name ?n)}})",
            ),
            same(
                "do of keys that retracts and derives",
                "(app/do {:retract #{(?i :item/tag* ?n)} :deduce #{(?i :item/known ?n)} :when #{(?i :item/fresh ?n)}})",
            ),
        ],
    },
    Macro {
        name: "effect",
        source: "src/phase/prelude.clj (`effect`, three rules)",
        old: "",
        new: EFFECT,
        waits: None,
        cases: &[
            same(
                "asserts",
                "(rule (?c :todo/toggle! {:item ?todo}) (?todo :todo/status ?was)
  (?was boolean-not ?next) (assert (?todo :todo/status ?next)))",
            ),
            same(
                "asserts and retracts",
                "(rule (?c :item/retag! {:item ?i :from ?a :to ?b})
  (assert (?i :item/tag* ?b)) (retract (?i :item/tag* ?a)))",
            ),
            same(
                "a premise that must not hold",
                "(rule (?c :todo/toggle! {:item ?todo}) (unless (?todo :todo/done true))
  (assert (?todo :todo/status true)))",
            ),
            same(
                "writes nothing",
                "(rule (?c :todo/toggle! {:item ?todo}) (?todo :todo/status ?was))",
            ),
            same("no head", "(rule)"),
            same(
                "a head that is no fact",
                "(rule :todo/toggle! (assert (todo:1 :todo/seen true)))",
            ),
        ],
    },
    Macro {
        name: "concept",
        source: "src/phase/prelude.clj (`concept`, three rules)",
        old: "",
        new: CONCEPT,
        waits: None,
        cases: &[
            same(
                "a short name",
                "(rule (deduce (?i :grocery/item {:name ?n :done ?d})) (?i :grocery/name ?n) (?i :grocery/done ?d))",
            ),
            Case {
                what: "a relation in full",
                form: "(rule (deduce (?i :demo.grocery/entry {:name ?n})) (?i :grocery/name ?n))",
                respelled: None,
                decided: Some(Decided {
                    forms: Some(
                        "(deduce {:when #{(?i :grocery/name ?n)}
                                  :assert #{(?i :demo.grocery/entry {:name ?n})}})",
                    ),
                    why: "the guide, `definitions.md`: a concept named in full is its own claim, \
                          and one of a short name needs one",
                }),
            },
            same(
                "a starred relation in full",
                "(rule (deduce (?i :demo.grocery/label* ?n)) (?i :grocery/name ?n))",
            ),
            Case {
                what: "no premise",
                form: "(assert (item:1 :grocery/kind \"fruit\"))",
                respelled: None,
                decided: Some(Decided {
                    forms: Some("(assert (item:1 :grocery/kind \"fruit\"))"),
                    why: "#2247: what holds with no condition is stored",
                }),
            },
            same(
                "a head of two relations",
                "(rule (deduce (?i {:grocery/a ?n :grocery/b ?n})) (?i :grocery/name ?n))",
            ),
        ],
    },
    Macro {
        name: "concept-bound",
        source: "src/phase/prelude.clj (`bound`, the formula `syntax-bound`)",
        old: "",
        new: CONCEPT,
        waits: None,
        cases: &[Case {
            what: "markup bound by an equality",
            form: "(rule (deduce (?p :app/page {:html ?h})) (?p :app/title ?t) (?h = [:h1 ?t]))",
            respelled: None,
            decided: Some(Decided {
                forms: Some(
                    "(deduce {:when #{(?p :app/title ?t) (?h = [:h1 ?t])}
                              :assert #{(?p :app/page {:html ?h})}})",
                ),
                why: "an equality is a constraint the compiler closes, so no rule about syntax \
                      moves the list into the head",
            }),
        }],
    },
    Macro {
        name: "concept-elected",
        source: "src/phase/prelude.clj (`max-field`, `min-field`)",
        old: "",
        new: "",
        waits: Some(COMPUTED_NAMES),
        cases: &[
            same(
                "the greatest",
                "(rule (deduce (?t :todo/best {:rank (max ?rank) :title ?title}))
  (?t :todo/rank* ?rank) (?t :todo/title ?title))",
            ),
            same(
                "the least",
                "(rule (deduce (?t :todo/first {:rank (min ?rank) :title ?title}))
  (?t :todo/rank* ?rank) (?t :todo/title ?title))",
            ),
        ],
    },
    Macro {
        name: "deduce-short",
        source: "src/phase/prelude.clj (`deduce`, `deduce*`, `the`)",
        old: "",
        new: "",
        waits: Some("nothing: the forms are removed (#1625)"),
        cases: &[
            refused(
                "a head and premises",
                "(rule (deduce (?i :item/fresh ?n)) (?i :item/name ?n) (?i :item/tag* \"new\"))",
                "#1625: `concept` is the written form, and `deduce` takes a map",
            ),
            refused(
                "several heads",
                "(deduce {:when #{(?i :item/name ?n)} :assert #{(?i :item/named ?n) (?i :item/known ?n)}})",
                "#1625: `deduce*` is removed; the map form concludes several facts",
            ),
            same(
                "a map that says `:the`",
                "(deduce {:the :demo.item/x :when #{(?i :item/name ?n)} :assert #{(?i :item/x ?n)}})",
            ),
        ],
    },
];

/// The forms `tests/core_form.rs` writes, and more of each kind.
const CORE_FORM_CASES: &[Case] = &[
    Case {
        what: "assert-each with keyword pairs",
        form: r#"(app/assert-each #{(?i :item/name ?n) (?i :item/tag* "new")} :name :add :doc "an item, tagged new"
  (_ :item/add! {:name ?n})
  ({:name ?n} entity-from ?i))"#,
        respelled: Some(
            r#"(app/assert-each #{(?i :item/name ?n) (?i :item/tag* "new")} @name :add @description "an item, tagged new"
  (_ :item/add! {:name ?n})
  ({:name ?n} entity-from ?i))"#,
        ),
        decided: None,
    },
    same(
        "assert-each",
        r#"(app/assert-each #{(?i :item/name ?n) (?i :item/tag* "new")}
  (_ :item/add! {:name ?n})
  ({:name ?n} entity-from ?i))"#,
    ),
    same(
        "retract-each",
        r#"(app/retract-each #{(?i :item/tag* "new")} (_ :item/add! {:name ?n}) (?i :item/name ?n))"#,
    ),
    same(
        "derive",
        r#"(app/derive (?i :item/fresh ?n)
  (?i :item/name ?n)
  (?i :item/tag* "new"))"#,
    ),
    same(
        "derive-each",
        "(app/derive-each #{(?i :item/named ?n) (?i :item/known ?n)}
  (?i :item/name ?n))",
    ),
    same(
        "do of effects",
        "(app/do {:effect #{(assert (?i :item/tag* ?b)) (retract (?i :item/tag* ?a))}
     :when #{(_ :item/retag! {:item ?i :from ?a :to ?b})}})",
    ),
    same(
        "do of keys",
        "(app/do {:assert #{(?i :item/tag* ?b)} :retract #{(?i :item/tag* ?a)}
     :when #{(_ :item/retag! {:item ?i :from ?a :to ?b})}})",
    ),
    same(
        "do that writes and derives",
        "(app/do {:effect #{(assert (?i :item/tag* ?n)) (derive (?i :item/named ?n))} :when #{(?i :item/name ?n)}})",
    ),
    same(
        "do that derives alone",
        "(app/do {:effect #{(derive (?i :item/named ?n)) (derive (?i :item/known ?n))} :when #{(?i :item/name ?n)}})",
    ),
    same(
        "do with no when",
        r#"(app/do {:effect #{(assert (item:1 :item/name "milk"))}})"#,
    ),
    same(
        "do of effects that retracts and derives",
        "(app/do {:effect #{(retract (?i :item/tag* ?n)) (derive (?i :item/known ?n))} :when #{(?i :item/fresh ?n)}})",
    ),
    same(
        "derive of what is no fact",
        "(app/derive 1 (?i :item/name ?n))",
    ),
    refused(
        "do of nothing",
        "(app/do {})",
        "no decision: a rule that writes nothing is no result worth keeping, and the rules here \
         conclude nothing of it",
    ),
];

/// `fixtures/core-form.clj` and `core-form-keys.clj` as rules about
/// syntax. The two shapes of `app/do` are one set of rules: which keys a
/// form writes is no longer chosen by the order of rules, so both are
/// read into the same facts of the form.
const CORE_FORM: &str = r#"
(concept :app-do/assert :the app.do.form/assert :as any)
(concept :app-do/retract :the app.do.form/retract :as any)
(concept :app-do/derive :the app.do.form/derive :as any)
(concept :app-do/writes :the app.do.form/writes :as boolean)
(concept :app-do/derives :the app.do.form/derives :as boolean)

(rule (deduce (?f :app-do/assert* ?fact))
  (?f :syntax-form `(app/do {:effect #{... ?effects} ... _}))
  (?effects collection-member ?effect)
  (?effect = `(assert ?fact)))
(rule (deduce (?f :app-do/retract* ?fact))
  (?f :syntax-form `(app/do {:effect #{... ?effects} ... _}))
  (?effects collection-member ?effect)
  (?effect = `(retract ?fact)))
(rule (deduce (?f :app-do/derive* ?fact))
  (?f :syntax-form `(app/do {:effect #{... ?effects} ... _}))
  (?effects collection-member ?effect)
  (?effect = `(derive ?fact)))
(rule (deduce (?f :app-do/assert* ?fact))
  (?f :syntax-form `(app/do {:assert #{... ?facts} ... _}))
  (?facts collection-member ?fact))
(rule (deduce (?f :app-do/retract* ?fact))
  (?f :syntax-form `(app/do {:retract #{... ?facts} ... _}))
  (?facts collection-member ?fact))
(rule (deduce (?f :app-do/derive* ?fact))
  (?f :syntax-form `(app/do {:deduce #{... ?facts} ... _}))
  (?facts collection-member ?fact))

(rule (deduce (?f :app-do/writes* true)) (?f :app-do/assert* _))
(rule (deduce (?f :app-do/writes* true)) (?f :app-do/retract* _))
(rule (deduce (?f :app-do/derives* true)) (?f :app-do/derive* _))

(rule (deduce (?f :syntax-induction* `(induce {:when #{... ?premise} :assert ?asserts :retract ?retracts})))
  (?f :syntax-form `(app/do {:when (option #{... ?premise}) ... _}))
  (?f :app-do/writes* true)
  (?f :app-do/assert* ?each) (?asserts = (distinct ?each))
  (?f :app-do/retract* ?each2) (?retracts = (distinct ?each2)))
(rule (deduce (?f :syntax-deduction* `(deduce {:when #{... ?premise} :assert ?derives})))
  (?f :syntax-form `(app/do {:when (option #{... ?premise}) ... _}))
  (?f :app-do/derives* true)
  (?f :app-do/derive* ?each) (?derives = (distinct ?each)))

(rule (deduce (?f :syntax-expansion* `(app/do {:assert #{... ?fact} :when #{... ?premise}})))
  (?f :syntax-form `(app/assert-each #{... ?fact} ... ?premise)))
(rule (deduce (?f :syntax-expansion* `(app/do {:retract #{... ?fact} :when #{... ?premise}})))
  (?f :syntax-form `(app/retract-each #{... ?fact} ... ?premise)))
(rule (deduce (?f :syntax-expansion* `(app/do {:deduce #{... ?fact} :when #{... ?premise}})))
  (?f :syntax-form `(app/derive-each #{... ?fact} ... ?premise)))
(rule (deduce (?f :syntax-expansion* `(app/do {:deduce #{?fact} :when #{... ?premise}})))
  (?f :syntax-form `(app/derive ?fact ... ?premise))
  (fact ?fact))
"#;

/// The `effect` of the prelude with no formula: each part of its body is
/// told by its shape, and each kind gathered.
const EFFECT: &str = r#"
(concept :syntax-effect/assert :the syntax.of.effect/assert :as any)
(concept :syntax-effect/retract :the syntax.of.effect/retract :as any)
(concept :syntax-effect/premise :the syntax.of.effect/premise :as any)
(concept :syntax-effect/write :the syntax.of.effect/write :as any)
(concept :syntax-effect/writes :the syntax.of.effect/writes :as boolean)

(rule (deduce (?f :syntax-effect/assert* ?fact))
  (?f :syntax-form `(rule _ ... ?body))
  (?body collection-member ?part)
  (?part = `(assert ?fact)))
(rule (deduce (?f :syntax-effect/retract* ?fact))
  (?f :syntax-form `(rule _ ... ?body))
  (?body collection-member ?part)
  (?part = `(retract ?fact)))
(rule (deduce (?f :syntax-effect/premise* ?part))
  (?f :syntax-form `(rule _ ... ?body))
  (?body collection-member ?part)
  (unless (?f :syntax-effect/write* ?part)))
(rule (deduce (?f :syntax-effect/write* ?part))
  (?f :syntax-form `(rule _ ... ?body))
  (?body collection-member ?part)
  (?part = `(assert ?fact)))
(rule (deduce (?f :syntax-effect/write* ?part))
  (?f :syntax-form `(rule _ ... ?body))
  (?body collection-member ?part)
  (?part = `(retract ?fact)))
(rule (deduce (?f :syntax-effect/writes* true)) (?f :syntax-effect/assert* _))
(rule (deduce (?f :syntax-effect/writes* true)) (?f :syntax-effect/retract* _))

(rule (deduce (?f :syntax-induction*
                  `(induce {:when #{(?subject ?on ?value) ... ?premise} :assert ?asserts :retract ?retracts :on ?on})))
  (?f :syntax-form `(rule (?subject ?on ?value) ... _))
  (?f :syntax-effect/writes* true)
  (?f :syntax-effect/premise* ?each) (?premise = (distinct ?each))
  (?f :syntax-effect/assert* ?each2) (?asserts = (distinct ?each2))
  (?f :syntax-effect/retract* ?each3) (?retracts = (distinct ?each3)))

(rule (deduce (?f :syntax-error* {:at ?head :reason "is the head of an effect that writes nothing: its body holds what it writes, `(assert (?todo :todo/status ?next))` or `(retract …)`"}))
  (?f :syntax-form `(rule ?head ... _))
  (?f :syntax-form `(rule (_ _ _) ... _))
  (unless (?f :syntax-effect/writes* true)))
(rule (deduce (?f :syntax-error* {:at ?f :reason "has no head: an effect's first part is the fact of its trigger, `(rule (?todo :todo/toggle! {}) @name :app.todo/flip …)`"}))
  (?f :syntax-form `(rule)))
(rule (deduce (?f :syntax-error* {:at ?f :reason "has no head: an effect's first part is the fact of its trigger, `(rule (?todo :todo/toggle! {}) @name :app.todo/flip …)`"}))
  (?f :syntax-form `(rule _ ... _))
  (unless (?f :syntax-form `(rule (_ _ _) ... _))))
"#;

/// The `concept` of the prelude, as the guide writes it
/// (`metaprogramming.md`, "Who may define what"). It gives no claim: what
/// the record holds follows from the claims its premises read.
const CONCEPT: &str = r#"
(deduce {:when #{(?f :syntax-form `(rule (deduce (?subject ?relation ?value)) ... ?premise))
                 (keyword ?relation)}
         :assert #{(?f :syntax-expansion* `(deduce {:when #{... ?premise} :assert #{(?subject ?relation ?value)}}))}})
(rule (deduce (?f :syntax-error* {:at ?head :reason "is no head of a concept: it is one relation of one subject, `(?t :todo/card {:title ?x})`"}))
  (?f :syntax-form `(rule (deduce ?head) ... _))
  (unless (?f :syntax-form `(rule (deduce (_ _ _)) ... _))))
"#;
