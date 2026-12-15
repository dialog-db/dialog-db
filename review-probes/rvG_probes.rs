//! Reviewer probes (rvG). Not part of the branch: each prints what the
//! system does, and asserts nothing so every probe runs. Copy to
//! rust/dialog-notation/tests/rvg_probes.rs to run.

#![allow(deprecated, dead_code, unused)]

use anyhow::Result;
use dialog_notation::{Analyzer, Error, check};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

fn refusals(text: &str) -> Vec<Error> {
    let mut analyzer = Analyzer::new()
        .unwrap()
        .with_policies(dialog_html::policies());
    let checked = check(&mut analyzer, text);
    checked
        .refusals()
        .filter_map(|said| said.refusal.clone())
        .collect()
}

fn messages(text: &str) -> Vec<String> {
    let mut analyzer = Analyzer::new()
        .unwrap()
        .with_policies(dialog_html::policies());
    let checked = check(&mut analyzer, text);
    checked
        .refusals()
        .map(|said| format!("{} @ {:?}", said.message, said.span))
        .collect()
}

async fn say(notebook: &mut Notebook, label: &str, text: &str) {
    let result = notebook.submit(text).await;
    match result {
        Ok((rows, said)) => println!(
            "PROBE {label}: OK rows={rows:?} said={:?}",
            said.iter().map(|d| d.message.clone()).collect::<Vec<_>>()
        ),
        Err(error) => println!("PROBE {label}: ERR {error:#}"),
    }
}

const PAGE: &str = r#"
(claim (:app/title text) :demo.app/title)
(claim (:app/page {:html any}) :demo.app/page)
(claim (:board/score* text) :demo.board/score)
(claim (:board/num* natural) :demo.board/num)
(claim (:board/int integer) :demo.board/int)
(claim (:board/flt float) :demo.board/flt)
(claim (:board/big natural) :demo.board/big)
(claim (:board/any any) :demo.board/any)
(claim (:board/rec {:x natural :y (option natural)}) :demo.board/rec)
(command (:app/say! {:t text}) :demo.app/say)
(command (:app/n! {:n natural}) :demo.app/n)
(command (:app/n8! {:n natural8}) :demo.app/n8)
(command (:app/i! {:n integer}) :demo.app/i)
(command (:app/f! {:n float}) :demo.app/f)
(command (:app/b! {:b boolean}) :demo.app/b)
(command (:app/e! {:e entity}) :demo.app/e)
(command (:app/k! {:k keyword}) :demo.app/k)
(command (:app/en! {:s [:open :done]}) :demo.app/en)
(command (:app/a! {:v any}) :demo.app/a)
(claim (:got/v* any) :demo.got/v)
(assert (?x :got/v* ?v) (?i :app/say! {:t ?v}) (?x = got:1))
(assert (?x :got/v* ?v) (?i :app/n! {:n ?v}) (?x = got:1))
(assert (?x :got/v* ?v) (?i :app/n8! {:n ?v}) (?x = got:1))
(assert (?x :got/v* ?v) (?i :app/i! {:n ?v}) (?x = got:1))
(assert (?x :got/v* ?v) (?i :app/f! {:n ?v}) (?x = got:1))
(assert (?x :got/v* ?v) (?i :app/b! {:b ?v}) (?x = got:1))
(assert (?x :got/v* ?v) (?i :app/e! {:e ?v}) (?x = got:1))
(assert (?x :got/v* ?v) (?i :app/k! {:k ?v}) (?x = got:1))
(assert (?x :got/v* ?v) (?i :app/en! {:s ?v}) (?x = got:1))
(assert (?x :got/v* ?v) (?i :app/a! {:v ?v}) (?x = got:1))
"#;

const DATA: &str = r#"
(assert (app:main :app/title "Home"))
(assert (app:main :board/score* "s"))
(assert (app:main :board/num* 4))
(assert (app:main :board/int -3))
(assert (app:main :board/flt 2.5))
(assert (app:main :board/big 300))
(assert (app:main :board/any [1 2]))
(assert (app:main :board/rec {:x 1}))
"#;

/// Check, draw, fire, post (as the host does: the send's tree, then
/// `.text()`), then read what the rule copied out of the command.
async fn e2e(label: &str, send: &str, binds: &str) -> Result<()> {
    let view = format!(
        "(view/html (?p :app/page [:h1 {{:onclick {send}}} ?t]) (?p :app/title ?t) {binds})"
    );
    let found = refusals(&format!("{PAGE}\n{view}"));
    let mut nb = Notebook::open().await?;
    let document = format!("{PAGE}\n{DATA}\n{view}");
    if let Err(error) = nb.submit(&document).await {
        println!("PROBE m1 {label}: check={found:?} submit ERR {error:#}");
        return Ok(());
    }
    let mut page = nb
        .page(
            "(select (app:main :app/page {:html ?h}))",
            dialog_html::StringHost::default(),
        )
        .await?;
    nb.frame(&mut page).await?;
    let fired = page.html.fired(&dialog_html::Fired {
        binding: 0,
        data: Vec::new(),
    });
    let command = match fired {
        Ok(command) => command,
        Err(error) => {
            println!("PROBE m1 {label}: check={found:?} fired ERR {error:?}");
            return Ok(());
        }
    };
    let tree = command.send();
    let text = command.text();
    println!(
        "PROBE m1 {label}: check={found:?} send={:?} text={:?}",
        tree.as_ref().map(|t| t.to_string()),
        text
    );
    if let Ok(tree) = tree {
        // As the host posts it: the tree, checked by an analyzer that
        // read the document.
        let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        let _ = check(&mut analyzer, &document);
        let checked = dialog_notation::check_trees(&mut analyzer, vec![tree.clone()]);
        let refused: Vec<String> = checked.refusals().map(|r| r.message.clone()).collect();
        if !refused.is_empty() {
            println!("PROBE m1 {label} post-tree: REFUSED {refused:?}");
        } else {
            match dialog_notation::apply(&nb.branch, &checked, &nb.operator).await {
                Ok(_) => println!("PROBE m1 {label} post-tree: OK"),
                Err(error) => println!("PROBE m1 {label} post-tree: ERR {error:?}"),
            }
        }
        say(&mut nb, &format!("m1 {label} stored"), "(select (got:1 :got/v* ?v))").await;
    }
    Ok(())
}

#[dialog_common::test]
async fn rvg_m1_send_typing() -> Result<()> {
    let say_ = "(:app/say! {:t ?n})";
    let n = "(:app/n! {:n ?n})";
    let n8 = "(:app/n8! {:n ?n})";
    let i = "(:app/i! {:n ?n})";
    let f = "(:app/f! {:n ?n})";
    let b = "(:app/b! {:b ?n})";
    let e = "(:app/e! {:e ?n})";
    let k = "(:app/k! {:k ?n})";
    let en = "(:app/en! {:s ?n})";
    let a = "(:app/a! {:v ?n})";
    for (label, send, binds) in [
        // facts of each type into mismatched numeric fields
        ("int(-3)->natural", n, "(?p :board/int ?n)"),
        ("float(2.5)->natural", n, "(?p :board/flt ?n)"),
        ("float(2.5)->integer", i, "(?p :board/flt ?n)"),
        ("natural(300)->natural8", n8, "(?p :board/big ?n)"),
        ("natural(4)->float", f, "(?p :board/num* (max ?n))"),
        ("int(-3)->float", f, "(?p :board/int ?n)"),
        ("text->natural", n, "(?p :app/title ?n)"),
        ("many-natural->natural", n, "(?p :board/num* ?n)"),
        ("any([1 2])->text", say_, "(?p :board/any ?n)"),
        ("any([1 2])->natural", n, "(?p :board/any ?n)"),
        ("optional-absent->natural", n, "(?p :board/rec {:x ?x :y (option ?n)})"),
        ("optional-member->text", say_, "(?p :board/rec {:x ?x :y (option ?n)})"),
        // constants
        ("const -5 ->natural", n, "(?n = -5)"),
        ("const 2.5 ->natural", n, "(?n = 2.5)"),
        ("const 2.5 ->integer", i, "(?n = 2.5)"),
        ("const 300 ->natural8", n8, "(?n = 300)"),
        ("const 5 ->float", f, "(?n = 5)"),
        ("const true ->text", say_, "(?n = true)"),
        ("const \"x\" ->boolean", b, "(?n = \"x\")"),
        ("const :foo ->entity", e, "(?n = :foo)"),
        ("const x:1 ->keyword", k, "(?n = x:1)"),
        ("const :open ->enum", en, "(?n = :open)"),
        ("const :bogus ->enum", en, "(?n = :bogus)"),
        ("const {:a 1} ->any", a, "(?n = {:a 1})"),
        ("const {:a 1} ->text", say_, "(?n = {:a 1})"),
        ("const #{1 2} ->any", a, "(?n = #{1 2})"),
        ("const #{1 2} ->text", say_, "(?n = #{1 2})"),
        ("const [1 2] ->any", a, "(?n = [1 2])"),
        ("const [1 2] ->text", say_, "(?n = [1 2])"),
        // formulas
        ("difference(4-5)->natural", n, "(?p :board/num* (max ?x)) ({:of ?x :subtract 5} math/difference ?n)"),
        ("difference(4-1)->natural", n, "(?p :board/num* (max ?x)) ({:of ?x :subtract 1} math/difference ?n)"),
        ("sum(2.5+1.0)->natural", n, "(?p :board/flt ?x) ({:of ?x :with 1.0} math/sum ?n)"),
        ("sum(-3+1)->natural", n, "(?p :board/int ?x) ({:of ?x :with -1} math/sum ?n)"),
        ("sum(4+1)->integer", i, "(?p :board/num* (max ?x)) ({:of ?x :with 1} math/sum ?n)"),
        ("product(300*1)->natural8", n8, "(?p :board/big ?x) ({:of ?x :times 1} math/product ?n)"),
        ("floor(-3)->natural", n, "(?p :board/int ?x) (?x math/floor ?n)"),
        ("floor(2.5)->natural", n, "(?p :board/flt ?x) (?x math/floor ?n)"),
        ("round(2.5)->float", f, "(?p :board/flt ?x) (?x math/round ?n)"),
        ("length->integer", i, "(?t text/length ?n)"),
        ("length->float", f, "(?t text/length ?n)"),
        ("length->text", say_, "(?t text/length ?n)"),
        ("like->text", say_, "({:text ?t :pattern \"H*\"} text/like ?n)"),
        ("like->boolean", b, "({:text ?t :pattern \"H*\"} text/like ?n)"),
        ("from->text", say_, "(?p :board/num* (max ?x)) (?x text/from ?n)"),
        ("upper->natural", n, "(?t text/upper-case ?n)"),
        ("concat->text", say_, "({:first ?t :second \"!\"} text/concatenate ?n)"),
        ("not->boolean", b, "(?t text/length ?l) (?f = false) (?f boolean/not ?n)"),
        ("not->text", say_, "(?f = false) (?f boolean/not ?n)"),
        ("float/parse->natural", n, "(\"2.5\" float/parse ?n)"),
        ("float/parse->float", f, "(\"2.5\" float/parse ?n)"),
        ("uparse->text", say_, "(\"5\" unsigned-integer/parse ?n)"),
        ("sparse->text", say_, "(\"5\" signed-integer/parse ?n)"),
        ("derive->text", say_, "({:of ?t :with 1} entity/derive ?n)"),
        ("layer/memory->entity", e, "(\"draft\" layer/memory ?n)"),
        ("layer/memory->text", say_, "(\"draft\" layer/memory ?n)"),
        ("position->text", say_, "({:member ?p :after \"\" :before \"\"} dialog/position ?n)"),
        ("position->natural", n, "({:member ?p :after \"\" :before \"\"} dialog/position ?n)"),
        ("entity/from->entity", e, "({:relation :demo.app/title :payload ?t} entity/from ?n)"),
        // folds
        ("count->natural", n, "(?p :board/score* (count ?n))"),
        ("count->natural8", n8, "(?p :board/score* (count ?n))"),
        ("count->float", f, "(?p :board/score* (count ?n))"),
        ("count->text", say_, "(?p :board/score* (count ?n))"),
        ("distinct->any", a, "(?p :board/num* (distinct ?n))"),
        ("distinct->text", say_, "(?p :board/num* (distinct ?n))"),
        ("distinct->natural", n, "(?p :board/num* (distinct ?n))"),
        ("max->text", say_, "(?p :board/num* (max ?n))"),
        ("max->natural8", n8, "(?p :board/num* (max ?n))"),
        ("min-int->natural", n, "(?p :board/int (min ?n))"),
        ("count-in-record->text", say_, "(?p :board/score* (count ?c)) (?c = ?n)"),
        // equality chain
        ("chain const 5 ->text", say_, "(?m = 5) (?n = ?m)"),
        ("chain fact->text", say_, "(?p :board/num* (max ?m)) (?m = ?k) (?k = ?n)"),
        ("chain title->natural", n, "(?m = ?t) (?n = ?m)"),
        // unless
        ("unless-only", say_, "(unless (?n = 5))"),
        // bound by both a typed fact and an any fact
        ("two-binders", say_, "(?p :board/any ?n) (?p :board/num* ?n)"),
    ] {
        e2e(label, send, binds).await?;
    }
    Ok(())
}

/// A value from another concept, view or a concept with two definitions
/// of different types.
#[dialog_common::test]
async fn rvg_m1_from_other_definitions() -> Result<()> {
    let extra = r#"
(claim (:x/val any) :demo.x/val)
(concept (?p :x/val ?v) (?p :app/title ?v))
(concept (?p :x/val ?v) (?p :board/num* (max ?v)))
(claim (:x/rec {:n integer}) :demo.x/rec)
(concept (?p :x/rec {:n ?v}) (?p :board/int ?v))
"#;
    for (label, send, binds) in [
        ("two-defs any->text", "(:app/say! {:t ?n})", "(?p :x/val ?n)"),
        ("concept natural from int ->natural", "(:app/n! {:n ?n})", "(?p :x/rec {:n ?n})"),
        ("view html ->text", "(:app/say! {:t ?n})", "(?q :app/page {:html ?n}) (?q = app:other)"),
    ] {
        let view = format!(
            "(view/html (?p :app/page [:h1 {{:onclick {send}}} ?t]) (?p :app/title ?t) {binds})"
        );
        let doc = format!("{PAGE}\n{extra}\n{view}");
        println!("PROBE m1x {label}: check={:?}", refusals(&doc));
        let mut nb = Notebook::open().await?;
        say(&mut nb, &format!("m1x {label} submit"), &format!("{PAGE}\n{DATA}\n{extra}\n{view}")).await;
        say(&mut nb, &format!("m1x {label} recs"), "(select (?p :x/rec ?r))").await;
    }
    Ok(())
}

const M2BASE: &str = r#"(claim (:app/title text) :demo.app/title)
(claim (:app/page {:html any}) :demo.app/page)
(claim (:app/c {:v any}) :demo.app/c)
(claim (:app/cached any) :demo.app/cached)
(claim (:x/pair {:a any :b any}) :demo.x/pair)
(concept (?p :x/pair {:a ?a :b ?b}) (?p :app/title ?t) (?a = [:w ?b]) (?b = ?t))
(assert (p:1 :app/title "Home"))
(assert (p:1 :app/cached [:h1 "Home"]))"#;

#[dialog_common::test]
async fn rvg_m2_self_holding() -> Result<()> {
    for (label, body) in [
        // misses?
        ("map", "(select (?p :app/title ?t) (?h = {:a ?t}) (?h = ?t))"),
        ("nested-list", "(select (?p :app/title ?t) (?h = [:a [:b ?t]]) (?h = ?t))"),
        ("three-chain", "(select (?p :app/title ?t) (?h = [:a ?t]) (?t = ?u) (?u = ?w) (?w = ?h))"),
        ("late-merge", "(select (?p :app/title ?t) (?h = [:a ?x]) (?y = ?h) (?x = ?z) (?z = ?y))"),
        ("two-list-bindings", "(select (?p :app/title ?t) (?h = [:a ?x]) (?h = [:a [:b ?x]]))"),
        ("direct-self", "(select (?p :app/title ?t) (?h = [:a ?h]))"),
        ("direct-self-concept", "(concept (?p :app/c {:v ?h}) (?p :app/title ?t) (?h = [:a ?h]))"),
        ("through-concept", "(select (?p :x/pair {:a ?h :b ?h}))"),
        ("left-circular", "(select (?p :app/title ?t) ([:a ?x] = ?h) ([:b ?h] = ?x))"),
        ("in-record-member", "(select (?p :app/c {:v ?h}) (?h = [:a ?t]) (?t = ?h))"),
        ("optional-tied", "(claim (:x/opt {:a text :b (option any)}) :demo.x/opt) (select (?p :x/opt {:a ?a :b (option ?t)}) (?h = [:a ?t]) (?h = ?t))"),
        ("unless-tie", "(select (?p :app/title ?t) (?h = [:a ?t]) (unless (?h = ?t)))"),
        ("view-three-lists", "(view/html (?p :app/page ?h) (?p :app/title ?t) (?h = [:h1 ?x]) (?x = [:b ?y]) (?y = [:i ?h]))"),
        ("deduce-map-when-circular", "(deduce {:when #{(?p :app/title ?t) (?h = [1 ?x]) (?x = [2 ?h])} :assert #{(?p :app/cached ?h)}})"),
        ("deduce-terms-when", "(deduce :when #{(?p :app/title ?t) (?h = [1 ?t]) (?h = ?t)} :assert #{(?p :app/cached ?h)})"),
        ("induce", "(induce (?p :app/cached ?h) (?p :app/title ?t) (?h = [1 ?t]) (?h = ?t))"),
        ("assert-with-premises", "(assert (?p :app/cached ?h) (?p :app/title ?t) (?h = [1 ?t]) (?h = ?t))"),
        ("rule-form", "(rule (?p :app/cached ?h) (?p :app/title ?t) (?h = [1 ?t]) (?h = ?t))"),
        // false positives?
        ("fp shared tail", "(select (?p :app/title ?t) (?h = [:a ?t]) (?g = [:b ?t]))"),
        ("fp equal lists", "(select (?p :app/title ?t) (?h = [:a ?t]) (?g = [:a ?t]) (?g = ?h))"),
        ("fp swapped", "(select (?p :app/title ?t) (?u = \"x\") (?h = [?t ?u]) (?g = [?u ?t]))"),
        ("fp nested-not-self", "(select (?p :app/title ?t) (?h = [:a ?x]) (?x = [:b ?t]))"),
        ("fp list equal cached", "(select (?p :app/title ?t) (?h = [:h1 ?t]) (?p :app/cached ?h))"),
        ("fp list held by two vars", "(select (?p :app/title ?t) (?h = [:a ?t]) (?h = ?g) (?k = [:b ?g]))"),
        ("fp view nested markup", "(view/html (?p :app/page ?h) (?p :app/title ?t) (?h = [:div ?a]) (?a = [:span ?t]))"),
    ] {
        let text = format!("{M2BASE}\n{body}");
        println!("PROBE m2 check {label}: {:?}", refusals(&text));
        let mut nb = Notebook::open().await?;
        say(&mut nb, &format!("m2 {label} apply"), &text).await;
    }
    Ok(())
}

/// Recursion through a rule, not within one clause: a path list built
/// from the same relation of another row.
#[dialog_common::test]
async fn rvg_m2_recursion_through_rule() -> Result<()> {
    let text = r#"(claim (:t/parent entity) :demo.t/parent)
(claim (:t/root boolean) :demo.t/root)
(claim (:t/path {:p any}) :demo.t/path)
(concept (?n :t/path {:p ?p}) (?n :t/root true) (?p = [?n]))
(concept (?n :t/path {:p ?p}) (?n :t/parent ?m) (?m :t/path {:p ?q}) (?p = [?n ?q]))
(assert (n:1 :t/root true)) (assert (n:2 :t/parent n:1)) (assert (n:3 :t/parent n:2))
(select (?n :t/path {:p ?p}))"#;
    println!("PROBE m2 recursion check: {:?}", refusals(text));
    let mut nb = Notebook::open().await?;
    say(&mut nb, "m2 recursion apply", text).await;
    Ok(())
}

/// Item 3: positions and printing of `([…] = ?h)`.
#[dialog_common::test]
async fn rvg_equality_rewrite() -> Result<()> {
    for (label, body) in [
        ("mistyped-left", "(select (?p :app/title ?t) ([:h1 ?t] = ?h) (?p :app/title ?h) (?p :app/nope ?h))"),
        ("left-in-view-sent", "(command (:app/say! {:t text}) :demo.app/say) (view/html (?p :app/page [:h1 {:onclick (:app/say! {:t ?h})} ?t]) (?p :app/title ?t) ([:b ?t] = ?h))"),
        ("left-after-error", "(select (?p :app/title ?t)\n  ([:h1 ?t] = ?h)\n  (?h frobnicate ?z))"),
        ("left-quoted", "(claim (:q/src any) :demo.q/src) (assert (q:1 :q/src '([:h1 ?t] = ?h)))"),
        ("left-nonvar", "(select (?p :app/title ?t) ([:h1 ?t] = \"x\"))"),
        ("left-two-vars", "(select (?p :app/title ?t) ([:h1 ?t] = ?h ?g))"),
    ] {
        let text = format!("{M2BASE}\n{body}");
        println!("PROBE eq check {label}: {:?}", messages(&text));
        let mut nb = Notebook::open().await?;
        say(&mut nb, &format!("eq {label} apply"), &text).await;
        say(&mut nb, &format!("eq {label} read q"), "(select (q:1 :q/src ?s))").await;
    }
    // A concept written with the list on the left, read back as stored.
    let mut nb = Notebook::open().await?;
    let text = format!(
        "{M2BASE}\n(concept (?p :app/c {{:v ?h}}) (?p :app/title ?t) ([:h1 ?t] = ?h))"
    );
    say(&mut nb, "eq stored concept", &text).await;
    say(&mut nb, "eq stored concept read", "(select (?p :app/c ?v))").await;
    Ok(())
}

/// Item 4: `entity/from` fixing its inputs.
#[dialog_common::test]
async fn rvg_fixes_entity_from() -> Result<()> {
    let base = r#"(claim (:n/text text) :demo.n/text)
(claim (:n/len natural) :demo.n/len)
(claim (:n/num any) :demo.n/num)
(claim (:n/out any) :demo.n/out)
(claim (:n/two {:a any :b any}) :demo.n/two)
(assert (n:1 :n/text "a")) (assert (n:2 :n/text "bb")) (assert (n:3 :n/text "a"))
(assert (n:1 :n/num 1)) (assert (n:2 :n/num 1.0))"#;
    for (label, rule, read) in [
        // the head's subject from entity/from of only part of what the value is computed from
        ("partial-record", "(deduce (?e :n/out ?n) (?x :n/text ?t) (?t text/length ?n) ({:t ?t} entity/from ?e) (?x :n/text ?t2))", "(select (?e :n/out ?v))"),
        // the value from a read of a subject that entity/from does not hold
        ("value-from-other-subject", "(deduce (?e :n/out ?x) (?x :n/text ?t) ({:t ?t} entity/from ?e))", "(select (?e :n/out ?v))"),
        ("subjectless-len", "(deduce (:n/len ?n) (?e :n/text ?t) (?t text/length ?n))", "(select (?e :n/len ?v))"),
        // a natural and a float equal as numbers: one entity?
        ("numbers-one-entity", "(deduce (?e :n/out ?v) (?x :n/num ?v) ({:v ?v} entity/from ?e))", "(select (?e :n/out ?v))"),
        ("subjectless-num", "(deduce (:n/out ?v) (?x :n/num ?v))", "(select (?e :n/out ?v))"),
        ("record-from-two", "(deduce (?e :n/two {:a ?a :b ?b}) (?x :n/text ?a) (?y :n/text ?b) ({:a ?a} entity/from ?e))", "(select (?e :n/two ?v))"),
    ] {
        let text = format!("{base}\n{rule}");
        println!("PROBE fix check {label}: {:?}", refusals(&text));
        let mut nb = Notebook::open().await?;
        say(&mut nb, &format!("fix {label} apply"), &text).await;
        say(&mut nb, &format!("fix {label} read"), read).await;
    }
    Ok(())
}

/// Item 5: optional members.
#[dialog_common::test]
async fn rvg_optional_members() -> Result<()> {
    let base = r#"(claim (:o/title text) :demo.o/title)
(claim (:o/due text) :demo.o/due)
(claim (:o/card {:title text :due (option text)}) :demo.o/card)
(concept (?o :o/card {:title ?t :due (option ?d)}) (?o :o/title ?t) (?o :o/due (option ?d)))
(claim (:o/brief {:title text :due (option text)}) :demo.o/brief)
(concept (?o :o/brief {:title ?t :due (option ?d)}) (?o :o/card {:title ?t :due (option ?d)}))
(claim (:o/top {:title text :due (option text)}) :demo.o/top)
(concept (?o :o/top {:title ?t :due (option ?d)}) (?o :o/brief {:title ?t :due (option ?d)}))
(claim (:o/strict {:title text :due text}) :demo.o/strict)
(concept (?o :o/strict {:title ?t :due ?d}) (?o :o/title ?t) (?o :o/due ?d))
(claim (:o/page {:html any}) :demo.o/page)
(claim (:o/tags {:tags any}) :demo.o/tags)
(concept (?o :o/tags {:tags (distinct ?t)}) (?o :o/title _) (?o :o/card {:title ?t :due (option ?d)}))"#;
    for (label, data) in [
        ("all-present", "(assert (o:1 :o/title \"a\")) (assert (o:1 :o/due \"mon\")) (assert (o:2 :o/title \"b\")) (assert (o:2 :o/due \"tue\"))"),
        ("all-absent", "(assert (o:1 :o/title \"a\")) (assert (o:2 :o/title \"b\"))"),
        ("some", "(assert (o:1 :o/title \"a\")) (assert (o:1 :o/due \"mon\")) (assert (o:2 :o/title \"b\"))"),
    ] {
        let mut nb = Notebook::open().await?;
        say(&mut nb, &format!("opt {label} setup"), &format!("{base}\n{data}")).await;
        for (q, select) in [
            ("card", "(select (?o :o/card {:title ?t :due (option ?d)}))"),
            ("card-whole", "(select (?o :o/card ?c))"),
            ("brief", "(select (?o :o/brief ?c))"),
            ("top(2 deep)", "(select (?o :o/top ?c))"),
            ("top asked opt", "(select (?o :o/top {:title ?t :due (option ?d)}))"),
            ("card asked non-opt", "(select (?o :o/card {:title ?t :due ?d}))"),
            ("strict asked opt", "(select (?o :o/strict {:title ?t :due (option ?d)}))"),
            ("tags", "(select (?o :o/tags ?c))"),
        ] {
            say(&mut nb, &format!("opt {label} {q}"), select).await;
        }
        say(
            &mut nb,
            &format!("opt {label} view"),
            "(view/html (?o :o/page [:p ?t \" \" ?d]) (?o :o/top {:title ?t :due (option ?d)}))",
        )
        .await;
        say(&mut nb, &format!("opt {label} view read"), "(select (?o :o/page {:html ?h}))").await;
    }
    Ok(())
}

/// Item 6: cost of reading the level queries again.
#[dialog_common::test]
async fn rvg_subscribed_left_out_cost() -> Result<()> {
    let mut nb = Notebook::open().await?;
    let mut data = String::from(
        "(claim (:c/name text) :demo.c/name) (claim (:c/list entity) :demo.c/list)
         (claim (:c/tag* text) :demo.c/tag)
         (claim (:c/page {:html any}) :demo.c/page)\n",
    );
    for l in 0..20 {
        data.push_str(&format!("(assert (l:{l} :c/name \"list {l}\"))\n"));
        for i in 0..20 {
            data.push_str(&format!(
                "(assert (i:{l}x{i} :c/list l:{l})) (assert (i:{l}x{i} :c/name \"item {i}\")) (assert (i:{l}x{i} :c/tag* \"a\")) (assert (i:{l}x{i} :c/tag* \"b\"))\n"
            ));
        }
    }
    nb.submit(&data).await?;
    let view = "(view/html (?l :c/page [:section [:h1 ?n] [:ul ... #{[:li ?in [:p ... #{[:b ?tag]}]]}]])
                 (?l :c/name ?n) (?i :c/list ?l) (?i :c/name ?in) (?i :c/tag* ?tag))";
    say(&mut nb, "cost view", view).await;
    let select = "(select (?l :c/page {:html ?h}))";
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let _ = check(&mut analyzer, &format!("{data}\n{view}"));
    let checked = check(&mut analyzer, select);
    println!("PROBE cost refusals: {:?}", checked.refusals().map(|r| r.message.clone()).collect::<Vec<_>>());
    for step in checked.steps() {
        if let dialog_notation::Step::Subscribed(s) = step {
            println!("PROBE cost queries per answer: {}", s.queries()?.len());
        } else {
            println!("PROBE cost step is not Subscribed: {step:?}");
        }
    }
    for round in 0..3 {
        let started = std::time::Instant::now();
        let answers = dialog_notation::answer(&nb.branch, &checked, &nb.operator).await;
        let whole = started.elapsed();
        let live: dialog_notation::live::Live = (&nb.branch).into();
        let started = std::time::Instant::now();
        for step in checked.steps() {
            if let dialog_notation::Step::Subscribed(s) = step {
                let _ = s.answer(&live, &nb.operator).await?;
            }
        }
        let levels = started.elapsed();
        println!(
            "PROBE cost round {round}: answer() {whole:?} (rows {}, left_out {}), levels alone {levels:?}",
            answers.forms.iter().map(|f| f.answered.as_ref().map(|r| r.len()).unwrap_or(0)).sum::<usize>(),
            answers.forms.iter().map(|f| f.left_out.len()).sum::<usize>()
        );
    }
    Ok(())
}

/// Item 6: left out on first answer, after removing the left-out rule's
/// trigger and adding it back. A rule that reads a relation no rule
/// derives is set aside (RuleError::Needs) and reported left out.
#[dialog_common::test]
async fn rvg_view_attribute_parity() -> Result<()> {
    let base = "(claim (:list/name text) :xyz.list/name) (claim (:list/x {:html any}) :app.list/x)";
    for word in ["view", "frobnicate", "class"] {
        let text = format!("{base}\n(view/html (?l :list/x ?x) (?l :list/name ?name) (?x = [:ul {{:{word} :row :of ?l}} ?name]))");
        println!("PROBE attr {word}: {:?}", messages(&text));
    }
    Ok(())
}

/// Item 6 after an update: the left-out rule retracted, then asserted
/// again, the subscription's select answered each time.
#[dialog_common::test]
async fn rvg_subscribed_left_out_updates() -> Result<()> {
    use dialog_query::rule::DeductiveRuleDescriptor;
    use serde_json::json;
    let (session, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let negating: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "p": { "the": "xyz.test/p", "as": "boolean:" } } },
        "when": [{
            "assert": { "with": { "base": { "the": "xyz.test/base", "as": "boolean:" } } },
            "where": { "this": { "?": { "name": "this" } }, "base": { "?": { "name": "p" } } }
        }],
        "unless": [{
            "assert": { "with": { "q": { "the": "xyz.test/q", "as": "boolean:" } } },
            "where": { "this": { "?": { "name": "this" } }, "q": true }
        }]
    }))?;
    let closing: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "q": { "the": "xyz.test/q", "as": "boolean:" } } },
        "when": [{
            "assert": { "with": { "p": { "the": "xyz.test/p", "as": "boolean:" } } },
            "where": { "this": { "?": { "name": "this" } }, "p": { "?": { "name": "q" } } }
        }]
    }))?;
    let negating = negating.compile()?;
    let closing = closing.compile()?;
    for rule in [negating.clone(), closing.clone()] {
        branch.transaction().assert(rule).commit().publish().perform(&session).await?;
    }
    branch
        .transaction()
        .assert(dialog_query::the!("xyz.test/base").of("id:alice".parse::<dialog_corpus::Entity>()?).is(true))
        .commit()
        .publish()
        .perform(&session)
        .await?;
    branch.refresh(&session).await?;
    let shaped = "(claim (:test/base boolean) :xyz.test/base)
(claim (:test/p boolean) :xyz.test/p)
(concept (?x :out/ps {:ps (distinct ?p)}) (?x :test/base _) (?x :test/p ?p))
(select (?x :out/ps ?ps))";
    let checked = check(&mut Analyzer::new()?.with_policies(dialog_html::policies()), shaped);
    let say = |label: &str, applied: &dialog_notation::Applied| {
        for form in &applied.answers.forms {
            println!(
                "PROBE lo {label}: answered={:?} left_out={:?}",
                form.answered.as_ref().map(|r| r.iter().map(|s| s.to_string()).collect::<Vec<_>>()),
                form.left_out
            );
        }
    };
    let applied = dialog_notation::apply(&branch, &checked, &session).await?;
    say("first", &applied);
    branch.transaction().retract(closing.clone()).commit().publish().perform(&session).await?;
    branch.refresh(&session).await?;
    let applied = dialog_notation::apply(&branch, &checked, &session).await?;
    say("closing retracted", &applied);
    branch.transaction().assert(closing.clone()).commit().publish().perform(&session).await?;
    branch.refresh(&session).await?;
    let applied = dialog_notation::apply(&branch, &checked, &session).await?;
    say("closing asserted again", &applied);
    Ok(())
}

/// M1: a list or record pattern with variables, sent where the field
/// holds none of it.
#[dialog_common::test]
async fn rvg_m1_patterns() -> Result<()> {
    for (label, send, binds) in [
        ("list-pattern ->text", "(:app/say! {:t ?n})", "(?n = [:b ?t])"),
        ("list-pattern-left ->text", "(:app/say! {:t ?n})", "([:b ?t] = ?n)"),
        ("record-pattern ->text", "(:app/say! {:t ?n})", "(?n = {:a ?t})"),
        ("set-pattern ->natural", "(:app/n! {:n ?n})", "(?n = #{?t})"),
        ("list-pattern ->any", "(:app/a! {:v ?n})", "(?n = [:b ?t])"),
    ] {
        e2e(label, send, binds).await?;
    }
    Ok(())
}

/// What a direct write of a number of another kind stores: the baseline
/// for the send cases.
#[dialog_common::test]
async fn rvg_direct_number_writes() -> Result<()> {
    for (label, write) in [
        ("-3 into natural", "(assert (x:1 :board/num* -3))"),
        ("2.5 into natural", "(assert (x:1 :board/num* 2.5))"),
        ("2.5 into integer", "(assert (x:1 :board/int 2.5))"),
        ("300 into natural8", "(claim (:board/n8 natural8) :demo.board/n8) (assert (x:1 :board/n8 300))"),
        ("4 into float", "(assert (x:1 :board/flt 4))"),
        ("command -3 into natural", "(:app/n! {:n -3})"),
        ("command 2.5 into integer", "(:app/i! {:n 2.5})"),
    ] {
        let mut nb = Notebook::open().await?;
        nb.submit(PAGE).await?;
        say(&mut nb, &format!("direct {label}"), write).await;
        say(&mut nb, &format!("direct {label} num"), "(select (x:1 :board/num* ?v))").await;
        say(&mut nb, &format!("direct {label} int"), "(select (x:1 :board/int ?v))").await;
        say(&mut nb, &format!("direct {label} flt"), "(select (x:1 :board/flt ?v))").await;
        say(&mut nb, &format!("direct {label} got"), "(select (got:1 :got/v* ?v))").await;
    }
    let mut nb = Notebook::open().await?;
    say(&mut nb, "nums", "(claim (:n/num any) :demo.n/num) (assert (n:1 :n/num 1)) (assert (n:2 :n/num 1.0))").await;
    say(&mut nb, "nums read", "(select (?x :n/num ?v))").await;
    say(&mut nb, "nums from", "(select (?x :n/num ?v) ({:v ?v} entity/from ?e))").await;
    Ok(())
}

/// Item 3: errors that quote a list written left of `=`, after the
/// rewrite; and the forms the new self-held check does not cover.
#[dialog_common::test]
async fn rvg_rewrite_quotes() -> Result<()> {
    for (label, body) in [
        ("two-lists", "(select (?p :app/title ?t) ([:h1 ?t] = ?h) ([:h2 ?t] = ?h))"),
        ("two-lists-right", "(select (?p :app/title ?t) (?h = [:h1 ?t]) (?h = [:h2 ?t]))"),
        ("unbound-in-left", "(select (?p :app/title ?t) ([:h1 ?z] = ?h))"),
        ("unbound-in-right", "(select (?p :app/title ?t) (?h = [:h1 ?z]))"),
        ("spread-left", "(view/html (?p :app/page ?h) (?p :app/title ?t) ([:ul (... ?t)] = ?h))"),
        ("spread-right", "(view/html (?p :app/page ?h) (?p :app/title ?t) (?h = [:ul (... ?t)]))"),
        ("concept-left-const", "(concept (?p :app/c {:v ?h}) (?p :app/title ?t) ([:h1 ?t] = ?h) (?h = 5))"),
        ("retract-premised", "(retract (?p :app/cached ?h) (?p :app/title ?t) (?h = [1 ?t]) (?h = ?t))"),
        ("assert-premised-circular", "(assert (?p :app/cached ?h) (?p :app/title ?t) (?h = [1 ?x]) (?x = [2 ?h]))"),
        ("map-in-view", "(view/html (?p :app/page ?h) (?p :app/title ?t) (?h = [:div ?m]) (?m = {:a ?h}))"),
    ] {
        let text = format!("{M2BASE}\n{body}");
        println!("PROBE rq check {label}: {:?}", messages(&text));
        let mut nb = Notebook::open().await?;
        say(&mut nb, &format!("rq {label} apply"), &text).await;
        say(&mut nb, &format!("rq {label} cached"), "(select (?p :app/cached ?v))").await;
    }
    // Optional member in a wrapped view: the element left out, the row kept?
    let mut nb = Notebook::open().await?;
    say(&mut nb, "optw setup", r#"(claim (:o/title text) :demo.o/title)
(claim (:o/due text) :demo.o/due)
(claim (:o/card {:title text :due (option text)}) :demo.o/card)
(concept (?o :o/card {:title ?t :due (option ?d)}) (?o :o/title ?t) (?o :o/due (option ?d)))
(claim (:o/page {:html any}) :demo.o/page)
(view/html (?o :o/page [:div [:h1 ?t] [:p ?d]]) (?o :o/card {:title ?t :due (option ?d)}))
(assert (o:1 :o/title "a")) (assert (o:1 :o/due "mon")) (assert (o:2 :o/title "b"))"#).await;
    say(&mut nb, "optw read", "(select (?o :o/page {:html ?h}))").await;
    Ok(())
}
