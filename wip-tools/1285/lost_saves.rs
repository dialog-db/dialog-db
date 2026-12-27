//! Prints what the programs of #1382, #2067, #1357 and #1579 answer.
#![allow(deprecated)]
#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::apply::Writer;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, answer, stage};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_repository::{Branch, LayerDeclaration, LayerType, Stack};

struct Space<E> { env: E, branch: Branch, stack: Stack, analyzer: Analyzer }

impl<E: Writer> Space<E> {
    async fn submit(&mut self, text: &str) -> Result<()> {
        let checked = check(&self.analyzer, text);
        if let Some(refused) = checked.refusals().next() { anyhow::bail!("{text}: {}", refused.message); }
        let (staged, _) = stage(self.stack.transaction(), &self.analyzer, &checked, &self.env).await?;
        staged.commit().publish().perform(&self.env).await?;
        self.analyzer.applied(&checked);
        self.branch.refresh(&self.env).await?;
        Ok(())
    }
    async fn rows(&self, select: &str) -> Result<String> {
        let checked = check(&self.analyzer, select);
        if let Some(refused) = checked.refusals().next() { anyhow::bail!("{select}: {}", refused.message); }
        let mut rows = Vec::new();
        for form in answer(&self.stack, &checked, &self.env).await.forms {
            rows.extend(form.answered?.iter().map(ToString::to_string));
        }
        rows.sort();
        Ok(rows.join(" "))
    }
    async fn declare(&self, names: &[&str]) -> Result<()> {
        let mut transaction = self.stack.transaction();
        for name in names { transaction = transaction.assert(LayerDeclaration::new(name.parse()?, LayerType::Branch)); }
        transaction.commit().publish().perform(&self.env).await?;
        Ok(())
    }
}

async fn open(fs: bool) -> Result<Space<impl Writer>> {
    assert!(!fs);
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let stack = branch.stack().perform(&env).await?;
    Ok(Space { env, branch, stack, analyzer: Analyzer::new()? })
}

async fn run(name: &str, layers: &[&str], steps: &[&str], reads: &[&str]) {
    let run = async {
        let mut space = open(false).await?;
        if !layers.is_empty() { space.declare(layers).await?; }
        for (at, step) in steps.iter().enumerate() {
            space.submit(step).await?;
            if at + 2 >= steps.len() {
                for read in reads { println!("ZF {name} | after {step} | {read} => {}", space.rows(read).await?); }
            }
        }
        anyhow::Ok(())
    };
    if let Err(error) = Box::pin(run).await { println!("ZF {name} | ERROR {error}"); }
}

#[dialog_common::test]
async fn zz_four() -> Result<()> {
    let n = "memory:notes";
    // #1382
    for (name, layer) in [("1382 notes", n), ("1382 primary", ":memory")] {
        for (rule, head) in [("rule names layer", layer), ("rule in primary", ":memory"), ("rule for each layer", "?l")] {
            let claims = "(claim (:d/tag text) :app.d/tag) (claim (:d/label text) :app.d/label)";
            let of = if head == "?l" { "?l" } else { layer };
            let deduce = format!("{claims} (deduce (?x :d/tag ?t :in {head}) (?x :d/label ?t :in {of}))");
            let tag = format!("(assert (d:1 :d/tag \"u\" :in {layer}))");
            let label = format!("(assert (d:1 :d/label \"v\" :in {layer}))");
            let read = format!("(select (d:1 :d/tag ?t :in {layer}))");
            run(&format!("{name}, {rule}, attribute"), &[n], &[&deduce, &tag, &label, &tag], &[&read, "(select (d:1 :d/tag ?t))", "(select (d:1 :d/tag ?t :in _))"]).await;
        }
        for (what, rule) in [("entry, rule on the name", "(deduce (?x :d/ts {\"a\" ?t} :in L) (?x :d/label ?t :in L))"),
                             ("entry, rule on the collection", "(deduce (?x :d/ts {?k ?t} :in L) (?x :d/label ?t :in L) (?x :d/key ?k :in L))")] {
            let deduce = format!("(claim (:d/ts {{text text}}) :app.d.ts) (claim (:d/label text) :app.d/label) (claim (:d/key text) :app.d/key) {}", rule.replace(" L)", &format!(" {layer})")));
            let tag = format!("(assert (d:1 :d/ts {{\"a\" \"u\"}} :in {layer}))");
            let label = format!("(assert (d:1 :d/label \"v\" :in {layer})) (assert (d:1 :d/key \"a\" :in {layer}))");
            let read = format!("(select (d:1 :d/ts {{\"a\" ?t}} :in {layer}))");
            run(&format!("{name}, {what}"), &[n], &[&deduce, &tag, &label, &tag], &[&read]).await;
        }
        // An effect's write into the layer.
        let defs = format!("(claim (:d/tag text) :app.d/tag) (claim (:d/label text) :app.d/label) (claim (:d/go natural) :app.d/go)
            (deduce (?x :d/tag ?t :in {layer}) (?x :d/label ?t :in {layer}))
            (effect (?x :d/go _) :name :app/e (assert (?x :d/tag \"u\" :in {layer})))");
        let label = format!("(assert (d:1 :d/label \"v\" :in {layer}))");
        run(&format!("{name}, by an effect"), &[n], &[&defs, "(assert (d:1 :d/go 1))", &label, "(assert (d:1 :d/go 2))"], &[&format!("(select (d:1 :d/tag ?t :in {layer}))")]).await;
    }
    // #2067, one replica.
    let claims = "(claim (:j/a natural) :app.j/a) (claim (:j/c natural) :app.j/c) (deduce (?x :j/a ?v) (?x :j/c ?v))";
    let one = ["(assert (n:0 :j/a 0))", "(assert (n:0 :j/c 1))", "(assert (n:0 :j/a 1))", "(assert (n:0 :j/c 0))", "(assert (n:0 :j/a 1))"];
    let mut steps = vec![claims]; steps.extend(one);
    run("2067 one replica", &[], &steps, &["(select (n:0 :j/a ?v))", "(select (n:0 :j/c ?v))"]).await;
    steps.push("(assert (n:0 :j/a 1))");
    run("2067 one replica, once more", &[], &steps, &["(select (n:0 :j/a ?v))"]).await;
    // The stored pair as a merge leaves it, written as many.
    let many = "(claim (:j/a natural) :app.j/a) (claim (:j/all* natural) :app.j/a) (claim (:j/c natural) :app.j/c) (deduce (?x :j/a ?v) (?x :j/c ?v))";
    run("2067 two claims", &[], &[many, "(assert (n:0 :j/all* 0))", "(assert (n:0 :j/all* 1))", "(assert (n:0 :j/c 0))", "(assert (n:0 :j/a 1))"], &["(select (n:0 :j/a ?v))"]).await;
    run("2067 two claims, by an effect", &[], &[&format!("{many} (claim (:j/go natural) :app.j/go) (effect (?x :j/go _) :name :app/e (assert (?x :j/a 1)))"), "(assert (n:0 :j/all* 0))", "(assert (n:0 :j/all* 1))", "(assert (n:0 :j/c 0))", "(assert (n:0 :j/go 1))"], &["(select (n:0 :j/a ?v))"]).await;
    // #1357: what the effect saw, staged, against what the landed read says.
    let effect = "(claim (:s/a text) :app.s/a) (claim (:o/out* text) :app.o/out) (effect (?x :s/a ?k :in _) :name :app/e (assert (?x :o/out* ?k)))";
    for (name, first, second) in [("w primary then u notes", ("w", ":memory"), ("u", n)), ("u primary then w notes", ("u", ":memory"), ("w", n)), ("w notes then u primary", ("w", n), ("u", ":memory"))] {
        let write = |(is, at): (&str, &str)| format!("(assert (x:1 :s/a \"{is}\" :in {at}))");
        run(&format!("1357 {name}"), &[n], &[effect, &write(first), &write(second)], &["(select (x:1 :s/a ?k :in _))", "(select (x:1 :o/out* ?k))"]).await;
    }
    // #1579
    for (name, rule) in [("no rule", ""), ("an idle rule", "(deduce (?x :s/a ?v) (?x :s/idle ?v))")] {
        let defs = format!("(claim (:s/a natural) :app.s/a) (claim (:s/idle natural) :app.s/idle) {rule}");
        let at = |is: u8| format!("(assert (x:1 :s/a {is} :in {n}))");
        run(&format!("1579 {name}"), &[n], &[&defs, "(assert (x:1 :s/a 1))", &at(7), &at(8), &at(9), "(assert (x:1 :s/a 1))"], &["(select (x:1 :s/a ?v :in _))", "(select (x:1 :s/a ?v))"]).await;
    }
    Ok(())
}
