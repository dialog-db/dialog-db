use dialog_notation::*;
use std::time::Instant;
fn time(what: &str, n: usize, text: &str) {
    for whole in [true, false] {
        let mut a = Analyzer::new().unwrap().with_policies(dialog_html::policies()); let at = Instant::now();
        let c = if whole { check(&mut a, text) } else { check_forms(&mut a, text) };
        println!("CHAIN {what} {n} {}: {:?} refused {} first {:?} last {:?}", if whole { "whole" } else { "forms" }, at.elapsed(), c.refusals().count(), c.refusals().next().map(|d| d.message.chars().take(70).collect::<String>()), c.refusals().last().map(|d| d.message.chars().take(70).collect::<String>()));
    }
}
// n concepts, each reading the one before; the first refused by the analyzer, by the compiler, or not.
fn chain(n: usize, first: &str) -> String { let mut t = format!("(claim (:c/base text) :xyz.c/base) {first}"); for i in 1..n { t += &format!(" (concept (?x :c/n{i} ?v) (?x :c/n{} ?v))", i - 1); } t }
#[test]
fn zz_chain2() {
    for n in [100, 400, 1000] {
        time("none refused", n, &chain(n, "(concept (?x :c/n0 ?v) (?x :c/base ?v))"));
        time("first refused, analyzer", n, &chain(n, "(concept (?x :c/n0 ?v) (?x :c/nowhere ?v))"));
        time("first refused, compiler", n, &chain(n, "(concept (?x :c/n0 ?z) (?x :c/base ?v))"));
    }
}
