#![allow(deprecated)]
use anyhow::Result;
use dialog_notation::syntax_rules::{Eval, Rules};
use dialog_notation::{Syntax, read};
use dialog_peer::helpers::test_session_with_peer;
const WAYS: [Eval; 2] = [Eval::Inverted, Eval::Engine];
const OVERDUE: &str = r#"(deduce (?f :syntax/expansion* `(?t :todo/overdue true)) :name :app/overdue
  (?f :syntax/form `(app/overdue ?t)))"#;
fn tree(t: &str) -> Result<Syntax> {
    Ok(Syntax::try_from(&read(t)?[0])?)
}
async fn run(label: &str, text: &str, forms: &[&str]) -> Result<()> {
    for eval in WAYS {
        let (op, _p) = test_session_with_peer().await;
        let rules = match Rules::read_by(text, eval) {
            Ok(r) => r,
            Err(e) => {
                println!("## {label} {eval:?}: READ REFUSED {e:?}");
                continue;
            }
        };
        let forms: Vec<Syntax> = forms.iter().map(|f| tree(f)).collect::<Result<_>>()?;
        match rules.expand_with_origin(&forms, &op).await {
            Err(e) => println!("## {label} {eval:?}: ROUND FAILED {e}"),
            Ok((ex, rows)) => {
                for (f, e) in forms.iter().zip(&ex) {
                    match e {
                        Ok(e) => println!(
                            "## {label} {eval:?}: {f} => {:?} warnings {:?}",
                            e.forms.iter().map(|f| f.to_string()).collect::<Vec<_>>(),
                            e.warnings
                        ),
                        Err(e) => println!("## {label} {eval:?}: {f} => ERR {e}"),
                    }
                }
                println!("   rows {}", rows.len());
            }
        }
    }
    Ok(())
}
#[tokio::test]
async fn probe() -> Result<()> {
    let o = OVERDUE;
    let form = ["(app/overdue todo:1)"];
    let warn = |p: &str| {
        format!("(deduce (?f :syntax/warning* \"W\") (?f :syntax/form `(app/overdue ?t)) {p})")
    };
    run(
        "direct",
        &format!(
            "{o}\n{}",
            warn("(?f :syntax/origin* {:concluded ?m :rule ?r})")
        ),
        &form,
    )
    .await?;
    run(
        "alias-read",
        &format!(
            "(claim (:app/o* any) :dialog.syntax/origin)\n{o}\n{}",
            warn("(?f :app/o* ?m)")
        ),
        &form,
    )
    .await?;
    run(
        "alias-unless",
        &format!(
            "(claim (:app/o* any) :dialog.syntax/origin)\n{o}\n{}",
            warn("(unless (?f :app/o* _))")
        ),
        &form,
    )
    .await?;
    run("alias+direct-unless", &format!("(claim (:app/o* any) :dialog.syntax/origin)\n{o}\n{}\n(deduce (?f :syntax/warning* \"D\") (?f :syntax/form `(app/overdue ?t)) (?f :syntax/origin* _))", warn("(unless (?f :app/o* _))")), &form).await?;
    let two = "(claim (:app/a* entity) :demo.app/x)\n(claim (:app/b* entity) :demo.app/x)\n(deduce (?f :app/a* ?r) (?f :syntax/origin* {:concluded ?m :rule ?r}))";
    run(
        "two-names-same",
        &format!("{two}\n{o}\n{}", warn("(?f :app/a* ?r)")),
        &form,
    )
    .await?;
    run(
        "two-names-other",
        &format!("{two}\n{o}\n{}", warn("(?f :app/b* ?r)")),
        &form,
    )
    .await?;
    run(
        "two-names-other-unless",
        &format!("{two}\n{o}\n{}", warn("(unless (?f :app/b* _))")),
        &form,
    )
    .await?;
    run(
        "unstarred",
        &format!("{o}\n{}", warn("(?f :syntax/origin ?r)")),
        &form,
    )
    .await?;
    run(
        "var-relation",
        &format!("{o}\n{}", warn("(?f ?r ?v)")),
        &form,
    )
    .await?;
    run(
        "in-layer",
        &format!("{o}\n{}", warn("(?f :syntax/origin* ?v :in ?l)")),
        &form,
    )
    .await?;
    run("fold", &format!("(claim (:app/n* natural) :demo.app/n)\n{o}\n(deduce (?f :app/n* (count ?r)) (?f :syntax/origin* ?r))\n{}", warn("(?f :app/n* 1)")), &form).await?;
    run("other-form", &format!("{o}\n(deduce (?f :syntax/warning* \"W\") (?f :syntax/form `(app/plain ?t)) (?g :syntax/form `(app/overdue ?u)) (?g :syntax/origin* _))"), &["(app/plain 1)","(app/overdue todo:1)"]).await?;
    run("other-form-nested", &format!("{o}\n(deduce (?f :syntax/warning* \"W\") (?f :syntax/form `(app/plain ?t)) (?g :syntax/origin* _))"), &["(app/plain 1)","(app/overdue todo:1)"]).await?;
    run("later-expands-vs", &format!("{o}\n(deduce (?f :syntax/expansion* `(app/other 1)) (?f :syntax/form `(app/overdue ?t)) (?f :syntax/origin* _))"), &form).await?;
    run(
        "by-rule-const",
        &format!(
            "{o}\n{}",
            warn("(?f :syntax/origin* {:concluded `(todo:1 :todo/overdue true) :rule ?r})")
        ),
        &form,
    )
    .await?;
    run(
        "alias-expansion-default",
        &format!(
            "(claim (:app/e* any) :dialog.syntax/expansion)\n{o}\n{}",
            warn("(unless (?f :app/e* _))")
        ),
        &form,
    )
    .await?;
    run(
        "direct-expansion-default",
        &format!("{o}\n{}", warn("(unless (?f :syntax/expansion* _))")),
        &form,
    )
    .await?;
    let x = |head: &str, pat: &str| {
        format!("(deduce (?f :syntax/expansion* `{head}) (?f :syntax/form `{pat}))\n")
    };
    run(
        "one-fine",
        &x("(assert (?t :app/x 1))", "(app/overdue ?t)"),
        &form,
    )
    .await?;
    run(
        "second-dead-end",
        &format!(
            "{}{}{}",
            x("(assert (?t :app/x 1))", "(app/overdue ?t)"),
            x("(app/part ?t 1)", "(app/overdue ?t)"),
            x("(assert (?t :app/y 1))", "(app/part ?t 2)")
        ),
        &form,
    )
    .await?;
    run(
        "second-cycle",
        &format!(
            "{}{}{}",
            x("(assert (?t :app/x 1))", "(app/overdue ?t)"),
            x("(app/part ?t)", "(app/overdue ?t)"),
            x("(app/overdue ?t)", "(app/part ?t)")
        ),
        &form,
    )
    .await?;
    let nested = "(deduce {:when #{(app/overdue ?x)} :assert #{(?x :app/z true)}})";
    run(
        "nested-one",
        &x("(?t :app/x 1)", "(app/overdue ?t)"),
        &[nested],
    )
    .await?;
    run(
        "nested-two",
        &format!(
            "{}{}",
            x("(?t :app/x 1)", "(app/overdue ?t)"),
            x("(?t :app/y 1)", "(app/overdue ?t)")
        ),
        &[nested],
    )
    .await?;
    run(
        "two-chains-one-form",
        &format!(
            "{}{}{}(deduce (?f :syntax/warning* \"G\") (?f :syntax/form `(app/g ?t)))",
            x("(app/p ?t)", "(app/overdue ?t)"),
            x("(app/q ?t)", "(app/overdue ?t)"),
            x("(app/g ?t)", "(app/p ?t)")
                + &x("(app/g ?t)", "(app/q ?t)")
                + &x("(assert (?t :app/x 1))", "(app/g ?t)")
        ),
        &form,
    )
    .await?;
    run(
        "order-one",
        &format!(
            "{}{}",
            x("(assert (?t :app/b ?n))", "(app/overdue ?t)"),
            x("(assert (?t :app/a ?n))", "(app/overdue ?t)")
        ),
        &form,
    )
    .await?;
    run("text-const", &format!("{o}\n(deduce (?f :syntax/error* \"syntax-rule/ is mine\") (?f :syntax/form `(app/no ?t)))"), &form).await?;
    Ok(())
}
#[test]
fn told() {
    let mut show = |l: &str, t: &str| {
        for eval in WAYS {
            match Rules::read_by(t, eval) {
                Ok(r) => println!(
                    "@@ {l} {eval:?} {:?}",
                    r.told()
                        .iter()
                        .map(|e| e.to_string()[..12].to_string())
                        .collect::<Vec<_>>()
                ),
                Err(e) => println!(
                    "@@ {l} {eval:?} REFUSED {}",
                    e.to_string().chars().take(160).collect::<String>()
                ),
            }
        }
    };
    let p = |pat: &str, tail: &str| {
        format!(
            "(deduce (?f :syntax/expansion* `(app/parted ?t [... ?x])) (?f :syntax/form `(app/part {pat})){tail})"
        )
    };
    show(
        "set order 1",
        &p("#{(assert {:the ?t}) ... (assert ?x)}", ""),
    );
    show(
        "set order 2",
        &p("#{... (assert ?x) (assert {:the ?t})}", ""),
    );
    show(
        "map order 1",
        &p("#{(assert {:the ?t :of 1}) ... (assert ?x)}", ""),
    );
    show(
        "map order 2",
        &p("#{(assert {:of 1 :the ?t}) ... (assert ?x)}", ""),
    );
    // constraint written either way, engine-sayable vs not
    let chain = |ord: &[usize]| {
        ord.iter()
            .map(|i| format!(" (?a{} :app/next* ?a{})", i, (i + 1) % 9))
            .collect::<String>()
    };
    let c = "(claim (:app/next* any) :demo.app/next)\n";
    show(
        "chain7 a",
        &format!(
            "{c}{}",
            p(
                "#{(assert {:the ?t}) ... (assert ?x)}",
                &chain(&[0, 1, 2, 3, 4, 5, 6])
            )
        ),
    );
    show(
        "chain7 b",
        &format!(
            "{c}{}",
            p(
                "#{(assert {:the ?t}) ... (assert ?x)}",
                &chain(&[6, 1, 2, 3, 4, 5, 0])
            )
        ),
    );
    show(
        "chain6 a",
        &format!(
            "{c}{}",
            p(
                "#{(assert {:the ?t}) ... (assert ?x)}",
                &chain(&[0, 1, 2, 3, 4, 5])
            )
        ),
    );
    show(
        "chain6 b",
        &format!(
            "{c}{}",
            p(
                "#{(assert {:the ?t}) ... (assert ?x)}",
                &chain(&[5, 1, 2, 3, 4, 0])
            )
        ),
    );
    // same labels, other attributes
    let m = |a: &str, pat: &str| {
        format!(
            "(claim (:app/m* any) :demo.app/{a})\n{}",
            p(pat, " (?t :app/m* ?z)")
        )
    };
    show(
        "claim one, not sayable",
        &m("one", "#{(assert {:the ?t}) ... (assert ?x)}"),
    );
    show(
        "claim two, not sayable",
        &m("two", "#{(assert {:the ?t}) ... (assert ?x)}"),
    );
    let s = |a: &str| {
        format!(
            "(claim (:app/m* any) :demo.app/{a})\n(deduce (?f :syntax/expansion* `(app/z ?z)) (?f :syntax/form `(app/q ?t)) (?t :app/m* ?z))"
        )
    };
    show("claim one, sayable", &s("one"));
    show("claim two, sayable", &s("two"));
    // does a rule's entity depend on the rules beside it?
    let r = "(claim (:app/m* any) :demo.app/m)\n(deduce (?f :syntax/expansion* `(app/z ?z)) (?f :syntax/form `(app/q ?t)) (?f :app/m* ?z))";
    show("alone", r);
    show(
        "beside concluder",
        &format!("{r}\n(deduce (?f :app/m* 1) (?f :syntax/form `(app/q ?t)))"),
    );
    show(
        "beside folding concluder",
        &format!("{r}\n(deduce (?f :app/m* (count ?t)) (?f :syntax/form `(app/q ?t)))"),
    );
}

#[tokio::test]
async fn growth() -> Result<()> {
    // k steps that give two each, then one rule that doubles the form alone.
    let x = |head: &str, pat: &str| {
        format!("(deduce (?f :syntax/expansion* `{head}) (?f :syntax/form `{pat}))\n")
    };
    let grow = 9usize;
    for k in [0usize, 2, 4, 6] {
        let mut t = String::new();
        for i in 0..k {
            t += &x(
                &format!("(app/s{} [0 ?a])", i + 1),
                &format!("(app/s{i} ?a)"),
            );
            t += &x(
                &format!("(app/s{} [1 ?a])", i + 1),
                &format!("(app/s{i} ?a)"),
            );
        }
        t += &x("(app/g0 ?a)", &format!("(app/s{k} ?a)"));
        for i in 0..grow {
            t += &x(
                &format!("(app/g{} [?a ?a])", i + 1),
                &format!("(app/g{i} ?a)"),
            );
        }
        t += &x("(assert (app:x :app/v ?a))", &format!("(app/g{grow} ?a)"));
        let (op, _p) = test_session_with_peer().await;
        let rules = Rules::read_by(&t, Eval::Inverted)?;
        let at = std::time::Instant::now();
        let ex = rules.expand(&[tree("(app/s0 1)")?], &op).await?;
        match &ex[0] {
            Ok(e) => println!(
                "%% k={k} {} forms, {} chars, {:?}",
                e.forms.len(),
                e.forms.iter().map(|f| f.to_string().len()).sum::<usize>(),
                at.elapsed()
            ),
            Err(e) => println!(
                "%% k={k} REFUSED {} {:?}",
                e.to_string().chars().take(300).collect::<String>(),
                at.elapsed()
            ),
        }
    }
    Ok(())
}
#[test]
fn cost_of_told() -> Result<()> {
    let mut t = String::new();
    for i in 0..60 {
        t += &format!(
            "(deduce (?f :syntax/expansion* `(assert (?t :app/x{i} ?u))) (?f :syntax/form `(app/w{i} ?t {{:a ?u ... ?r}})))\n"
        );
    }
    for _ in 0..2 {
        for eval in WAYS {
            let a = std::time::Instant::now();
            let r = Rules::read_by(&t, eval)?;
            let b = a.elapsed();
            let c = std::time::Instant::now();
            let n = r.told().len();
            println!("$$ {eval:?} read {b:?} told {:?} ({n})", c.elapsed());
        }
    }
    Ok(())
}
#[tokio::test]
async fn second() -> Result<()> {
    let o = OVERDUE;
    let form = ["(app/overdue todo:1)"];
    let c = "(claim (:app/n* any) :demo.app/n)\n(claim (:app/k* any) :demo.app/k)\n";
    let see =
        "(deduce (?f :syntax/warning* \"W\") (?f :syntax/form `(app/overdue ?t)) (?f :app/n* ?n))";
    run("fold-control", &format!("{c}{o}\n(deduce (?f :app/k* 1) (?f :syntax/form `(app/overdue ?t)))\n(deduce (?f :app/n* (count ?r)) (?f :app/k* ?r))\n{see}"), &form).await?;
    run(
        "fold-origin",
        &format!("{c}{o}\n(deduce (?f :app/n* (count ?r)) (?f :syntax/origin* ?r))\n{see}"),
        &form,
    )
    .await?;
    run("fold-origin-with-form", &format!("{c}{o}\n(deduce (?f :app/n* (count ?r)) (?f :syntax/form `(app/overdue ?t)) (?f :syntax/origin* ?r))\n{see}"), &form).await?;
    run(
        "fold-expansion",
        &format!("{c}{o}\n(deduce (?f :app/n* (count ?r)) (?f :syntax/expansion* ?r))\n{see}"),
        &form,
    )
    .await?;
    run(
        "nofold-origin",
        &format!("{c}{o}\n(deduce (?f :app/n* ?r) (?f :syntax/origin* ?r))\n{see}"),
        &form,
    )
    .await?;
    let s = |p: &str| {
        format!("(deduce (?f :syntax/expansion* `(app/z ?t)) (?f :syntax/form `(app/q {p})))")
    };
    for eval in WAYS {
        for p in [
            "#{(assert ?t) (retract _) ... _}",
            "#{(assert {:the ?t}) ... ?r}",
            "#{(a 1) (b 2) ... ?t}",
            "#{(b 2) (a 1) ... ?t}",
        ] {
            println!(
                "@@ set sayable {p} {eval:?} {:?}",
                Rules::read_by(&s(p), eval)
                    .map(|r| r.told()[0].to_string()[..12].to_string())
                    .map_err(|e| e.to_string().chars().take(200).collect::<String>())
            );
        }
    }
    let x = |head: &str, pat: &str| {
        format!("(deduce (?f :syntax/expansion* `{head}) (?f :syntax/form `{pat}))\n")
    };
    for (k, grow) in [(0usize, 6usize), (6, 0), (6, 6), (7, 6)] {
        let mut t = String::new();
        for i in 0..k {
            for b in 0..2 {
                t += &x(
                    &format!("(app/s{} [{b} ?a])", i + 1),
                    &format!("(app/s{i} ?a)"),
                );
            }
        }
        t += &x("(app/g0 ?a)", &format!("(app/s{k} ?a)"));
        for i in 0..grow {
            t += &x(
                &format!("(app/g{} [?a ?a])", i + 1),
                &format!("(app/g{i} ?a)"),
            );
        }
        t += &x("(assert (app:x :app/v ?a))", &format!("(app/g{grow} ?a)"));
        let (op, _p) = test_session_with_peer().await;
        let rules = Rules::read_by(&t, Eval::Inverted)?;
        let at = std::time::Instant::now();
        let ex = rules.expand(&[tree("(app/s0 1)")?], &op).await?;
        match &ex[0] {
            Ok(e) => println!(
                "%% k={k} grow={grow} {} forms, {} chars, {:?}",
                e.forms.len(),
                e.forms.iter().map(|f| f.to_string().len()).sum::<usize>(),
                at.elapsed()
            ),
            Err(e) => println!(
                "%% k={k} grow={grow} REFUSED {} {:?}",
                e.to_string().chars().take(130).collect::<String>(),
                at.elapsed()
            ),
        }
    }
    let mut t = String::new();
    for i in 0..60 {
        t += &format!(
            "(deduce (?f :syntax/expansion* `(assert (?t :app/x{i} ?u))) (?f :syntax/form `(app/w{i} ?t {{:a ?u ... ?r}})))\n"
        );
    }
    let (op, _p) = test_session_with_peer().await;
    let f = [tree("(app/w3 todo:1 {:a 2})")?];
    for _ in 0..3 {
        let a = std::time::Instant::now();
        let r = Rules::read(&t)?;
        r.expand(&f, &op).await?;
        let plain = a.elapsed();
        let a = std::time::Instant::now();
        let r = Rules::read(&t)?;
        r.expand_with_origin(&f, &op).await?;
        println!(
            "$$ read+expand {plain:?}, read+expand_with_origin {:?}",
            a.elapsed()
        );
    }
    Ok(())
}
#[tokio::test]
async fn third() -> Result<()> {
    let o = OVERDUE;
    let form = ["(app/overdue todo:1)"];
    let c = "(claim (:app/n* any) :demo.app/n)\n(claim (:app/k* any) :demo.app/k)\n(claim (:app/m* natural) :demo.app/m)\n";
    run("fold-of-form", &format!("{c}{o}\n(deduce (?f :app/m* (count ?t)) (?f :syntax/form `(app/overdue ?t)))\n(deduce (?f :syntax/warning* \"W\") (?f :syntax/form `(app/overdue ?t)) (?f :app/m* ?n))"), &form).await?;
    run("fold-of-k", &format!("{c}{o}\n(deduce (?f :app/k* 1) (?f :syntax/form `(app/overdue ?t)))\n(deduce (?f :app/m* (count ?r)) (?f :app/k* ?r))\n(deduce (?f :syntax/warning* \"W\") (?f :syntax/form `(app/overdue ?t)) (?f :app/m* ?n))"), &form).await?;
    run("fold-of-origin", &format!("{c}{o}\n(deduce (?f :app/m* (count ?r)) (?f :syntax/origin* ?r))\n(deduce (?f :syntax/warning* \"W\") (?f :syntax/form `(app/overdue ?t)) (?f :app/m* ?n))"), &form).await?;
    run("fold-direct-of-k", &format!("{c}{o}\n(deduce (?f :app/k* 1) (?f :syntax/form `(app/overdue ?t)))\n(deduce (?f :syntax/warning* (count ?r)) (?f :syntax/form `(app/overdue ?t)) (?f :app/k* ?r))"), &form).await?;
    run("fold-direct-of-origin", &format!("{c}{o}\n(deduce (?f :syntax/warning* (count ?r)) (?f :syntax/form `(app/overdue ?t)) (?f :syntax/origin* ?r))"), &form).await?;
    let mut t = String::new();
    for i in 0..60 {
        t += &format!(
            "(deduce (?f :syntax/expansion* `(assert (?t :app/x{i} ?u))) :name :app/r{i} (?f :syntax/form `(app/w{i} ?t {{:a ?u ... ?r}})))\n"
        );
    }
    let (op, _p) = test_session_with_peer().await;
    let f = [tree("(app/w3 todo:1 {:a 2})")?];
    for _ in 0..5 {
        let a = std::time::Instant::now();
        let r = Rules::read(&t)?;
        r.expand(&f, &op).await?;
        let plain = a.elapsed();
        let a = std::time::Instant::now();
        let r = Rules::read(&t)?;
        r.expand_with_origin(&f, &op).await?;
        println!(
            "$$ named: read+expand {plain:?}, read+expand_with_origin {:?}",
            a.elapsed()
        );
    }
    Ok(())
}
#[tokio::test]
async fn fourth() -> Result<()> {
    let o = OVERDUE;
    let form = ["(app/overdue todo:1)"];
    let c = "(claim (:app/k* any) :demo.app/k)\n(claim (:app/m* natural) :demo.app/m)\n";
    let see =
        "(deduce (?f :syntax/warning* \"W\") (?f :syntax/form `(app/overdue ?t)) (?f :app/m* ?n))";
    run("fold2-of-k", &format!("{c}{o}\n(deduce (?f :app/k* 1) (?f :syntax/form `(app/overdue ?t)))\n(deduce (?f :app/m* ?n) (?f :app/k* (count ?n)))\n{see}"), &form).await?;
    run(
        "fold2-of-origin",
        &format!("{c}{o}\n(deduce (?f :app/m* ?n) (?f :syntax/origin* (count ?n)))\n{see}"),
        &form,
    )
    .await?;
    run(
        "fold2-of-expansion",
        &format!("{c}{o}\n(deduce (?f :app/m* ?n) (?f :syntax/expansion* (count ?n)))\n{see}"),
        &form,
    )
    .await?;
    for eval in WAYS {
        for p in [
            "#{(assert ?t) (retract _) ... _}",
            "#{(retract _) (assert ?t) ... _}",
        ] {
            println!("@@ set {p} {eval:?} {:?}", Rules::read_by(&format!("(deduce (?f :syntax/expansion* `(app/z ?t)) (?f :syntax/form `(app/q {p})))"), eval).map(|r| r.told()[0].to_string()[..12].to_string()).map_err(|e| e.to_string().chars().take(200).collect::<String>()));
        }
    }
    Ok(())
}
#[tokio::test]
async fn fifth() -> Result<()> {
    for (l, star, src) in [
        ("unstarred", "", ":app/k*"),
        ("starred", "*", ":app/k*"),
        ("unstarred-origin", "", ":syntax/origin*"),
        ("unstarred-expansion", "", ":syntax/expansion*"),
    ] {
        run(l, &format!("(claim (:app/k* any) :demo.app/k)\n(claim (:app/m{star} natural) :demo.app/m)\n{OVERDUE}\n(deduce (?f :app/k* ?t) (?f :syntax/form `(app/overdue ?t)))\n(deduce (?f :app/m{star} ?n) (?f :syntax/form `(app/overdue ?t)) (?f {src} (count ?n)))\n(deduce (?f :syntax/warning* \"W\") (?f :syntax/form `(app/overdue ?t)) (?f :app/m{star} ?n))"), &["(app/overdue todo:1)"]).await?;
    }
    Ok(())
}
#[tokio::test]
async fn joint() -> Result<()> {
    let c = "(claim (:app/a* any) :demo.app/a)\n(claim (:app/b* any) :demo.app/b)\n";
    let form = ["(app/overdue todo:1)", "(app/other todo:2)"];
    let other = "(deduce (?f :syntax/expansion* `(?t :app/x 1)) :name :app/other (?f :syntax/form `(app/other ?t)))\n";
    let r1 = "(deduce (?f :app/a* 1) (?f :syntax/form `(app/overdue ?t)) (unless (?f :app/b* _)))\n(deduce (?f :syntax/warning* \"A\") (?f :app/a* _))\n";
    let r2 =
        "(deduce (?f :app/b* 1) (?f :syntax/form `(app/overdue ?t)) (unless (?f :app/a* _)))\n";
    let o = format!("{OVERDUE}\n{other}");
    run("cycle: mine alone", &format!("{c}{o}{r1}"), &form).await?;
    run("cycle: theirs alone", &format!("{c}{o}{r2}"), &form).await?;
    run("cycle: both", &format!("{c}{o}{r1}{r2}"), &form).await?;
    let g1 = "(deduce (?f :app/a* 1) (?f :syntax/form `(app/overdue ?t)))\n";
    let g2 = "(deduce (?f :syntax/warning* \"none\") (?f :syntax/form `(app/overdue ?t)) (unless (?f :app/a* _)))\n";
    let g3 =
        "(deduce (?f :app/a* ?n) (?f :syntax/form `(app/overdue ?t)) (?f :app/b* (count ?n)))\n";
    run("fold: mine alone", &format!("{c}{o}{g1}{g2}"), &form).await?;
    run("fold: theirs alone", &format!("{c}{o}{g3}"), &form).await?;
    run("fold: both", &format!("{c}{o}{g1}{g2}{g3}"), &form).await?;
    run(
        "audit rule without an operator",
        &format!("{o}(deduce (?f :syntax/warning* \"seen\") (?f :syntax/expansion* _))"),
        &form,
    )
    .await?;
    Ok(())
}
#[test]
fn sixth() {
    let c = "(claim (:app/p* any) :demo.app/p)\n(claim (:app/q* any) :demo.app/q)\n";
    for (label, two) in [("each read twice", true), ("each read once", false)] {
        for n in [6usize, 16, 32, 64, 96] {
            let body: String = (0..n)
                .map(|i| {
                    format!(" (?t :app/p* ?v{i})")
                        + &if two {
                            format!(" (?t :app/q* ?v{i})")
                        } else {
                            String::new()
                        }
                })
                .collect();
            let t = format!(
                "{c}(deduce (?f :syntax/expansion* `(app/z ?t)) :name :app/r (?f :syntax/form `(app/w ?t)){body})"
            );
            let a = std::time::Instant::now();
            let r = Rules::read_by(&t, Eval::Inverted);
            println!(
                "&& {label} {n}: {} bytes, {:?} {}",
                t.len(),
                a.elapsed(),
                r.err().map_or("ok".into(), |e| e
                    .to_string()
                    .chars()
                    .take(120)
                    .collect::<String>())
            );
        }
    }
}
