use anyhow::Result;
#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "(claim (:m/go any) :xyz.m/go) (claim (:m/a* any) :xyz.m/a) (claim (:m/c* any) :xyz.m/c)
    (claim (:m/r* {:v any :w any}) :xyz.m/r) (claim (:m/e* {keyword any}) :xyz.m.e)
    (claim (:o/a* any) :other.o/a) (claim (:d/a* any) :xyz.d/a) (claim (:d/c* any) :xyz.d/c)
    (claim (:out/rule* any) :xyz.out/rule) (claim (:out/effect* any) :xyz.out/effect) (claim (:out/induce* any) :xyz.out/induce)
    (deduce (?t :d/a* ?v) (?t :m/a* ?v)) (deduce (?t :d/c* ?v) (?t :m/c* ?v))
    (claim (:p/a any) :xyz.p/a) (claim (:p/c any) :xyz.p/c)
    (concept (?x :k/two {:a ?a :c ?c}) (?x :p/a ?a) (?x :p/c ?c))";

#[dialog_common::test]
async fn zz_probe() -> Result<()> {
    for (name, unless) in [
        ("one fact", "(?x :m/a* 5 :m/c* 3)"),
        ("turned", "(?x :m/c* 3 :m/a* 5)"),
        ("two premises", "(?x :m/a* 5) (?x :m/c* 3)"),
        ("one relation", "(?x :m/a* 5)"),
        ("other domain", "(?x :o/a* 5 :m/c* 3)"),
        ("derived", "(?x :d/a* 5 :d/c* 3)"),
        ("half derived", "(?x :m/a* 5 :d/c* 3)"),
        ("blank", "(?x :m/a* 5 :m/c* _)"),
        ("typed", "(?x :m/a* 5 :m/c* (integer _))"),
        ("record", "(?x :m/a* 5 :m/r* {:v 3})"),
        ("record blank", "(?x :m/a* 5 :m/r* {:v 3 :w _})"),
        ("entry", "(?x :m/a* 5 :m/e* {:k 3})"),
        ("any key", "(?x :m/a* 5 :m/e* {_ 3})"),
        ("bound key", "(?x :m/a* 5 :m/e* {?g 3})"),
        ("deduced", "(?x :m/a* 5 :deduced false :m/c* 3)"),
        ("deduced last", "(?x :m/a* 5 :m/c* 3 :deduced false)"),
        ("in memory", "(?x :m/a* 5 :m/c* 3 :in :memory)"),
        ("in any", "(?x :m/a* 5 :m/c* 3 :in _)"),
        ("same twice", "(?x :m/a* 5 :m/a* 6)"),
        ("one valued", "(?x :p/a 5 :p/c 3)"),
        ("concept", "(?x :k/two {:a 5 :c 3})"),
    ] {
        let body = format!("(?x :m/go ?g) (unless {unless})");
        for (form, rule, ask) in [
            ("select", String::new(), format!("(select {body})")),
            (
                "rule",
                format!("(deduce (?x :out/rule* true) {body})"),
                "(select (?x :out/rule* ?v))".into(),
            ),
            (
                "effect",
                format!(
                    "(effect (?x :m/go ?g) :name :app/e (unless {unless}) (assert (?x :out/effect* true)))"
                ),
                "(select (?x :out/effect* ?v))".into(),
            ),
            (
                "induce",
                format!("(induce {{:when #{{{body}}} :assert #{{(?x :out/induce* true)}}}})"),
                "(select (?x :out/induce* ?v))".into(),
            ),
        ] {
            let mut n = Notebook::open().await?;
            n.submit(CLAIMS).await?;
            let made = match rule.is_empty() {
                true => Ok(()),
                false => n.submitted(&rule).await.map(|_| ()),
            };
            let said = match made {
                Err(e) => format!("REFUSED {e:#}"),
                Ok(()) => {
                    n.submit("(assert (t:1 :m/a* 5)) (assert (t:1 :m/c* 8)) (assert (t:2 :m/a* 7)) (assert (t:2 :m/c* 3)) (assert (t:3 :m/a* 5)) (assert (t:3 :m/c* 3))
                        (assert (t:1 :p/a 5)) (assert (t:1 :p/c 8)) (assert (t:2 :p/a 7)) (assert (t:2 :p/c 3)) (assert (t:3 :p/a 5)) (assert (t:3 :p/c 3)) (assert (t:1 :o/a* 5)) (assert (t:2 :o/a* 7)) (assert (t:3 :o/a* 5)) (assert (t:3 :m/a* 6))
                        (assert (t:1 :m/r* {:v 8 :w 1})) (assert (t:2 :m/r* {:v 3 :w 1})) (assert (t:3 :m/r* {:v 3 :w 1}))
                        (assert (t:1 :m/e* {:k 8})) (assert (t:2 :m/e* {:k 3})) (assert (t:3 :m/e* {:k 3}))").await?;
                    n.submit("(assert (t:1 :m/go \"k\")) (assert (t:2 :m/go \"k\")) (assert (t:3 :m/go \"k\"))").await?;
                    n.submitted(&ask)
                        .await
                        .map(|r| {
                            let mut left: Vec<String> =
                                r.0.iter()
                                    .map(|row| {
                                        row.trim_start_matches('(')
                                            .split(' ')
                                            .next()
                                            .unwrap_or("")
                                            .to_string()
                                    })
                                    .collect();
                            left.sort();
                            left.dedup();
                            left.join(" ")
                        })
                        .unwrap_or_else(|e| format!("REFUSED {e:#}"))
                }
            };
            println!("ZZ {name} | {form} | {said}");
        }
    }
    Ok(())
}
