//! Probe for #1526: is a constant tied by `=` in a body one rule with the
//! constant written in its place?
use anyhow::Result;
use dialog_notation::{Analyzer, Step, check};

const CLAIMS: &str = r#"
(claim (:h/t any) :app.h/t)
(claim (:h/k keyword) :app.h/k)
(claim (:h/s text) :app.h/s)
(claim (:h/i integer) :app.h/i)
(claim (:h/n natural) :app.h/n)
(claim (:h/f float) :app.h/f)
(claim (:h/b boolean) :app.h/b)
(claim (:h/e entity) :app.h/e)
(claim (:h/m* text) :app.h/m)
(claim (:h/l [:tui :gui]) :app.h/l)
(claim (:a/b text) :app.a/b)
(claim (:a/k keyword) :app.a/k)
(claim (:a/s text) :app.a/s)
(claim (:a/i integer) :app.a/i)
(claim (:a/f float) :app.a/f)
(claim (:a/num {:x integer}) {:the :app.a/num})
(claim (:a/go {:x text}) {:the :app.a/go})
"#;

fn ids(text: &str) -> Vec<String> {
    let mut analyzer = Analyzer::new().unwrap();
    let checked = check(&mut analyzer, &format!("{CLAIMS}\n{text}"));
    if let Some(refused) = checked.refusals().next() {
        return vec![format!(
            "refused: {}",
            refused.message.chars().take(160).collect::<String>()
        )];
    }
    checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some(format!("deduce {}", rule.this())),
            Step::Induce(rule) => Some(format!("induce {}", rule.this())),
            _ => None,
        })
        .collect()
}

const GROUPS: &[(&str, &[&str])] = &[
    (
        "induce assert, keyword",
        &[
            "(induce (assert (?x :h/k :tui)) (?x :a/b _))",
            "(induce (assert (?x :h/k ?d)) (?x :a/b _) (?d = :tui))",
        ],
    ),
    (
        "induce assert, integer",
        &[
            "(induce (assert (?x :h/i 3)) (?x :a/b _))",
            "(induce (assert (?x :h/i ?d)) (?x :a/b _) (?d = 3))",
        ],
    ),
    (
        "induce retract, keyword",
        &[
            "(induce (retract (?x :h/k :tui)) (?x :a/b _))",
            "(induce (retract (?x :h/k ?d)) (?x :a/b _) (?d = :tui))",
        ],
    ),
    (
        "induce retract, integer",
        &[
            "(induce (retract (?x :h/i 3)) (?x :a/b _))",
            "(induce (retract (?x :h/i ?d)) (?x :a/b _) (?d = 3))",
        ],
    ),
    (
        "induce plain head, keyword",
        &[
            "(induce (?x :h/k :tui) (?x :a/b _))",
            "(induce (?x :h/k ?d) (?x :a/b _) (?d = :tui))",
        ],
    ),
    (
        "induce plain head, integer",
        &[
            "(induce (?x :h/i 3) (?x :a/b _))",
            "(induce (?x :h/i ?d) (?x :a/b _) (?d = 3))",
        ],
    ),
    (
        "induce plain head, premise",
        &[
            "(induce (?x :h/s ?b) (?x :a/b ?b) (?x :a/k :tui))",
            "(induce (?x :h/s ?b) (?x :a/b ?b) (?x :a/k ?k) (?k = :tui))",
        ],
    ),
    (
        "effect assert, keyword",
        &[
            "(effect (assert (?x :h/k :tui)) (?x :a/b _))",
            "(effect (assert (?x :h/k ?d)) (?x :a/b _) (?d = :tui))",
        ],
    ),
    (
        "effect assert, integer",
        &[
            "(effect (assert (?x :h/i 3)) (?x :a/b _))",
            "(effect (assert (?x :h/i ?d)) (?x :a/b _) (?d = 3))",
        ],
    ),
    (
        "effect retract, keyword",
        &[
            "(effect (retract (?x :h/k :tui)) (?x :a/b _))",
            "(effect (retract (?x :h/k ?d)) (?x :a/b _) (?d = :tui))",
        ],
    ),
    (
        "effect retract, integer",
        &[
            "(effect (retract (?x :h/i 3)) (?x :a/b _))",
            "(effect (retract (?x :h/i ?d)) (?x :a/b _) (?d = 3))",
        ],
    ),
    (
        "effect plain head, keyword",
        &[
            "(effect (?x :h/k :tui) (?x :a/b _))",
            "(effect (?x :h/k ?d) (?x :a/b _) (?d = :tui))",
        ],
    ),
    (
        "effect plain head, integer",
        &[
            "(effect (?x :h/i 3) (?x :a/b _))",
            "(effect (?x :h/i ?d) (?x :a/b _) (?d = 3))",
        ],
    ),
    (
        "effect plain head, premise",
        &[
            "(effect (?x :h/s ?b) (?x :a/b ?b) (?x :a/k :tui))",
            "(effect (?x :h/s ?b) (?x :a/b ?b) (?x :a/k ?k) (?k = :tui))",
        ],
    ),
    (
        "core induce premise, keyword",
        &[
            "(induce {:assert #{(?x :h/s ?b)} :when #{(?x :a/b ?b) (?x :a/k :tui)}})",
            "(induce {:assert #{(?x :h/s ?b)} :when #{(?x :a/b ?b) (?x :a/k ?k) (?k = :tui)}})",
        ],
    ),
    (
        "core induce, sides of =",
        &[
            "(induce {:assert #{(?x :h/k ?d)} :when #{(?x :a/b _) (?d = :tui)}})",
            "(induce {:assert #{(?x :h/k ?d)} :when #{(:tui = ?d) (?x :a/b _)}})",
        ],
    ),
    (
        "core induce, comparison turned",
        &[
            "(induce {:assert #{(?x :h/s ?b)} :when #{(?x :a/b ?b) (?x :a/i ?n) (?n > 3)}})",
            "(induce {:assert #{(?x :h/s ?b)} :when #{(?x :a/b ?b) (?x :a/i ?n) (3 < ?n)}})",
        ],
    ),
    (
        "integer in a pattern",
        &[
            "(deduce (?x :h/s ?b) (?x :a/b ?b) (?x :a/num {:x 3}))",
            "(deduce (?x :h/s ?b) (?x :a/b ?b) (?x :a/num {:x ?a}) (?a = 3))",
        ],
    ),
    (
        "core, keyword-free text in a pattern",
        &[
            "(deduce {:assert #{(?x :h/s ?b)} :when #{(?x :a/b ?b) (?x :a/go {:x \"a\"})}})",
            "(deduce {:assert #{(?x :h/s ?b)} :when #{(?x :a/b ?b) (?x :a/go {:x ?a}) (?a = \"a\")}})",
        ],
    ),
    (
        "two variables tied",
        &[
            "(deduce (?x :h/s ?b) (?x :a/b ?b) (?x :a/s ?b))",
            "(deduce (?x :h/s ?b) (?x :a/b ?b) (?x :a/s ?c) (?b = ?c))",
        ],
    ),
    (
        "core, two variables tied",
        &[
            "(deduce {:assert #{(?x :h/s ?b)} :when #{(?x :a/b ?b) (?x :a/s ?b)}})",
            "(deduce {:assert #{(?x :h/s ?b)} :when #{(?x :a/b ?b) (?x :a/s ?c) (?b = ?c)}})",
        ],
    ),
];

#[test]
fn probe() -> Result<()> {
    for (name, ways) in GROUPS {
        let all: Vec<_> = ways.iter().map(|way| ids(way)).collect();
        let refused = all.iter().flatten().any(|id| id.starts_with("refused"));
        let same = all.iter().all(|one| *one == all[0]) && !all[0].is_empty();
        println!(
            "{} | {name}",
            if refused {
                "REFUSED"
            } else if same {
                "one"
            } else {
                "SEVERAL"
            }
        );
        if refused || !same {
            for (way, id) in ways.iter().zip(&all) {
                println!("      {way}\n        {id:?}");
            }
        }
    }
    Ok(())
}
