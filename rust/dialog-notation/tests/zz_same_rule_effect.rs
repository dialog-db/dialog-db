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
        "effect, assert of a keyword",
        &[
            "(effect (?x :a/b ?b) :name :app/e (assert (?x :h/k :tui)))",
            "(effect (?x :a/b ?b) :name :app/e (?d = :tui) (assert (?x :h/k ?d)))",
            "(effect (?x :a/b ?b) :name :app/e (:tui = ?d) (assert (?x :h/k ?d)))",
        ],
    ),
    (
        "effect, assert of a text",
        &[
            "(effect (?x :a/b ?b) :name :app/e (assert (?x :h/s \"a\")))",
            "(effect (?x :a/b ?b) :name :app/e (?d = \"a\") (assert (?x :h/s ?d)))",
            "(effect (?x :a/b ?b) :name :app/e (\"a\" = ?d) (assert (?x :h/s ?d)))",
        ],
    ),
    (
        "effect, assert of a integer",
        &[
            "(effect (?x :a/b ?b) :name :app/e (assert (?x :h/i 3)))",
            "(effect (?x :a/b ?b) :name :app/e (?d = 3) (assert (?x :h/i ?d)))",
            "(effect (?x :a/b ?b) :name :app/e (3 = ?d) (assert (?x :h/i ?d)))",
        ],
    ),
    (
        "effect, retract of a keyword",
        &[
            "(effect (?x :a/b ?b) :name :app/e (retract (?x :h/k :tui)))",
            "(effect (?x :a/b ?b) :name :app/e (?d = :tui) (retract (?x :h/k ?d)))",
            "(effect (?x :a/b ?b) :name :app/e (:tui = ?d) (retract (?x :h/k ?d)))",
        ],
    ),
    (
        "effect, retract of a text",
        &[
            "(effect (?x :a/b ?b) :name :app/e (retract (?x :h/s \"a\")))",
            "(effect (?x :a/b ?b) :name :app/e (?d = \"a\") (retract (?x :h/s ?d)))",
            "(effect (?x :a/b ?b) :name :app/e (\"a\" = ?d) (retract (?x :h/s ?d)))",
        ],
    ),
    (
        "effect, retract of a integer",
        &[
            "(effect (?x :a/b ?b) :name :app/e (retract (?x :h/i 3)))",
            "(effect (?x :a/b ?b) :name :app/e (?d = 3) (retract (?x :h/i ?d)))",
            "(effect (?x :a/b ?b) :name :app/e (3 = ?d) (retract (?x :h/i ?d)))",
        ],
    ),
    (
        "effect, premise of a keyword",
        &[
            "(effect (?x :a/b ?b) :name :app/e (?x :a/k :tui) (assert (?x :h/s ?b)))",
            "(effect (?x :a/b ?b) :name :app/e (?x :a/k ?k) (?k = :tui) (assert (?x :h/s ?b)))",
        ],
    ),
    (
        "effect, trigger of a keyword",
        &[
            "(effect (?x :a/k :tui) :name :app/e (assert (?x :h/s \"z\")))",
            "(effect (?x :a/k ?k) :name :app/e (?k = :tui) (assert (?x :h/s \"z\")))",
        ],
    ),
    (
        "effect, premise of a integer",
        &[
            "(effect (?x :a/b ?b) :name :app/e (?x :a/i 3) (assert (?x :h/s ?b)))",
            "(effect (?x :a/b ?b) :name :app/e (?x :a/i ?k) (?k = 3) (assert (?x :h/s ?b)))",
        ],
    ),
    (
        "effect, trigger of a integer",
        &[
            "(effect (?x :a/i 3) :name :app/e (assert (?x :h/s \"z\")))",
            "(effect (?x :a/i ?k) :name :app/e (?k = 3) (assert (?x :h/s \"z\")))",
        ],
    ),
    (
        "effect, comparison turned",
        &[
            "(effect (?x :a/b ?b) :name :app/e (?x :a/i ?n) (?n > 3) (assert (?x :h/s ?b)))",
            "(effect (?x :a/b ?b) :name :app/e (?x :a/i ?n) (3 < ?n) (assert (?x :h/s ?b)))",
        ],
    ),
    (
        "effect, two variables tied",
        &[
            "(effect (?x :a/b ?b) :name :app/e (?x :a/s ?b) (assert (?x :h/s ?b)))",
            "(effect (?x :a/b ?b) :name :app/e (?x :a/s ?c) (?b = ?c) (assert (?x :h/s ?b)))",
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
