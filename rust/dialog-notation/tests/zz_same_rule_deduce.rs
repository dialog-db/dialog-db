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
        "deduce head, any",
        &[
            "(deduce (?x :h/t :tui) (?x :a/b _))",
            "(deduce (?x :h/t ?d) (?x :a/b _) (?d = :tui))",
            "(deduce (?x :h/t ?d) (?x :a/b _) (:tui = ?d))",
            "(deduce (?x :h/t ?d) (?d = :tui) (?x :a/b _))",
            "(deduce (?x :h/t ?d) (?x :a/b _) (?d = ?e) (?e = :tui))",
        ],
    ),
    (
        "deduce head, keyword",
        &[
            "(deduce (?x :h/k :tui) (?x :a/b _))",
            "(deduce (?x :h/k ?d) (?x :a/b _) (?d = :tui))",
        ],
    ),
    (
        "deduce head, listing",
        &[
            "(deduce (?x :h/l :tui) (?x :a/b _))",
            "(deduce (?x :h/l ?d) (?x :a/b _) (?d = :tui))",
        ],
    ),
    (
        "deduce head, text",
        &[
            "(deduce (?x :h/s \"a\") (?x :a/b _))",
            "(deduce (?x :h/s ?d) (?x :a/b _) (?d = \"a\"))",
        ],
    ),
    (
        "deduce head, boolean",
        &[
            "(deduce (?x :h/b true) (?x :a/b _))",
            "(deduce (?x :h/b ?d) (?x :a/b _) (?d = true))",
        ],
    ),
    (
        "deduce head, entity",
        &[
            "(deduce (?x :h/e n:1) (?x :a/b _))",
            "(deduce (?x :h/e ?d) (?x :a/b _) (?d = n:1))",
        ],
    ),
    (
        "deduce head, natural",
        &[
            "(deduce (?x :h/n 3) (?x :a/b _))",
            "(deduce (?x :h/n ?d) (?x :a/b _) (?d = 3))",
        ],
    ),
    (
        "deduce head, integer",
        &[
            "(deduce (?x :h/i 3) (?x :a/b _))",
            "(deduce (?x :h/i ?d) (?x :a/b _) (?d = 3))",
        ],
    ),
    (
        "deduce head, float",
        &[
            "(deduce (?x :h/f 1.5) (?x :a/b _))",
            "(deduce (?x :h/f ?d) (?x :a/b _) (?d = 1.5))",
        ],
    ),
    (
        "deduce head, number into any",
        &[
            "(deduce (?x :h/t 3) (?x :a/b _))",
            "(deduce (?x :h/t ?d) (?x :a/b _) (?d = 3))",
        ],
    ),
    (
        "deduce head, many-valued",
        &[
            "(deduce (?x :h/m* \"a\") (?x :a/b _))",
            "(deduce (?x :h/m* ?d) (?x :a/b _) (?d = \"a\"))",
        ],
    ),
    (
        "deduce head, subject",
        &[
            "(deduce (n:1 :h/s ?b) (n:1 :a/b ?b))",
            "(deduce (?x :h/s ?b) (?x :a/b ?b) (?x = n:1))",
        ],
    ),
    (
        "deduce head, value and premise",
        &[
            "(deduce (?x :h/k :tui) (?x :a/k :tui))",
            "(deduce (?x :h/k ?d) (?x :a/k ?d) (?d = :tui))",
        ],
    ),
    (
        "deduce premise, keyword",
        &[
            "(deduce (?x :h/s ?b) (?x :a/b ?b) (?x :a/k :tui))",
            "(deduce (?x :h/s ?b) (?x :a/b ?b) (?x :a/k ?k) (?k = :tui))",
        ],
    ),
    (
        "deduce premise, text",
        &[
            "(deduce (?x :h/s ?b) (?x :a/b ?b) (?x :a/s \"a\"))",
            "(deduce (?x :h/s ?b) (?x :a/b ?b) (?x :a/s ?k) (?k = \"a\"))",
        ],
    ),
    (
        "deduce premise, integer",
        &[
            "(deduce (?x :h/s ?b) (?x :a/b ?b) (?x :a/i 3))",
            "(deduce (?x :h/s ?b) (?x :a/b ?b) (?x :a/i ?k) (?k = 3))",
        ],
    ),
    (
        "deduce premise, float",
        &[
            "(deduce (?x :h/s ?b) (?x :a/b ?b) (?x :a/f 1.5))",
            "(deduce (?x :h/s ?b) (?x :a/b ?b) (?x :a/f ?k) (?k = 1.5))",
        ],
    ),
    (
        "deduce premise, unless",
        &[
            "(deduce (?x :h/s ?b) (?x :a/b ?b) (unless (?x :a/k :tui)))",
            "(deduce (?x :h/s ?b) (?x :a/b ?b) (unless (?x :a/k ?k)) (?k = :tui))",
        ],
    ),
    (
        "concept",
        &[
            "(concept (?x :v/c {:b ?b :d :tui}) (?x :a/b ?b))",
            "(concept (?x :v/c {:b ?b :d ?d}) (?x :a/b ?b) (?d = :tui))",
        ],
    ),
    (
        "induce assert, keyword",
        &[
            "(induce (assert (?x :h/k :tui)) (?x :a/b _))",
            "(induce (assert (?x :h/k ?d)) (?x :a/b _) (?d = :tui))",
        ],
    ),
    (
        "induce assert, text",
        &[
            "(induce (assert (?x :h/s \"a\")) (?x :a/b _))",
            "(induce (assert (?x :h/s ?d)) (?x :a/b _) (?d = \"a\"))",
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
        "induce premise, keyword",
        &[
            "(induce (assert (?x :h/s ?b)) (?x :a/b ?b) (?x :a/k :tui))",
            "(induce (assert (?x :h/s ?b)) (?x :a/b ?b) (?x :a/k ?k) (?k = :tui))",
        ],
    ),
    (
        "rule form: assert",
        &[
            "(assert (?x :h/k :tui) (?x :a/b _))",
            "(assert (?x :h/k ?d) (?x :a/b _) (?d = :tui))",
            "(assert (?x :h/k ?d) (?x :a/b _) (:tui = ?d))",
        ],
    ),
    (
        "rule form: assert integer",
        &[
            "(assert (?x :h/i 3) (?x :a/b _))",
            "(assert (?x :h/i ?d) (?x :a/b _) (?d = 3))",
        ],
    ),
    (
        "rule form: assert, premise",
        &[
            "(assert (?x :h/s ?b) (?x :a/b ?b) (?x :a/k :tui))",
            "(assert (?x :h/s ?b) (?x :a/b ?b) (?x :a/k ?k) (?k = :tui))",
        ],
    ),
    (
        "rule form: retract",
        &[
            "(retract (?x :h/k :tui) (?x :a/b _))",
            "(retract (?x :h/k ?d) (?x :a/b _) (?d = :tui))",
        ],
    ),
    (
        "core deduce, keyword",
        &[
            "(deduce {:assert #{(?x :h/k :small)} :when #{(?x :a/b _)}})",
            "(deduce (?x :h/k :small) (?x :a/b _))",
            "(deduce {:assert #{(?x :h/k ?d)} :when #{(?x :a/b _) (?d = :small)}})",
            "(deduce {:assert #{(?x :h/k ?d)} :when #{(:small = ?d) (?x :a/b _)}})",
            "(deduce (?x :h/k ?d) (?x :a/b _) (?d = :small))",
        ],
    ),
    (
        "core induce, keyword",
        &[
            "(induce {:assert #{(?x :h/k :small)} :when #{(?x :a/b _)}})",
            "(induce (assert (?x :h/k :small)) (?x :a/b _))",
            "(assert (?x :h/k :small) (?x :a/b _))",
            "(induce {:assert #{(?x :h/k ?d)} :when #{(?x :a/b _) (?d = :small)}})",
        ],
    ),
    (
        "core deduce, text",
        &[
            "(deduce {:assert #{(?x :h/s \"a\")} :when #{(?x :a/b _)}})",
            "(deduce (?x :h/s \"a\") (?x :a/b _))",
            "(deduce {:assert #{(?x :h/s ?d)} :when #{(?x :a/b _) (?d = \"a\")}})",
            "(deduce {:assert #{(?x :h/s ?d)} :when #{(\"a\" = ?d) (?x :a/b _)}})",
            "(deduce (?x :h/s ?d) (?x :a/b _) (?d = \"a\"))",
        ],
    ),
    (
        "core induce, text",
        &[
            "(induce {:assert #{(?x :h/s \"a\")} :when #{(?x :a/b _)}})",
            "(induce (assert (?x :h/s \"a\")) (?x :a/b _))",
            "(assert (?x :h/s \"a\") (?x :a/b _))",
            "(induce {:assert #{(?x :h/s ?d)} :when #{(?x :a/b _) (?d = \"a\")}})",
        ],
    ),
    (
        "core deduce, integer",
        &[
            "(deduce {:assert #{(?x :h/i 3)} :when #{(?x :a/b _)}})",
            "(deduce (?x :h/i 3) (?x :a/b _))",
            "(deduce {:assert #{(?x :h/i ?d)} :when #{(?x :a/b _) (?d = 3)}})",
            "(deduce {:assert #{(?x :h/i ?d)} :when #{(3 = ?d) (?x :a/b _)}})",
            "(deduce (?x :h/i ?d) (?x :a/b _) (?d = 3))",
        ],
    ),
    (
        "core induce, integer",
        &[
            "(induce {:assert #{(?x :h/i 3)} :when #{(?x :a/b _)}})",
            "(induce (assert (?x :h/i 3)) (?x :a/b _))",
            "(assert (?x :h/i 3) (?x :a/b _))",
            "(induce {:assert #{(?x :h/i ?d)} :when #{(?x :a/b _) (?d = 3)}})",
        ],
    ),
    (
        "core deduce, float",
        &[
            "(deduce {:assert #{(?x :h/f 1.5)} :when #{(?x :a/b _)}})",
            "(deduce (?x :h/f 1.5) (?x :a/b _))",
            "(deduce {:assert #{(?x :h/f ?d)} :when #{(?x :a/b _) (?d = 1.5)}})",
            "(deduce {:assert #{(?x :h/f ?d)} :when #{(1.5 = ?d) (?x :a/b _)}})",
            "(deduce (?x :h/f ?d) (?x :a/b _) (?d = 1.5))",
        ],
    ),
    (
        "core induce, float",
        &[
            "(induce {:assert #{(?x :h/f 1.5)} :when #{(?x :a/b _)}})",
            "(induce (assert (?x :h/f 1.5)) (?x :a/b _))",
            "(assert (?x :h/f 1.5) (?x :a/b _))",
            "(induce {:assert #{(?x :h/f ?d)} :when #{(?x :a/b _) (?d = 1.5)}})",
        ],
    ),
    (
        "core deduce, no equality",
        &[
            "(deduce {:assert #{(?x :h/s ?b)} :when #{(?x :a/b ?b) (?x :a/i ?n)}})",
            "(deduce {:assert #{(?y :h/s ?c)} :when #{(?y :a/i ?m) (?y :a/b ?c)}})",
            "(deduce (?x :h/s ?b) (?x :a/b ?b) (?x :a/i ?n))",
        ],
    ),
    (
        "comparison turned",
        &[
            "(deduce (?x :h/s ?b) (?x :a/b ?b) (?x :a/i ?n) (?n > 3))",
            "(deduce (?x :h/s ?b) (?x :a/b ?b) (?x :a/i ?n) (3 < ?n))",
        ],
    ),
    (
        "constant in a pattern",
        &[
            "(deduce (?x :h/s ?b) (?x :a/b ?b) (?x :a/go {:x \"a\"}))",
            "(deduce (?x :h/s ?b) (?x :a/b ?b) (?x :a/go {:x ?a}) (?a = \"a\"))",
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
