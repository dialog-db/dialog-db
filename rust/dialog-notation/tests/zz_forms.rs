//! A probe of #1630, not to land: the form of a difference and of a quotient.
use dialog_notation::{Analyzer, Step, check};
use dialog_query::definition::{Definition, Lowered, Member, Premise, Shape};
use dialog_query::{DeductiveRule, Value};

fn compiled(kind: &str, out: &str, input: &str, name: &str) -> Result<DeductiveRule, String> {
    let text = format!(
        "(claim (:c/a {kind}) :xyz.c/a) (claim (:c/b {kind}) :xyz.c/b) (claim (:c/out {out}) :xyz.c/out)
         (deduce (?p :c/out ?s) (?p :c/a ?a) (?p :c/b ?b) ({input} {name} ?s))"
    );
    let analyzer = Analyzer::new().expect("an analyzer");
    let checked = check(&analyzer, &text);
    checked
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Deduce(rule) => Some(rule.as_ref().clone()),
            _ => None,
        })
        .ok_or_else(|| format!("{:?}", checked.diagnostics()))
}

#[dialog_common::test]
fn zz_forms() {
    for (kind, out) in [
        ("natural", "any"), ("natural", "integer"), ("integer", "any"), ("integer", "integer"),
        ("float", "any"), ("float", "float"), ("natural", "float"), ("natural8", "any"),
    ] {
        for (name, cell) in [("math/sum", "with"), ("math/difference", "subtract"), ("math/quotient", "by")] {
            let rule = match compiled(kind, out, &format!("{{:of ?a :{cell} ?b}}"), name) {
                Ok(rule) => rule,
                Err(error) => {
                    println!("ZF {kind}->{out} {name}: not compiled {}", error.chars().take(160).collect::<String>());
                    continue;
                }
            };
            let back = Definition::try_from(&rule).map(|_| ()).map_err(|error| error.to_string());
            // The form as the text says it: a sum's, with the name and the
            // cell of this one, read at `any` so that a sum compiles too.
            let Ok(Ok(Definition::Deduce(mut form))) =
                compiled(kind, "any", "{:of ?a :with ?b}", "math/sum").map(|sum| Definition::try_from(&sum))
            else {
                println!("ZF {kind}->{out} {name}: no sum");
                continue;
            };
            for member in &mut form.when {
                if let Member::Holds(Premise::Formula(formula)) = member {
                    formula.name = name.into();
                    if let Shape::Record { entries, .. } = &mut formula.input {
                        for (key, _) in entries.iter_mut() {
                            if *key == Value::String("with".into()) {
                                *key = Value::String(cell.into());
                            }
                        }
                    }
                }
            }
            let value = Definition::Deduce(form).canonical();
            let lowered = value.as_ref().map(|value| Definition::read(value).map(|form| form.lower()));
            let same = match &lowered {
                Ok(Ok(Ok(Lowered::Deduce(lowered)))) => format!("same rule {}", lowered.this() == rule.this()),
                other => format!("{other:?}"),
            };
            println!("ZF {kind}->{out} {name}: back {back:?}; canonical {}; lowered {same}", value.is_ok());
        }
    }
}
