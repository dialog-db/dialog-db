//! The harness of the trial in `design/macros/trial-own-variables`, no
//! part of the crate. Copied into `rust/dialog-notation/tests/`, it defines
//! the rules in each file of `TRIAL_DIR` and prints what the uses of the
//! file's task expand to.
#![allow(deprecated)]
use dialog_notation::phase;

fn uses(task: &str) -> Vec<&'static str> {
    match task {
        "T1" => vec!["(deduce (?a :app/flag true) (app/overdue ?a))"],
        "T2" => vec!["(deduce (?a :app/flag ?b) (app/due-soon ?a) (app/due-soon ?b))"],
        "T3" => vec!["(deduce (?a :app/flag true) (app/has-due ?a))"],
        "T4" => vec!["(app/alias :app/name :person/name)"],
        "T5" => vec![
            "(deduce (?a :app/flag true) (app/tagged ?a :urgent))",
            "(deduce (?a :app/flag true) (app/tagged ?a \"urgent\"))",
        ],
        "T6" => vec!["(deduce (?a :app/flag true) (app/commented ?a))"],
        "EX" => vec![
            "(deduce (?a :app/flag true) (app/done ?a))",
            "(deduce (?a :app/flag true) (app/active-author ?a))",
            "(deduce (?a :app/flag true) (app/priority ?a :high))",
        ],
        _ => vec![],
    }
}

fn flat(text: String) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[test]
fn trial() {
    let dir = std::env::var("TRIAL_DIR").expect("TRIAL_DIR");
    let mut files: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(|entry| entry.ok().map(|entry| entry.path()))
        .filter(|path| path.extension().is_some_and(|ext| ext == "clj"))
        .collect();
    files.sort();
    for path in files {
        let name = path.file_stem().unwrap().to_string_lossy().to_string();
        let task = name.rsplit('-').next().unwrap().to_string();
        let text = std::fs::read_to_string(&path).unwrap();
        let mut rules = phase::Rules::prelude();
        let defined = match dialog_notation::parse(&text) {
            Err(error) => Err(format!("unreadable: {error}")),
            Ok(forms) if forms.is_empty() => Err("empty".to_string()),
            Ok(forms) => forms.iter().try_for_each(|form| {
                rules
                    .define(form)
                    .map(|_| ())
                    .map_err(|(_, error)| format!("{error}"))
            }),
        };
        if let Err(why) = defined {
            println!("RESULT\t{name}\trefused\t{}", flat(why));
            continue;
        }
        let mut out = Vec::new();
        for used in uses(&task) {
            let form = dialog_notation::parse(used).unwrap().into_iter().next().unwrap();
            out.push(match rules.expand(&form) {
                Err((_, error)) => format!("error {}", flat(error.to_string())),
                Ok(None) => "none".to_string(),
                Ok(Some(core)) => {
                    let show = |members: &[phase::Member]| {
                        let mut all: Vec<String> =
                            members.iter().map(|member| member.form.to_string()).collect();
                        all.sort();
                        all.join(" ")
                    };
                    format!(
                        "core when=[{}] unless=[{}] assert=[{}]",
                        show(&core.when),
                        show(&core.unless),
                        show(&core.assert)
                    )
                }
            });
        }
        println!("RESULT\t{name}\tdefined\t{}", out.join("\t"));
    }
}
