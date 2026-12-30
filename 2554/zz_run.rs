use anyhow::Result;
#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// Runs each program of the file SCRIPT: programs are apart by a line `---`,
/// and each line is submitted alone, to `main`, or to `other` after `other|`.
/// `pull` lets main pull other.
#[tokio::test]
async fn zz_run() -> Result<()> {
    let text = std::fs::read_to_string(std::env::var("SCRIPT")?)?;
    for program in text.split("\n---\n") {
        println!("RUN ----");
        let mut last = String::new();
        let (mut main, mut other) = Notebook::open_two().await?;
        for line in program.lines().filter(|line| !line.trim().is_empty()) {
            if line == "pull" {
                main.branch
                    .set_upstream(&other.branch)
                    .perform(&main.operator)
                    .await?;
                main.branch
                    .pull(dialog_repository::Download::MinimalRanges)
                    .perform(&main.operator)
                    .await?;
                continue;
            }
            // `layered LAYER|CLAIMS|RULE`: the layer declared, and the rule that
            // writes stored in it and nowhere else.
            if let Some(rest) = line.strip_prefix("layered ") {
                use dialog_corpus::{Changes, Statement as _, Update as _};
                use dialog_repository::{LayerDeclaration, LayerType};
                let parts: Vec<&str> = rest.splitn(3, '|').collect();
                let layer: dialog_query::Entity = parts[0].parse()?;
                main.branch.transaction().assert(LayerDeclaration::new(layer.clone(), LayerType::Branch)).commit().publish().perform(&main.operator).await?;
                main.branch.refresh(&main.operator).await?;
                let rule = inducing(parts[1], parts[2])?;
                let id = rule.this();
                let (mut own, mut there) = (Changes::new(), Changes::new());
                rule.assert(&mut own);
                for (of, the, change) in own.iter() {
                    if let dialog_corpus::Change::Assert(is, many) = change {
                        there.associate_in(layer.clone(), the.clone(), of.clone(), is.clone(), *many);
                    }
                }
                let stack = main.branch.stack().perform(&main.operator).await?;
                let done = stack.assert(there).perform(&main.operator).await;
                println!("RUN layered {id} in {layer}\nRUN    -> {}", match done { Ok(_) => "stored".to_string(), Err(e) => format!("!! {e}") });
                main.branch.refresh(&main.operator).await?;
                continue;
            }
            // `plant FROM=>TO|CLAIMS|RULE`: the rule as this build stores it, the last
            // FROM of its body turned into TO, landed as a peer's data arrives.
            if let Some(rest) = line.strip_prefix("plant ") {
                let parts: Vec<&str> = rest.splitn(3, '|').collect();
                let (from, to) = parts[0].split_once("=>").unwrap();
                let (_, body) = compiled(parts[1], parts[2])?;
                let mut body = body;
                let at = body.windows(from.len()).rposition(|it| it == from.as_bytes()).expect("FROM is in the body");
                body[at..at + to.len()].copy_from_slice(to.as_bytes());
                let id: dialog_query::Entity = "rule:planted".parse()?;
                let mut changes = dialog_corpus::Changes::new();
                use dialog_corpus::{Cardinality, Update as _, Value};
                changes.associate("dialog.rule/source".parse()?, id.clone(), Value::Bytes(body), Cardinality::Many);
                changes.associate("dialog.rule/derives".parse()?, id, Value::Entity("on:x.o/v".parse()?), Cardinality::Many);
                dialog_repository::helpers::arrive(&main.branch, &main.operator, changes).await?;
                println!("RUN planted\nRUN    -> []");
                continue;
            }
            if line == "upgrade" {
                let up = main.branch.upgrade_rules().perform(&main.operator).await?;
                println!("RUN upgrade {up:?}");
                continue;
            }
            // `{RULE}`: the rule the last error named. `repeat N|form`: the form
            // N times in one document, `#` its number.
            let line = &line.replace("{RULE}", &last);
            let many;
            let line: &str = match line.strip_prefix("repeat ").and_then(|l| l.split_once('|')) {
                Some((n, form)) => {
                    many = (0..n.parse::<usize>()?).map(|at| form.replace('#', &at.to_string())).collect::<Vec<_>>().join(" ");
                    &many
                }
                None => line,
            };
            let from = std::time::Instant::now();
            let (on, form) = match line.strip_prefix("other|") {
                Some(form) => (&mut other, form),
                None => (&mut main, line),
            };
            let done = on.submitted(form).await;
            let took = from.elapsed().as_millis();
            if form.len() > 2000 { println!("TOOK {took} ms for {}", &form[..80]); }
            let shown: String = form.chars().take(400).collect();
            let form = &shown;
            match done {
                Ok((mut rows, said)) => {
                    rows.sort();
                    println!(
                        "RUN {form}\nRUN    -> {rows:?} {}",
                        said.iter()
                            .map(|d| d.message.chars().take(200).collect::<String>())
                            .collect::<Vec<_>>()
                            .join(" / ")
                    )
                }
                Err(error) => {
                    let said = format!("{error:#}");
                    if let Some(at) = said.find("(uninstall ") {
                        last = said[at + 11..].split(')').next().unwrap_or("").to_string();
                    }
                    println!(
                    "RUN {form}\nRUN    !! {}",
                    format!("{error:#}").chars().take(500).collect::<String>()
                    )
                }
            }
        }
    }
    Ok(())
}

/// The identity and the body of the rule `local` writes under `claims`.
fn compiled(claims: &str, local: &str) -> Result<(String, Vec<u8>)> {
    use dialog_notation::{Step, phase};
    let mut relations = phase::Relations::new();
    let refused = phase::declare(&phase::read(&format!("{claims}\n{local}"))?, &mut relations);
    anyhow::ensure!(refused.is_empty(), "{refused:?}");
    for form in phase::read(local)? {
        let Some(core) = phase::expand(&form).map_err(|(_, error)| error)? else { continue };
        let primitive = phase::resolve(&core, &relations).map_err(|(_, error)| error)?.primitive;
        for step in phase::compile(&primitive)?.steps {
            if let Step::Deduce(rule) = step { return Ok((rule.this().to_string(), rule.encode())) }
        }
    }
    anyhow::bail!("no rule")
}

fn inducing(claims: &str, local: &str) -> Result<dialog_query::InductiveRule> {
    use dialog_notation::{Step, phase};
    let mut relations = phase::Relations::new();
    let refused = phase::declare(&phase::read(&format!("{claims}\n{local}"))?, &mut relations);
    anyhow::ensure!(refused.is_empty(), "{refused:?}");
    for form in phase::read(local)? {
        let Some(core) = phase::expand(&form).map_err(|(_, error)| error)? else { continue };
        let primitive = phase::resolve(&core, &relations).map_err(|(_, error)| error)?.primitive;
        for step in phase::compile(&primitive)?.steps {
            if let Step::Induce(rule) = step { return Ok(*rule) }
        }
    }
    anyhow::bail!("no rule")
}
