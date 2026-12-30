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
            // `json RULE`: the rule of a descriptor, stored as it is written.
            if let Some(rest) = line.strip_prefix("json ") {
                let read: dialog_query::rule::DeductiveRuleDescriptor = serde_json::from_str(rest)?;
                let rule = match read.compile() { Ok(rule) => rule, Err(e) => { println!("RUN json\nRUN    !! {e}"); continue } };
                main.branch.transaction().assert(rule).commit().publish().perform(&main.operator).await?;
                main.branch.refresh(&main.operator).await?;
                println!("RUN json\nRUN    -> stored");
                continue;
            }
            if line == "upgrade" {
                let up = main.branch.upgrade_rules().perform(&main.operator).await?;
                println!("RUN upgrade\nRUN    -> moved {} undecodable {}", up.reinstalled.len(), up.undecodable.len());
                main.branch.refresh(&main.operator).await?;
                continue;
            }
            if line == "upgrade" {
                let up = main.branch.upgrade_rules().perform(&main.operator).await?;
                println!("RUN upgrade {up:?}");
                continue;
            }
            let (on, form) = match line.strip_prefix("other|") {
                Some(form) => (&mut other, form),
                None => (&mut main, line),
            };
            match on.submitted(form).await {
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
                Err(error) => println!(
                    "RUN {form}\nRUN    !! {}",
                    format!("{error:#}").chars().take(400).collect::<String>()
                ),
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
