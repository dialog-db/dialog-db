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
