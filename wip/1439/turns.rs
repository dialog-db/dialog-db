
async fn zz_turns<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    use dialog_repository::Download;
    for layer in [None, Some("memory:a")] {
        let on = layer.map_or(String::new(), |layer| format!(" :in {layer}"));
        let copy = format!("(effect (?x :c/done ?k{on}) :name :app/copy (?x :o/v* ?v) (assert (?x :o/out* ?v)))");
        let flip = format!("(effect (?x :c/done ?k{on}) :name :app/ab (?x :c/note \"a\") (assert (?x :c/note \"b\")))\n(effect (?x :c/done ?k{on}) :name :app/ba (?x :c/note \"b\") (assert (?x :c/note \"a\")))");
        for (name, rule) in [("copy", copy), ("flip", flip)] {
            for both in [true, false] {
                let [hub, one] = replicas(&operator, &repository, &rule).await?;
                stacked(&operator, &hub.branch, text(None, "app.o/v", "x:1", "v")?).await?;
                let mut n = Notebook::on(operator.clone(), hub.branch.clone())?;
                n.submit(CLAIMS).await?;
                n.submit("(assert (x:1 :c/note \"a\"))").await?;
                let two = holding(&operator, &repository, "", Installed::Live).await?;
                two.branch.set_upstream(&hub.branch).perform(&operator).await?;
                let mut at = [one, two];
                for n in &at {
                    n.branch.refresh(&operator).await?;
                    let stack = n.branch.stack().perform(&operator).await?;
                    stack.sync(Download::MinimalRanges).perform(&operator).await?;
                    n.branch.refresh(&operator).await?;
                }
                for (i, n) in at.iter().enumerate() {
                    if i == 0 || both {
                        stacked(&operator, &n.branch, text(layer, "app.c/done", "x:1", "d")?).await?;
                    }
                }
                let mut said = Vec::new();
                for round in 0..=10 {
                    let mut line = Vec::new();
                    for n in &mut at {
                        let before = n.branch.revision().map(|r| r.tree.to_string());
                        if round > 0 {
                            let stack = n.branch.stack().perform(&operator).await?;
                            stack.sync(Download::MinimalRanges).perform(&operator).await?;
                            n.branch.refresh(&operator).await?;
                        }
                        let after = n.branch.revision().map(|r| r.tree.to_string());
                        let mark = if before == after { "=" } else { "*" };
                        let note = rows(n, "(select (?x :c/note ?v))").await?;
                        let note: String = note.join("").chars().filter(|c| "ab".contains(*c)).collect();
                        line.push(format!("{note}{mark}"));
                    }
                    said.push(line.join("/"));
                }
                println!("ZZ {name}, {}, {}: {}", layer.unwrap_or("primary"), if both { "both wrote" } else { "one wrote" }, said.join(" "));
            }
        }
    }
    Ok(())
}
on_both_providers! { zz_turns: zz_turns_volatile, zz_turns_filesystem; }
