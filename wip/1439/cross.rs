
async fn zz_cross<S: PeerSpace + 'static>(
    operator: Peer<S, Session>,
    repository: Repository,
) -> Result<()>
where
    Peer<S, Session>: Writer,
{
    use dialog_repository::Download;
    for (count, cross) in [(2, false), (2, true), (3, false), (3, true)] {
        for layer in [None, Some("memory:a")] {
            let on = layer.map_or(String::new(), |layer| format!(" :in {layer}"));
            let copy = format!("(effect (?x :c/done ?k{on}) :name :app/copy (?x :o/v* ?v) (assert (?x :o/out* ?v)))");
            let flip = format!("(effect (?x :c/done ?k{on}) :name :app/ab (?x :c/note \"a\") (assert (?x :c/note \"b\")))\n(effect (?x :c/done ?k{on}) :name :app/ba (?x :c/note \"b\") (assert (?x :c/note \"a\")))");
            for (name, rule) in [("copy", copy), ("flip", flip)] {
                for all in [true, false] {
                    let [hub, one] = replicas(&operator, &repository, &rule).await?;
                    stacked(&operator, &hub.branch, text(None, "app.o/v", "x:1", "v")?).await?;
                    let mut n = Notebook::on(operator.clone(), hub.branch.clone())?;
                    n.submit(CLAIMS).await?;
                    n.submit("(assert (x:1 :c/note \"a\"))").await?;
                    let mut at = vec![one];
                    while at.len() < count {
                        let next = holding(&operator, &repository, "", Installed::Live).await?;
                        next.branch.set_upstream(&hub.branch).perform(&operator).await?;
                        at.push(next);
                    }
                    for n in &at {
                        n.branch.refresh(&operator).await?;
                        let stack = n.branch.stack().perform(&operator).await?;
                        stack.sync(Download::MinimalRanges).perform(&operator).await?;
                        n.branch.refresh(&operator).await?;
                    }
                    // Crossing: each pulls what the next held as the round began.
                    let mut mirrors = Vec::new();
                    if cross {
                        for n in &at {
                            let name = dialog_peer::helpers::unique_name("mirror");
                            let mirror = repository.branch(name).open().perform(&operator).await?;
                            mirror.pull_from(&n.branch).perform(&operator).await?;
                            mirrors.push(mirror);
                        }
                        for (i, n) in at.iter().enumerate() {
                            n.branch.unset_upstream(&hub.branch).perform(&operator).await?;
                            n.branch.pull_from(&mirrors[(i + 1) % count]).perform(&operator).await?;
                        }
                    }
                    for (i, n) in at.iter().enumerate() {
                        if i == 0 || all {
                            stacked(&operator, &n.branch, text(layer, "app.c/done", "x:1", "d")?).await?;
                        }
                    }
                    let (mut said, mut last) = (Vec::new(), 0);
                    for round in 1..=12 {
                        for mirror in &mirrors {
                            mirror.refresh(&operator).await?;
                            mirror.pull(Download::MinimalRanges).perform(&operator).await?;
                            mirror.refresh(&operator).await?;
                        }
                        let mut line = String::new();
                        for n in &mut at {
                            let before = n.branch.revision().map(|r| r.tree.to_string());
                            let stack = n.branch.stack().perform(&operator).await?;
                            stack.sync(Download::MinimalRanges).perform(&operator).await?;
                            n.branch.refresh(&operator).await?;
                            if before != n.branch.revision().map(|r| r.tree.to_string()) { last = round; }
                            let note = rows(n, "(select (?x :c/note ?v))").await?;
                            line.extend(note.join("").chars().filter(|c| "ab".contains(*c)));
                        }
                        said.push(line);
                    }
                    let trees: std::collections::BTreeSet<_> = at.iter().map(|n| n.branch.revision().map(|r| r.tree.to_string())).collect();
                    println!("ZZ {count} replicas, {}, {name}, {}, {}: last move in round {last}, {} tree(s) at the end, notes {}", if cross { "crossing" } else { "in turn" }, layer.unwrap_or("primary"), if all { "all wrote" } else { "one wrote" }, trees.len(), said.join(" "));
                }
            }
        }
    }
    Ok(())
}
on_both_providers! { zz_cross: zz_cross_volatile, zz_cross_filesystem; }
