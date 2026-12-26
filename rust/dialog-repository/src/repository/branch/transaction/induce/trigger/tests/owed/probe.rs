//! Probe of #1839.

use super::*;

async fn effected<S: PeerSpace>(
    repo: &Repository<Credential>,
    operator: &Peer<S, Session>,
    name: &str,
    on: Option<&str>,
) -> Result<Branch> {
    let branch = repo.branch(name).open().perform(operator).await?;
    declare(&branch, operator).await?;
    let mut changes = Changes::new();
    effect(on, None)?.assert(&mut changes);
    match on {
        Some(layer) => {
            let mut placed = Changes::new();
            placed.merge(changes.into_layer(layer.parse()?));
            stacked!(branch, operator, placed);
        }
        None => stacked!(branch, operator, changes),
    }
    for of in ["doc:1", "doc:2", "doc:3"] {
        stacked!(branch, operator, write(PRIMARY, "doc/title", of, "a")?);
    }
    Ok(branch)
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum How {
    Stack,
    Alone,
    Chain,
    Raw,
}

/// Commit `first` (and `then`, chained), and end before the write of `cell`.
async fn stop<S: PeerSpace + 'static>(
    repo: &Repository<Credential>,
    operator: &Peer<S, Session>,
    name: &str,
    how: How,
    cell: &'static str,
    first: Changes,
    then: Changes,
) -> Result<String> {
    let cells = Cells::new(operator.clone());
    let branch = repo.branch(name).open().perform(&cells).await?;
    let (stop, stopped) = oneshot::channel();
    cells.before(cell, move |_| {
        Box::pin(async move {
            let _ = stop.send(());
            pending::<()>().await
        })
    });
    let commit = async {
        match how {
            How::Stack => {
                let stack = branch.stack().perform(&cells).await?;
                stack.assert(first).perform(&cells).await?;
            }
            How::Alone => {
                let transaction = branch.transaction().assert(first);
                transaction.commit().publish().perform(&cells).await?;
            }
            How::Chain => {
                let transaction = branch.transaction().assert(first);
                let batch = transaction.commit().perform(&cells).await?;
                let batch = batch.assert(then).commit().perform(&cells).await?;
                batch.publish().perform(&cells).await?;
            }
            How::Raw => {
                arrive(&branch, &cells, first).await?;
            }
        }
        Ok::<_, anyhow::Error>(())
    };
    let said = match select(Box::pin(commit), stopped).await {
        Either::Left((done, _)) => format!("ran through {done:?}"),
        Either::Right(_) => "stopped".into(),
    };
    HeldCaches::of(operator).clear();
    Ok(said)
}

/// One commit that wakes the effect ends before each cell; then one that
/// wakes nothing ends before each; then what fires.
async fn stops<S: PeerSpace + 'static>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let mut at = 0;
    for (layer, on) in [(PRIMARY, None), (NOTES, Some(NOTES))] {
        for how in [How::Stack, How::Alone, How::Chain] {
            if on.is_some() && how != How::Stack {
                continue;
            }
            for cell in ["owed", "revision", "induction"] {
                for quiet in [None, Some(How::Stack), Some(How::Alone), Some(How::Chain), Some(How::Raw)] {
                    at += 1;
                    let name = format!("s{at}");
                    effected(&repo, &operator, &name, on).await?;
                    let done = write(layer, "cmd/done", "doc:1", "a")?;
                    let a = stop(&repo, &operator, &name, how, cell, done, note("doc:7")?).await?;
                    let b = match quiet {
                        Some(quiet) => {
                            stop(&repo, &operator, &name, quiet, "induction", note("doc:8")?, note("doc:9")?).await?
                        }
                        None => String::new(),
                    };
                    let branch = repo.branch(&name).open().perform(&operator).await?;
                    let one = fired(&branch, &operator).await?;
                    let two = fired(&branch, &operator).await?;
                    alone!(branch, &operator, note("doc:5")?);
                    let three = fired(&branch, &operator).await?;
                    // The second stop, once what fired was taken away.
                    println!("ZZ STOP {layer} {how:?} before {cell} [{a}] then {quiet:?} [{b}]: {one:?} {two:?} {three:?}");
                }
            }
        }
    }
    Ok(())
}

/// As `stops`, with what fired taken away by the commit that ends.
async fn twice<S: PeerSpace + 'static>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    for (at, how) in [How::Stack, How::Alone, How::Chain, How::Raw].into_iter().enumerate() {
        let name = format!("t{at}");
        effected(&repo, &operator, &name, None).await?;
        let done = write(PRIMARY, "cmd/done", "doc:1", "a")?;
        let a = stop(&repo, &operator, &name, How::Stack, "induction", done, Changes::new()).await?;
        let mut taken = Changes::new();
        taken.dissociate("log/seen".parse()?, "doc:1".parse()?, Value::String("a".into()));
        let b = stop(&repo, &operator, &name, how, "induction", taken, note("doc:9")?).await?;
        let branch = repo.branch(&name).open().perform(&operator).await?;
        let one = fired(&branch, &operator).await?;
        let two = fired(&branch, &operator).await?;
        alone!(branch, &operator, note("doc:5")?);
        let three = fired(&branch, &operator).await?;
        println!("ZZ TWICE {how:?} [{a}] [{b}]: {one:?} {two:?} {three:?}");
    }
    Ok(())
}

/// A handle left at an older head that a raw commit or a pull goes on from.
async fn stale<S: PeerSpace + 'static>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = Arc::new(test_repo(&operator, &peer).await);
    let donor = repo.branch("donor").open().perform(&operator).await?;
    arrive(&donor, &operator, note("doc:6")?).await?;
    for (at, pull) in [false, true].into_iter().enumerate() {
        let name = format!("b{at}");
        let branch = effected(&repo, &operator, &name, None).await?;
        // A handle opened between the head and the mark, which goes on later.
        let cells = Cells::new(operator.clone());
        let first = repo.branch(&name).open().perform(&cells).await?;
        let opened: Arc<Mutex<Option<Branch>>> = Arc::default();
        let (there, put, called) = (Arc::clone(&repo), Arc::clone(&opened), name.clone());
        cells.before("induction", move |operator| {
            Box::pin(async move {
                HeldCaches::of(operator).clear();
                let old = there.branch(&called).open().perform(operator).await;
                *put.lock() = old.ok();
                HeldCaches::of(operator).clear();
            })
        });
        stacked!(first, &cells, write(PRIMARY, "cmd/done", "doc:1", "a")?);
        let old = opened.lock().take().expect("opened");
        stacked!(branch, &operator, write(PRIMARY, "cmd/done", "doc:2", "a")?);
        let named = async |at: &str| {
            let cell = repo.branch(&name).cell::<Owed>("owed");
            let _ = cell.resolve().perform(&operator).await;
            println!("ZZ NAMED {at}: {:?}, old at {:?}", cell.content().map(|o| o.names()), old.revision().map(|r| r.edition));
        };
        named("after both").await;
        let zero = fired(&branch, &operator).await?;
        named("after fired").await;
        let mark = |branch: &Branch| branch.induction_cell().read(|mark| mark.edition);
        branch.induction_cell().resolve().perform(&operator).await?;
        let before = mark(&branch);
        let said = match pull {
            false => format!("{:?}", arrive(&old, &operator, note("doc:8")?).await.map(|r| r.edition)),
            true => {
                let pull = old.pull(Download::MinimalRanges).from(&donor);
                format!("{:?}", pull.perform(&operator).await.map(|_| ()))
            }
        };
        branch.induction_cell().resolve().perform(&operator).await?;
        let after = mark(&branch);
        let one = fired(&branch, &operator).await?;
        stacked!(branch, &operator, note("doc:9")?);
        let two = fired(&branch, &operator).await?;
        println!("ZZ STALE pull {pull}: first {zero:?}, mark {before:?} -> {after:?}, {said}; then {one:?} {two:?}");
    }
    Ok(())
}

/// The cell holds what this release does not read.
async fn garbled<S: PeerSpace + 'static>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("g").open().perform(&operator).await?;
    let cell = repo.branch("g").cell::<String>("owed");
    println!("ZZ GARBLED wrote {:?}", cell.publish("nonsense".to_string()).perform(&operator).await.is_ok());
    drop(branch);
    let branch = effected(&repo, &operator, "g", None).await?;
    HeldCaches::of(&operator).clear();
    stacked!(branch, &operator, write(PRIMARY, "cmd/done", "doc:1", "a")?);
    println!("ZZ GARBLED held {:?}", fired(&branch, &operator).await?);
    let branch = repo.branch("g").open().perform(&operator).await?;
    stacked!(branch, &operator, write(PRIMARY, "cmd/done", "doc:2", "a")?);
    println!("ZZ GARBLED {:?} {:?}", fired(&branch, &operator).await?, fired(&branch, &operator).await?);
    arrive(&branch, &operator, note("doc:8")?).await?;
    println!("ZZ GARBLED {:?}", fired(&branch, &operator).await?);
    let done = write(PRIMARY, "cmd/done", "doc:3", "a")?;
    let a = stop(&repo, &operator, "g", How::Stack, "induction", done, Changes::new()).await?;
    let branch = repo.branch("g").open().perform(&operator).await?;
    println!("ZZ GARBLED [{a}] {:?} {:?}", fired(&branch, &operator).await?, fired(&branch, &operator).await?);
    Ok(())
}

/// The cells each commit reads and writes, on a handle opened afresh.
async fn cost<S: PeerSpace + 'static>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let donor = repo.branch("donor").open().perform(&operator).await?;
    arrive(&donor, &operator, note("doc:6")?).await?;
    for ruled in [false, true] {
        for behind in [false, true] {
            for how in ["raw", "alone", "stack", "pull", "wakes"] {
                let name = format!("c{ruled}{behind}{how}");
                let branch = match ruled {
                    true => effected(&repo, &operator, &name, None).await?,
                    false => {
                        let branch = repo.branch(&name).open().perform(&operator).await?;
                        stacked!(branch, &operator, note("doc:1")?);
                        branch
                    }
                };
                if behind {
                    arrive(&branch, &operator, note("doc:2")?).await?;
                }
                HeldCaches::of(&operator).clear();
                let cells = Cells::new(operator.clone());
                let branch = repo.branch(&name).open().perform(&cells).await?;
                for time in 1..3 {
                    let of = format!("doc:1{time}");
                    let stack = branch.stack().perform(&cells).await?;
                    cells.log.lock().clear();
                    match how {
                        "raw" => drop(arrive(&branch, &cells, note(&of)?).await?),
                        "alone" => {
                            let transaction = branch.transaction().assert(note(&of)?);
                            transaction.commit().publish().perform(&cells).await?;
                        }
                        "stack" => drop(stack.assert(note(&of)?).perform(&cells).await?),
                        "wakes" => {
                            let done = write(PRIMARY, "cmd/done", &format!("doc:{time}"), "a")?;
                            drop(stack.assert(done).perform(&cells).await?)
                        }
                        _ => {
                            arrive(&donor, &operator, note(&format!("{of}{ruled}{behind}"))?).await?;
                            drop(branch.pull(Download::MinimalRanges).from(&donor).perform(&cells).await?)
                        }
                    }
                    let log = take(&mut *cells.log.lock());
                    println!("ZZ COST rules {ruled} behind {behind} {how} {time}: {log:?}");
                    branch.refresh(&cells).await?;
                }
            }
        }
    }
    Ok(())
}

on_both_providers! {
    stops: zz_stops_volatile, zz_stops_filesystem;
    twice: zz_twice_volatile, zz_twice_filesystem;
    stale: zz_stale_volatile, zz_stale_filesystem;
    garbled: zz_garbled_volatile, zz_garbled_filesystem;
    cost: zz_cost_volatile, zz_cost_filesystem;
}
