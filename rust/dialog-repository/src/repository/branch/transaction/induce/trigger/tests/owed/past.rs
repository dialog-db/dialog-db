//! A write into a layer lands while an effect waits for a block of that layer,
//! where the write does not need the block (#2407).

use super::behind::root;
use super::*;
use crate::helpers::reachable_blocks;
use crate::rules::Transient;
use dialog_corpus::DialogCorpusError;

/// Enough titles for a layer of several blocks.
const TITLES: usize = 3000;

fn titled(at: usize) -> String {
    format!("doc:t{at:04}")
}

/// What the writes past one missing block did.
#[derive(Debug, Default)]
struct Tally {
    landed: usize,
    refused: usize,
}

/// `links`, written through `$stack` as one batch.
macro_rules! batch {
    ($stack:expr, $env:expr, $links:expr) => {
        async {
            let mut links = $links.iter().cloned();
            let first = links.next().unwrap_or_default();
            let write = $stack.transaction().assert(first).commit();
            let mut batch = write.perform($env).await?;
            for link in links {
                let write = batch.transaction().assert(link).commit();
                batch = write.perform($env).await?;
            }
            batch.publish().perform($env).await?;
            Ok::<_, CommitError>(())
        }
    };
}

/// The branch `name` with an effect over the titles of `memory:other`, which
/// stands at `minted`, all of it run over.
async fn holding<S: PeerSpace>(
    repo: &Repository<Credential>,
    operator: &Peer<S, Session>,
    name: &str,
    minted: &Revision,
) -> Result<Branch> {
    let branch = repo.branch(name).open().perform(operator).await?;
    declare(&branch, operator).await?;
    let layer = LayerDeclaration::new(OTHER.parse()?, LayerType::Branch);
    alone!(branch, operator, layer);
    stacked!(branch, operator, effect(None, None)?);
    point_at(&branch, operator, OTHER, minted).await?;
    stacked!(branch, operator, note("doc:50")?);
    Ok(branch)
}

/// For each block of the layer but its root, away: an effect waits for it, and
/// of the writes into the layer each lands, or is refused by name with nothing
/// written. One that lands leaves the block known as missing, so the next asks
/// no remote for it. Once the block is back, in a stack opened anew, the effect
/// fires once, with the title a write added meanwhile.
async fn past<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let mut titles = Changes::new();
    for at in 0..TITLES {
        titles.merge(write(PRIMARY, "doc/title", &titled(at), "a")?);
    }
    let minted = mint_apart(&repo, &operator, "rows", titles).await?;
    let top = root(&minted);
    let blocks = reachable_blocks(&operator, &repo.did(), [top.clone()]).await?;
    let mut blocks: Vec<_> = blocks.into_iter().filter(|block| *block != top).collect();
    blocks.sort_by_key(|block| block.as_bytes().to_vec());
    let docs: Vec<String> = (0..TITLES).step_by(100).map(titled).collect();
    let docs: Vec<&str> = docs.iter().map(String::as_str).collect();
    let (mut waited, mut tally) = (0, Tally::default());
    for (at, block) in blocks.iter().enumerate() {
        for fault in [Fault::Away, Fault::Absent] {
            let case = format!("{at}-{fault:?}");
            let branch = holding(&repo, &operator, &case, &minted).await?;
            HeldCaches::of(&operator).clear();
            let failing = Failing::new(operator.clone());
            failing.fault(block.clone(), fault);
            branch.refresh(&failing).await?;
            let stack = branch.stack().perform(&failing).await?;
            stack.assert(done(&docs)?).perform(&failing).await?;
            if failing.failed() == 0 {
                continue;
            }
            waited += 1;
            let mut landed = BTreeSet::new();
            let mut taken = Changes::new();
            let of = (OTHER.parse()?, "doc/title".parse()?, docs[1].parse()?);
            taken.dissociate_in(of.0, of.1, of.2, Value::String("a".into()));
            let title = |of: &str| write(OTHER, "doc/title", of, "b");
            // Each on the tree the one before left: beside the titles, among
            // them, one taken back, and two links of one batch.
            let writes = [
                ("beside", vec![title("doc:zz")?]),
                ("among", vec![title(docs[0])?]),
                ("taken", vec![taken]),
                ("batch", vec![title("doc:zy")?, title(docs[2])?]),
            ];
            for (what, links) in &writes {
                branch.refresh(&failing).await?;
                let before = branch.revision();
                let asked = failing.fetched();
                let wrote = batch!(stack, &failing, links).await;
                branch.refresh(&failing).await?;
                match wrote {
                    Ok(_) => {
                        tally.landed += 1;
                        landed.insert(*what);
                        assert_ne!(branch.revision(), before, "{case} {what}: it landed");
                        assert_eq!(failing.fetched(), asked, "{case} {what}: asks no remote");
                    }
                    Err(refused) => {
                        tally.refused += 1;
                        assert!(
                            matches!(
                                &refused,
                                CommitError::LayerUnread { layer, .. } if layer.to_string() == OTHER
                            ),
                            "{case} {what}: {refused:?}"
                        );
                        assert_eq!(
                            branch.revision(),
                            before,
                            "{case} {what}: nothing is written"
                        );
                    }
                }
            }
            HeldCaches::of(&operator).clear();
            branch.refresh(&operator).await?;
            stacked!(branch, &operator, note("doc:60")?);
            let stack = branch.stack().perform(&operator).await?;
            let rows = seen(&stack, &operator, None).await?;
            // What the same writes come to on a branch that lacked nothing.
            let whole = holding(&repo, &operator, &format!("{case}-whole"), &minted).await?;
            for (_, links) in writes.iter().filter(|(what, _)| landed.contains(what)) {
                let stack = whole.stack().perform(&operator).await?;
                batch!(stack, &operator, links).await?;
                whole.refresh(&operator).await?;
            }
            stacked!(whole, &operator, done(&docs)?);
            let expected = fired(&whole, &operator).await?;
            let gone = usize::from(landed.contains("taken"));
            assert_eq!(expected.len(), docs.len() - gone, "{case}: each fires");
            for (what, of) in [("among", docs[0]), ("batch", docs[2])] {
                let newer = expected.contains(&row(of, "b"));
                assert_eq!(newer, landed.contains(what), "{case} {what}: it is seen");
            }
            assert_eq!(rows, expected, "{case}: it fired, and saw what was added");
            let mut taken = Changes::new();
            for of in &docs {
                for is in ["a", "b"] {
                    let is = Value::String(is.into());
                    taken.dissociate("log/seen".parse()?, of.parse()?, is);
                }
            }
            stacked!(branch, &operator, taken);
            stacked!(branch, &operator, note("doc:61")?);
            assert_eq!(
                fired(&branch, &operator).await?,
                Vec::<String>::new(),
                "{case}: once"
            );
        }
    }
    println!("PAST blocks {} waited {waited} {tally:?}", blocks.len());
    assert_ne!(waited, 0, "an effect waited");
    assert_ne!(tally.landed, 0, "a write landed");
    Ok(())
}

/// Two blocks of the layer away, and one of them back while the effect waits:
/// each is asked for once, however many writes land, and the effect fires once
/// both are here.
async fn past_two<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let mut titles = Changes::new();
    for at in 0..TITLES {
        titles.merge(write(PRIMARY, "doc/title", &titled(at), "a")?);
    }
    let minted = mint_apart(&repo, &operator, "rows", titles).await?;
    let docs: Vec<String> = (0..TITLES).step_by(100).map(titled).collect();
    let docs: Vec<&str> = docs.iter().map(String::as_str).collect();
    let top = root(&minted);
    let blocks = reachable_blocks(&operator, &repo.did(), [top.clone()]).await?;
    let mut needed = Vec::new();
    for block in blocks.into_iter().filter(|block| *block != top) {
        let name = format!("alone-{}", needed.len());
        let branch = holding(&repo, &operator, &name, &minted).await?;
        HeldCaches::of(&operator).clear();
        let failing = Failing::new(operator.clone());
        failing.fault(block.clone(), Fault::Away);
        branch.refresh(&failing).await?;
        let stack = branch.stack().perform(&failing).await?;
        stack.assert(done(&docs)?).perform(&failing).await?;
        if failing.failed() != 0 {
            needed.push(block);
        }
    }
    let mut met = 0;
    let pairs = needed.windows(2).enumerate();
    for ((at, pair), into) in pairs.flat_map(|pair| [(pair, OTHER), (pair, PRIMARY)]) {
        let case = format!(
            "two-{at}-{}",
            if into == OTHER { "layer" } else { "primary" }
        );
        let branch = holding(&repo, &operator, &case, &minted).await?;
        HeldCaches::of(&operator).clear();
        let failing = Failing::new(operator.clone());
        for block in pair {
            failing.fault(block.clone(), Fault::Away);
        }
        branch.refresh(&failing).await?;
        let stack = branch.stack().perform(&failing).await?;
        stack.assert(done(&docs)?).perform(&failing).await?;
        let mut asked = vec![failing.fetched()];
        let mut step = async |of: &str| -> Result<bool> {
            branch.refresh(&failing).await?;
            let wrote = stack
                .assert(write(into, "doc/note", of, "b")?)
                .perform(&failing)
                .await;
            asked.push(failing.fetched());
            match wrote {
                Ok(_) => Ok(true),
                Err(CommitError::LayerUnread { .. }) => Ok(false),
                Err(other) => Err(other.into()),
            }
        };
        let mut landed = vec![step("doc:zz0").await?, step("doc:zz1").await?];
        for still in [&pair[1..], &[]] {
            failing.heal();
            for block in still {
                failing.fault(block.clone(), Fault::Away);
            }
            for more in 0..3 {
                landed.push(step(&format!("doc:zy{more}")).await?);
            }
        }
        HeldCaches::of(&operator).clear();
        branch.refresh(&operator).await?;
        stacked!(branch, &operator, note("doc:60")?);
        let rows = fired(&branch, &operator).await?.len();
        assert_eq!(rows, docs.len(), "{at}: the effect fires for each");
        if landed[0] {
            met += 1;
            assert!(!landed.contains(&false), "{at}: {landed:?}");
            // Only a commit that finds a block missing asks for it, and none
            // after that one.
            let asks = asked.windows(2).filter(|step| step[0] != step[1]);
            assert!(asks.count() <= 1, "{case}: {asked:?}");
        }
    }
    assert_ne!(met, 0, "a write lands past both");
    // The save that wakes the effect writes into the layer itself.
    let (mut landed, mut refused, mut again) = (0, 0, 0);
    for (at, block) in needed.iter().enumerate() {
        let branch = holding(&repo, &operator, &format!("first-{at}"), &minted).await?;
        HeldCaches::of(&operator).clear();
        let failing = Failing::new(operator.clone());
        failing.fault(block.clone(), Fault::Away);
        branch.refresh(&failing).await?;
        let stack = branch.stack().perform(&failing).await?;
        let before = branch.revision();
        let mut both = done(&docs)?;
        both.merge(write(OTHER, "doc/title", "doc:zz", "b")?);
        let wrote = stack.assert(both).perform(&failing).await;
        branch.refresh(&failing).await?;
        let asked = failing.fetched();
        match wrote {
            Ok(_) => landed += 1,
            Err(CommitError::LayerUnread { .. }) => {
                refused += 1;
                assert_eq!(branch.revision(), before, "{at}: nothing is written");
                continue;
            }
            Err(other) => return Err(other.into()),
        }
        let more = write(OTHER, "doc/title", "doc:zy", "b")?;
        match stack.assert(more).perform(&failing).await {
            Ok(_) => again += 1,
            // The first write was past the end of the tree, and this one falls
            // where the last block is.
            Err(CommitError::LayerUnread { .. }) => {}
            Err(other) => return Err(other.into()),
        }
        assert_eq!(failing.fetched(), asked, "{at}: asked for once");
        HeldCaches::of(&operator).clear();
        branch.refresh(&operator).await?;
        stacked!(branch, &operator, note("doc:60")?);
        assert_eq!(fired(&branch, &operator).await?.len(), docs.len(), "{at}");
    }
    println!("FIRST landed {landed} refused {refused} again {again}");
    assert_ne!(landed, 0, "a save that wakes the effect lands");
    assert_ne!(again, 0, "and so does the next one");
    Ok(())
}

/// How many effects the layers of [`unsaid`] and [`next_block`] hold, for the
/// rows a rule is found by to stand apart from its body.
const EFFECTS: usize = 150;

/// How many concepts those layers mark transient, for the marks to fill blocks
/// that hold none of the rows a rule is found by.
const MARKS: usize = 1500;

/// The effect `at` of a layer, over `on`, writing what no test reads.
fn elsewhere(at: usize, on: &str) -> Result<InductiveRule> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let rule: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "seen": text(&format!("log/other-{at}"), None) } },
        "when": [{
            "assert": { "with": { "done": text(on, None) } },
            "where": { "this": var("this"), "done": var("seen") }
        }],
    }))?;
    Ok(rule.labeled(Label {
        trigger: Some(on.into()),
    })?)
}

/// The tree of a layer with titles, effects of its own and marked concepts.
async fn busy<S: PeerSpace>(
    repo: &Repository<Credential>,
    operator: &Peer<S, Session>,
    effects: Vec<InductiveRule>,
) -> Result<Revision> {
    let mut rows = Changes::new();
    for at in 0..TITLES / 10 {
        rows.merge(write(PRIMARY, "doc/title", &titled(at), "a")?);
    }
    for effect in effects {
        effect.assert(&mut rows);
    }
    for at in EFFECTS..EFFECTS + MARKS {
        let concept = elsewhere(at, "cmd/other")?.conclusion().this();
        Transient(concept).assert(&mut rows);
    }
    mint_apart(repo, operator, "rows", rows).await
}

/// For each block of a layer that holds effects of its own, away: a save into
/// the primary that wakes an effect of the primary lands, and the effect fires
/// for each document once the block is here.
async fn unsaid<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let effects = (0..EFFECTS).map(|at| elsewhere(at, &format!("cmd/other-{at}")));
    let minted = busy(&repo, &operator, effects.collect::<Result<_>>()?).await?;
    let top = root(&minted);
    let blocks = reachable_blocks(&operator, &repo.did(), [top.clone()]).await?;
    let docs: Vec<String> = (0..TITLES / 10).step_by(10).map(titled).collect();
    let docs: Vec<&str> = docs.iter().map(String::as_str).collect();
    let (mut waited, mut refused) = (0, Vec::new());
    let blocks = blocks.into_iter().filter(|block| *block != top);
    for (at, block) in blocks.enumerate() {
        let branch = holding(&repo, &operator, &format!("unsaid-{at}"), &minted).await?;
        HeldCaches::of(&operator).clear();
        let failing = Failing::new(operator.clone());
        failing.fault(block, Fault::Away);
        branch.refresh(&failing).await?;
        let stack = branch.stack().perform(&failing).await?;
        if let Err(error) = stack.assert(done(&docs)?).perform(&failing).await {
            refused.push(format!("{at}: {error}"));
            continue;
        }
        waited += usize::from(failing.failed() != 0);
        HeldCaches::of(&operator).clear();
        branch.refresh(&operator).await?;
        stacked!(branch, &operator, note("doc:60")?);
        assert_eq!(fired(&branch, &operator).await?.len(), docs.len(), "{at}");
    }
    assert_ne!(waited, 0, "an effect waited");
    assert_eq!(refused, Vec::<String>::new(), "each save lands");
    Ok(())
}

/// A layer lacks a block its rules are found by, and one that holds the body of
/// a rule the save wakes. Commits land without the layer, and go on landing
/// when the first block is here and the second is not.
async fn next_block<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let effects = (0..EFFECTS).map(|at| match at {
        0 => elsewhere(at, "cmd/done"),
        _ => elsewhere(at, &format!("cmd/other-{at}")),
    });
    let minted = busy(&repo, &operator, effects.collect::<Result<_>>()?).await?;
    let top = root(&minted);
    let blocks = reachable_blocks(&operator, &repo.did(), [top.clone()]).await?;
    let (mut found_by, mut bodies) = (Vec::new(), Vec::new());
    let blocks = blocks.into_iter().filter(|block| *block != top);
    for (at, block) in blocks.enumerate() {
        let name = format!("one-{at}");
        holding(&repo, &operator, &name, &minted).await?;
        HeldCaches::of(&operator).clear();
        let failing = Failing::new(operator.clone());
        failing.fault(block.clone(), Fault::Away);
        // Opened anew, so nothing is known of the layer yet.
        let branch = repo.branch(&name).open().perform(&failing).await?;
        let stack = branch.stack().perform(&failing).await?;
        // A save that wakes nothing leaves the layer out where it lacks a block
        // every dispatch reads.
        stack.assert(note("doc:70")?).perform(&failing).await?;
        let state = stack.durables();
        if state.is_faulted(&minted.tree) && state.missed(&minted.tree).is_none() {
            found_by.push(block);
            continue;
        }
        branch.refresh(&failing).await?;
        let before = branch.revision();
        let save = stack.assert(done(&["doc:t0000"])?).perform(&failing).await;
        let Err(error) = save else {
            continue;
        };
        assert!(
            matches!(
                &error,
                CommitError::Fact(DialogCorpusError::UnreadLayer { .. })
            ),
            "{error}"
        );
        branch.refresh(&failing).await?;
        assert_eq!(branch.revision(), before, "nothing is written");
        // The next save goes on without the layer.
        stack
            .assert(done(&["doc:t0010"])?)
            .perform(&failing)
            .await?;
        bodies.push(block);
    }
    assert_ne!(found_by.len(), 0, "the layer is left out for some");
    assert_ne!(bodies.len(), 0, "a body is missed");
    for (first, next) in found_by
        .iter()
        .flat_map(|it| bodies.iter().map(move |body| (it, body)))
    {
        let name = format!("next-{first}-{next}").replace('#', "-");
        holding(&repo, &operator, &name, &minted).await?;
        HeldCaches::of(&operator).clear();
        let failing = Failing::new(operator.clone());
        failing.fault(first.clone(), Fault::Away);
        failing.fault(next.clone(), Fault::Away);
        // Opened anew, so nothing is known of the layer yet.
        let branch = repo.branch(&name).open().perform(&failing).await?;
        let stack = branch.stack().perform(&failing).await?;
        stack.assert(note("doc:70")?).perform(&failing).await?;
        failing.heal();
        failing.fault(next.clone(), Fault::Away);
        for of in ["doc:t0000", "doc:t0010"] {
            stack.assert(done(&[of])?).perform(&failing).await?;
        }
        failing.heal();
        HeldCaches::of(&operator).clear();
        branch.refresh(&operator).await?;
        stacked!(branch, &operator, note("doc:60")?);
        assert_eq!(fired(&branch, &operator).await?.len(), 2);
    }
    Ok(())
}

on_both_providers! {
    unsaid:
        it_lands_a_save_past_any_block_of_a_layer_with_effects_on_a_volatile_replica,
        it_lands_a_save_past_any_block_of_a_layer_with_effects_on_a_filesystem_replica;
    next_block:
        it_lands_saves_while_the_blocks_of_a_layer_arrive_on_a_volatile_replica,
        it_lands_saves_while_the_blocks_of_a_layer_arrive_on_a_filesystem_replica;
    past_two:
        it_asks_once_for_each_of_two_blocks_on_a_volatile_replica,
        it_asks_once_for_each_of_two_blocks_on_a_filesystem_replica;
    past:
        it_writes_into_a_layer_an_effect_waits_for_on_a_volatile_replica,
        it_writes_into_a_layer_an_effect_waits_for_on_a_filesystem_replica;
}
