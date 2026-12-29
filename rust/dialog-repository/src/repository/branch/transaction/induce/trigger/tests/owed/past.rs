//! A write into a layer lands while an effect waits for a block of that layer,
//! where the write does not need the block (#2407).

use super::behind::root;
use super::*;
use crate::helpers::reachable_blocks;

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

on_both_providers! {
    past:
        it_writes_into_a_layer_an_effect_waits_for_on_a_volatile_replica,
        it_writes_into_a_layer_an_effect_waits_for_on_a_filesystem_replica;
}
