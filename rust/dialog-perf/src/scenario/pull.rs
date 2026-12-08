//! A pull that merges: two branches of one history that each committed
//! since they last agreed. The merged tree is stitched from ranges of the
//! two, so this is what a stitch costs, seam by seam.
// Measures the one-shot `.commit().publish().perform(..)` the gates were
// recorded with; moving it to `Branch::transact` is the maintainer's call.
#![allow(deprecated)]

use std::future::Future;
use std::pin::Pin;

use anyhow::Result;
use dialog_corpus::Cardinality;
use dialog_query::query::Output as _;
use dialog_repository::Branch;

use super::{Outcome, Prepared, seed_stuff, stuff_name};
use crate::env::{Env, assert_all, entity, fact, query, text};

/// How many bands of entities the population is cut into. The two
/// branches rewrite names in alternate bands, so each band's stretch of
/// the tree changed on one side only and the stitch takes it whole.
const BANDS: usize = 20;

/// How many entities of a band its branch rewrites.
const PER_BAND: usize = 4;

struct Merge {
    env: Env,
    other: Branch,
    size: usize,
}

/// The entities the branch of `parity` (0 or 1) rewrites: the first
/// `PER_BAND` of every other band.
fn rewritten(size: usize, parity: usize) -> impl Iterator<Item = usize> {
    let band = (size / BANDS).max(PER_BAND);
    (0..BANDS)
        .filter(move |at| at % 2 == parity)
        .flat_map(move |at| (0..PER_BAND).map(move |offset| at * band + offset))
        .filter(move |index| *index < size)
}

impl Prepared for Merge {
    fn env(&self) -> &Env {
        &self.env
    }

    fn measure<'a>(&'a mut self) -> Pin<Box<dyn Future<Output = Result<Outcome>> + 'a>> {
        Box::pin(async move {
            // Both branches committed since they agreed, so the pull
            // merges: it finds the spans each side changed and stitches
            // the merged tree from ranges of the two. Every band boundary
            // is a seam, and at this size some seams fall inside a leaf
            // run the frame ceiling split.
            self.env
                .branch
                .pull(dialog_repository::Download::MinimalRanges)
                .from(&self.other)
                .perform(&self.env.operator)
                .await?;
            // One name each side rewrote, read through the merged tree.
            let mut rows = 0u64;
            for parity in [0, 1] {
                if let Some(index) = rewritten(self.size, parity).next() {
                    rows += self
                        .env
                        .branch
                        .select(query(
                            &stuff_name(),
                            &["name"],
                            Some(&entity("stuff", index)),
                        ))
                        .perform(&self.env.operator)
                        .try_vec()
                        .await?
                        .len() as u64;
                }
            }
            Ok(Outcome::from([("rows".into(), rows)]))
        })
    }
}

/// `pull-merge`: `size` entities, adopted by a second branch; then each
/// branch rewrites the names of a few entities in alternate bands of the
/// population, the caches are let go of, and the scenario branch pulls
/// the other.
pub async fn merge(size: usize) -> Result<Box<dyn Prepared>> {
    let env = Env::open().await?;
    seed_stuff(&env, size, Cardinality::One).await?;
    let other = env.branch("other").await?;
    other
        .pull(dialog_repository::Download::MinimalRanges)
        .from(&env.branch)
        .perform(&env.operator)
        .await?;

    let renamed = |parity: usize, side: &'static str| {
        assert_all(
            rewritten(size, parity).map(move |index| {
                fact(
                    &entity("stuff", index),
                    "stuff/name",
                    text(format!("{side}-{index}")),
                )
            }),
            Cardinality::One,
        )
    };
    env.commit(renamed(0, "ours")).await?;
    other
        .transaction()
        .integrate(renamed(1, "theirs"))
        .commit()
        .publish()
        .perform(&env.operator)
        .await?;
    env.forget();
    Ok(Box::new(Merge { env, other, size }))
}
