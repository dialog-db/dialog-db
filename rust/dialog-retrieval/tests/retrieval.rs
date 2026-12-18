use anyhow::Result;
use dialog_capability::{Subject, did};
use dialog_retrieval::{Id, Index, Passage, Probe, Profile};
use dialog_storage::provider::Volatile;
use rand::{Rng, SeedableRng, rngs::StdRng, seq::SliceRandom};
use std::collections::BTreeMap;

fn catalog() -> dialog_effects::archive::prelude::CatalogScope {
    dialog_effects::archive::prelude::ArchiveScope::new(Subject::from(did!("key:zRetrieval")))
        .index()
}
fn profile() -> Profile {
    Profile {
        model: [17; 32],
        dimensions: 4,
    }
}
fn passage(text: &str, v: [i16; 4]) -> Option<Passage> {
    Some(Passage {
        text: text.into(),
        vector: v.to_vec(),
    })
}
type Batch = BTreeMap<Id, Option<Passage>>;

fn corpus(seed: u64, n: Id) -> Batch {
    let mut rng = StdRng::seed_from_u64(seed);
    (0..n)
        .map(|i| {
            let v = if i % 7 == 0 { [0; 4] } else { rng.r#gen() };
            (
                i,
                passage(
                    &format!("Shared café token{} {}", i % 5, rng.r#gen::<u16>()),
                    v,
                ),
            )
        })
        .collect()
}

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

#[dialog_common::test]
async fn independent_peers_converge_after_reordered_batches_edits_and_deletes() -> Result<()> {
    for seed in 0..16 {
        let a = Volatile::new();
        let b = Volatile::new();
        let docs = corpus(seed, 32);
        let clean = Index::new(catalog())
            .apply(&a, profile(), docs.clone())
            .await?;
        let mut rng = StdRng::seed_from_u64(seed);
        let mut shuffled: Vec<_> = docs.clone().into_iter().collect();
        shuffled.shuffle(&mut rng);
        let mut peer = Index::new(catalog())
            .apply(&b, profile(), corpus(seed + 100, 35))
            .await?;
        let before = peer.root().clone();
        for group in shuffled.chunks(rng.gen_range(1..=9)) {
            peer = peer
                .apply(&b, profile(), group.iter().cloned().collect())
                .await?;
        }
        peer = peer
            .apply(&b, profile(), (32..35).map(|i| (i, None)).collect())
            .await?;
        assert_eq!(clean.root(), peer.root(), "seed {seed}");
        assert_ne!(&before, peer.root());
        let previous = Index::open(catalog(), before);
        assert!(previous.passage(&b, 34).await?.is_some());
        assert!(peer.passage(&b, 34).await?.is_none());
        let probe = Probe::Beam {
            width: 3,
            candidates: 10,
        };
        let query = [i16::MAX, i16::MIN, 0, 1];
        assert_eq!(
            clean.hybrid(&a, "café token1", &query, probe, 5).await?,
            peer.hybrid(&b, "café token1", &query, probe, 5).await?
        );
        let empty = peer
            .apply(&b, profile(), docs.keys().map(|&i| (i, None)).collect())
            .await?;
        assert_eq!(empty.root(), Index::new(catalog()).root());
    }
    Ok(())
}

#[dialog_common::test]
async fn disjoint_branches_commute_and_replay_is_idempotent() -> Result<()> {
    let env = Volatile::new();
    let base = Index::new(catalog())
        .apply(&env, profile(), corpus(1, 50))
        .await?;
    let (left, right): (Batch, Batch) = corpus(2, 80).into_iter().partition(|(id, _)| id % 2 == 0);
    let a = base
        .apply(&env, profile(), left.clone())
        .await?
        .apply(&env, profile(), right.clone())
        .await?;
    let b = base
        .apply(&env, profile(), right)
        .await?
        .apply(&env, profile(), left.clone())
        .await?;
    assert_eq!(a.root(), b.root());
    assert_eq!(a.root(), a.apply(&env, profile(), left).await?.root());
    Ok(())
}

#[dialog_common::test]
async fn phrase_positions_retractions_and_profile_guards() -> Result<()> {
    let env = Volatile::new();
    let docs = Batch::from([
        (1, passage("first local first", [1; 4])),
        (2, passage("first first local", [2; 4])),
    ]);
    let index = Index::new(catalog()).apply(&env, profile(), docs).await?;
    assert_eq!(index.lexical(&env, "LOCAL first", 2).await?[0].0, 1);
    assert_eq!(index.lexical(&env, "first first", 2).await?[0].0, 2);
    let edit = Batch::from([(1, None), (2, passage("café", [2; 4]))]);
    let next = index.apply(&env, profile(), edit).await?;
    assert!(next.lexical(&env, "first", 10).await?.is_empty());
    assert_eq!(next.lexical(&env, "CAFÉ", 10).await?[0].0, 2);
    assert!(next.nearest(&env, &[0], Probe::Exact, 1).await.is_err());
    assert!(
        next.apply(
            &env,
            Profile {
                model: [2; 32],
                ..profile()
            },
            Batch::new()
        )
        .await
        .is_err()
    );
    Ok(())
}

#[dialog_common::test]
async fn beam_recall_against_independent_exact_scan() -> Result<()> {
    let env = Volatile::new();
    let index = Index::new(catalog())
        .apply(&env, profile(), corpus(77, 256))
        .await?;
    let mut rng = StdRng::seed_from_u64(441);
    let mut found = 0;
    for _ in 0..24 {
        let query: [i16; 4] = rng.r#gen();
        let exact = index.nearest(&env, &query, Probe::Exact, 10).await?;
        let all = index
            .nearest(
                &env,
                &query,
                Probe::Beam {
                    width: 256,
                    candidates: 256,
                },
                10,
            )
            .await?;
        assert_eq!(all, exact);
        let approx = index
            .nearest(
                &env,
                &query,
                Probe::Beam {
                    width: 8,
                    candidates: 32,
                },
                10,
            )
            .await?;
        found += approx.iter().filter(|hit| exact.contains(hit)).count();
    }
    eprintln!("Synthetic Recall@10: {found}/240");
    assert!(found >= 192);
    Ok(())
}

#[dialog_common::test]
async fn each_incremental_root_matches_a_fresh_build() -> Result<()> {
    let local = Volatile::new();
    let remote = Volatile::new();
    let mut incremental = Index::new(catalog());
    let other = Subject::from(did!("key:zRemote"));
    let mut state = Batch::new();
    let mut rng = StdRng::seed_from_u64(736);
    let mut ids: Vec<_> = (0..48).collect();
    ids.shuffle(&mut rng);
    // Include exact ties, points that collapse to one quantized code,
    // individual insertions, changes of partition, and retractions.
    for (step, id) in ids
        .iter()
        .chain(ids.iter().rev())
        .chain(ids.iter())
        .copied()
        .enumerate()
    {
        let value = match step / ids.len() {
            0 => passage("duplicate", [0; 4]),
            1 => passage("updated", if id % 3 == 0 { [1; 4] } else { rng.r#gen() }),
            _ => None,
        };
        if value.is_some() {
            state.insert(id, value.clone());
        } else {
            state.remove(&id);
        }
        incremental = incremental
            .apply(&local, profile(), Batch::from([(id, value)]))
            .await?;
        let fresh = Index::new(other.clone())
            .apply(&remote, profile(), state.clone())
            .await?;
        assert_eq!(incremental.root(), fresh.root(), "step {step} id {id}");
    }
    Ok(())
}

#[dialog_common::test]
async fn reranking_recovers_quantization_ties_and_handles_extremes() -> Result<()> {
    let env = Volatile::new();
    let docs = Batch::from([
        (0, passage("", [1; 4])),
        (1, passage("", [222; 4])),
        (Id::MAX, passage("", [i16::MIN; 4])),
    ]);
    let index = Index::new(catalog()).apply(&env, profile(), docs).await?;
    let wide = Probe::Beam {
        width: 10,
        candidates: 10,
    };
    assert_eq!(index.nearest(&env, &[222; 4], wide, 1).await?, vec![(1, 0)]);
    assert_eq!(
        index.nearest(&env, &[i16::MAX; 4], wide, 3).await?[2],
        (Id::MAX, 4 * 65535_u64.pow(2))
    );
    assert!(index.lexical(&env, "anything", 10).await?.is_empty());
    Ok(())
}

#[dialog_common::test]
async fn lexical_only_peers_reopen_and_converge_after_editing() -> Result<()> {
    let a = Volatile::new();
    let b = Volatile::new();
    let profile = || Profile {
        model: [0; 32],
        dimensions: 0,
    };
    let text = |s: &str| {
        Some(Passage {
            text: s.into(),
            vector: vec![],
        })
    };
    let index = Index::new(catalog())
        .apply(
            &a,
            profile(),
            BTreeMap::from([
                (1, text("outdated annotation")),
                (2, text("search this space")),
            ]),
        )
        .await?;
    let updated = Index::open(catalog(), index.root().clone())
        .apply(
            &a,
            profile(),
            BTreeMap::from([(1, text("search engine")), (2, None)]),
        )
        .await?;
    let rebuilt = Index::new(catalog())
        .apply(&b, profile(), BTreeMap::from([(1, text("search engine"))]))
        .await?;
    assert_eq!(updated.root(), rebuilt.root());
    assert!(updated.lexical(&a, "outdated space", 10).await?.is_empty());
    assert_eq!(updated.lexical(&a, "search engine", 10).await?[0].0, 1);
    Ok(())
}

#[dialog_common::test]
async fn page_similarity_rewards_topic_overlap_and_skips_one_word_hits() -> Result<()> {
    let db = Volatile::new();
    let docs = BTreeMap::from([
        (1, passage("Replication of immutable storage", [0; 4])),
        (2, passage("Storage for the home", [0; 4])),
        (3, passage("The home and more", [0; 4])),
    ]);
    let index = Index::new(catalog()).apply(&db, profile(), docs).await?;
    let keywords =
        dialog_retrieval::page_keywords("Immutable storage", "The replication and storage of data");
    let hits = index.similar(&db, &keywords, 5).await?;
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].0, 1);
    assert!(index.similar(&db, "storage", 5).await?.is_empty());
    assert_eq!(index.lexical(&db, "storage", 5).await?.len(), 2);
    Ok(())
}

#[dialog_common::test]
async fn similarity_learns_boilerplate_from_postings() -> Result<()> {
    let db = Volatile::new();
    let docs = BTreeMap::from([
        (1, passage("Accueil connexion privacy cookies", [0; 4])),
        (2, passage("Accueil connexion bibliothèque", [0; 4])),
        (3, passage("Accueil connexion conférences", [0; 4])),
        (4, passage("Accueil connexion jardinage", [0; 4])),
    ]);
    let index = Index::new(catalog()).apply(&db, profile(), docs).await?;
    let query = dialog_retrieval::page_keywords("Privacy", "Accueil connexion cookies");
    let hits = index.similar(&db, &query, 4).await?;
    assert_eq!(hits.iter().map(|h| h.0).collect::<Vec<_>>(), [1]);
    assert_eq!(index.lexical(&db, "accueil connexion", 4).await?.len(), 4);
    Ok(())
}
