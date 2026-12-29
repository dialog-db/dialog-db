// A test for the module `tests` of `hitchhiker.rs`. Read RANGE_NODES as a larger number for it.
    /// R13: random writes, taken back and written again, through trees whose
    /// buffers hold few, so that a key has writes at many depths. Each look-up
    /// answers as a plain map does, in memory, as stored, and through the
    /// persistent tree; and reading ahead reads what the look-ups read, once.
    #[dialog_common::test]
    async fn zz_looks_up_as_a_plain_map_does() -> Result<()> {
        let of = |name: &str, or: u64| std::env::var(name).ok().map_or(or, |s| s.parse().unwrap());
        let (first, runs) = (of("FIRST", 0), of("RUNS", 40));
        let (mut looked, mut spared, mut deepest) = (0usize, 0usize, 0usize);
        for seed in first..first + runs {
            let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
            let mut roll = |below: u64| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                (state.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 33) % below
            };
            let blocks = ObservingBlocks::new();
            let mut delta = Delta::zero();
            let manifest = Manifest { max_segment: 120 + 40 * roll(4) as u32, frame_ceiling_factor: 0, ..Manifest::default() };
            let keys = 300 + roll(2500) as u32;
            let mut edit = TransientTree::<[u8; 4], Vec<u8>>::empty_with_manifest(crate::helpers::test_subject(), manifest);
            let mut model = std::collections::BTreeMap::<u32, Vec<u8>>::new();
            for key in (0..keys).step_by(2) {
                edit = edit.insert(key.to_be_bytes(), vec![1; 4], &blocks).await?;
                model.insert(key, vec![1; 4]);
            }
            let mut tree = edit.persist(&mut delta)?;
            blocks.flush(&mut delta);
            let buffer = 2 + roll(12) as usize;
            for turn in 0..4 + roll(5) {
                let mut live = HitchhikerTree::open(&tree).with_op_buf_size(buffer);
                for at in 0..5 + roll(60) {
                    // Some keys are written again and again.
                    let key = if roll(3) == 0 { roll(12) as u32 * 7 } else { roll(keys as u64) as u32 };
                    if roll(5) < 2 {
                        live = live.delete_deferred(key.to_be_bytes(), &blocks).await?;
                        model.remove(&key);
                    } else {
                        let value = vec![turn as u8, at as u8, key as u8, 9];
                        live = live.insert_deferred(key.to_be_bytes(), value.clone(), &blocks).await?;
                        model.insert(key, value);
                    }
                    if roll(4) == 0 {
                        live = live.settle(&blocks).await?;
                    }
                }
                let root = live.persist(&mut delta)?;
                blocks.flush(&mut delta);
                tree = PersistentTree::seal(tree.reading().clone(), root);
                // Points, some written and some not, and ranges between them.
                let mut ranges = Vec::new();
                for _ in 0..30 {
                    let from = if roll(3) == 0 { roll(12) as u32 * 7 } else { roll(keys as u64) as u32 };
                    let to = if roll(3) == 0 { from + roll(12) as u32 } else { from };
                    ranges.push((from.to_be_bytes(), to.to_be_bytes()));
                }
                let mut logs = Vec::new();
                for ahead in [false, true] {
                    // Over the stored root, and with writes in memory above it.
                    let storage = Holding::new(&blocks);
                    blocks.reset();
                    let live = HitchhikerTree::open(&PersistentTree::<[u8; 4], Vec<u8>>::seal(crate::Reading::new(crate::helpers::test_subject()), tree.root().clone()));
                    if ahead {
                        live.open_ahead(&ranges, &storage).await;
                    }
                    let opened = blocks.read_log().len();
                    for (from, to) in &ranges {
                        let (a, z) = (u32::from_be_bytes(*from), u32::from_be_bytes(*to));
                        let found = look_up(&live, *from, *to, &storage).await?;
                        let held: Vec<_> = model.range(a..=z).map(|(_, v)| v.clone()).collect();
                        assert_eq!(found, held, "seed {seed}, turn {turn}, {a} to {z}");
                        looked += 1;
                    }
                    let mut log = blocks.read_log();
                    if ahead {
                        assert_eq!(log.len(), opened, "seed {seed}, turn {turn}: the look-ups read nothing more");
                    }
                    log.sort();
                    logs.push(log);
                }
                for (from, to) in &ranges {
                    if from == to {
                        assert_eq!(tree.get(from, &blocks).await?.as_ref(), model.get(&u32::from_be_bytes(*from)), "seed {seed}: the persistent read");
                    }
                }
                deepest = deepest.max(logs[0].len());
                assert_eq!(logs[0], logs[1], "seed {seed}, turn {turn}: ahead reads the same nodes");
                spared += logs[0].len();
            }
        }
        println!("R13 {runs} programs from {first}: {looked} look-ups as the map has them, {spared} nodes read, at most {deepest} in one");
        Ok(())
    }

