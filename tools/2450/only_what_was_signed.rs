// A test for the tests of dialog-capability/src/identity/revision.rs.
    /// R16: random edits of the bytes of heads without their format. What reads
    /// is a head somebody signed, whole, or it is refused.
    #[test]
    fn zz_reads_only_what_was_signed() {
        let mut seed = 0x9E37_79B9_7F4A_7C15u64;
        let mut next = move |below: usize| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed >> 16) as usize % below
        };
        let unknown = {
            let mut bytes = Fields::at_level(1).as_bytes().to_vec();
            bytes.extend([2, 1, 1]);
            Fields::from_bytes(bytes)
        };
        let signed: Vec<Revision> = [Fields::default(), Fields::at_level(1), Fields::at_level(2), Fields::at_level(3), unknown]
            .into_iter()
            .map(|format| signed_head(&key(1), move |head| head.format = format))
            .collect();
        for head in &signed {
            let sent = Revision { format: Fields::default(), ..head.clone() };
            let whole = Revision::read(&serde_ipld_dagcbor::to_vec(head).unwrap());
            let bare = Revision::read(&serde_ipld_dagcbor::to_vec(&sent).unwrap());
            println!("R16 fields {:?}: whole {:?}; without them {:?}", head.format.as_bytes(),
                whole.map(|read| read == *head), bare.map(|read| read == *head).map_err(|error| (error.is_other_release(), error)));
        }
        let (mut same, mut refused) = (0, 0);
        for round in 0..200_000 {
            let head = &signed[next(signed.len())];
            let sent = Revision { format: Fields::default(), ..head.clone() };
            let mut bytes = serde_ipld_dagcbor::to_vec(&sent).unwrap();
            for _ in 0..1 + next(3) {
                let at = next(bytes.len());
                match next(4) {
                    0 => bytes[at] ^= 1 << next(8),
                    1 => bytes[at] = next(256) as u8,
                    2 => { bytes.remove(at); }
                    _ => bytes.insert(at, next(256) as u8),
                }
            }
            match Revision::read(&bytes) {
                Ok(read) => {
                    assert!(signed.contains(&read), "round {round}: {read:?}");
                    same += 1;
                }
                Err(_) => refused += 1,
            }
        }
        println!("R16 edits: {same} read as a head that was signed, {refused} refused");
    }

