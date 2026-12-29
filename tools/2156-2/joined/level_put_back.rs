// R15, a test for the end of dialog-capability/src/identity/format_tests.rs.
// AT names the file that holds the head at the remote after pushed_by_0.5.0.sh
// (shared/vault/memory/branch/main/revision), OWN the pushing replica's own.
/// R15: heads this release minted, as 0.5.0 wrote them at a remote (`AT`, a
/// file) and as the replica holds them (`OWN`).
#[test]
fn zz_a_head_0_5_0_copied_verifies_with_its_level_put_back() {
    let (Ok(at), Ok(own)) = (std::env::var("AT"), std::env::var("OWN")) else { return };
    let read = |path: &str| -> Revision { serde_ipld_dagcbor::from_slice(&std::fs::read(path).unwrap()).unwrap() };
    let (at, own) = (read(&at), read(&own));
    println!("R15 at the remote: level {:?}, verifies {:?}", at.format.level(), at.verify().is_ok());
    println!("R15 the replica's own: level {:?}, verifies {:?}", own.format.level(), own.verify().is_ok());
    let restored = |head: &Revision, level| { let mut head = head.clone(); head.format = Fields::at_level(level); head };
    for level in [1, 2] {
        let head = restored(&at, level);
        println!("R15 level {level} put back: verifies {}, the same as its own {}", head.verify().is_ok(), head == own);
    }
    // Anything else changed: refused, with the level put back or not.
    let mut kinds = 0;
    let mut other = |what: &str, change: &dyn Fn(&mut Revision)| {
        let mut head = at.clone();
        change(&mut head);
        let taken = head != at && (head.verify().is_ok() || restored(&head, 1).verify().is_ok());
        println!("R15 {what} changed: taken {taken}");
        assert!(!taken, "{what}");
        kinds += 1;
    };
    other("tree", &|head| { let mut hash = *head.tree.hash(); hash[3] ^= 1; head.tree = TreeReference::from(hash); });
    other("edition", &|head| head.edition = Edition::new(head.edition.value() + 1));
    other("count", &|head| head.count = head.count.map(|count| count + 1));
    other("count left out", &|head| head.count = None);
    other("region", &|head| head.region = !head.region);
    other("issuer", &|head| head.issuer = did_of(&key(9)));
    other("branch", &|head| head.branch = "branch:other".parse().unwrap());
    let bytes = at.signature.len();
    for bit in 0..bytes * 8 {
        let mut head = at.clone();
        head.signature[bit / 8] ^= 1 << (bit % 8);
        assert!(head.verify().is_err() && restored(&head, 1).verify().is_err(), "bit {bit}");
    }
    println!("R15 {kinds} fields and each of {} bits of the signature: none taken", bytes * 8);
    // A head 0.5.0 signed itself is not one with a level.
    for own in [COUNTED_BY_0_5_0, INLINE_BY_0_5_0] {
        let head: Revision = serde_ipld_dagcbor::from_slice(&unhex(own)).unwrap();
        println!("R15 one 0.5.0 signed: as it is {}, with a level put on {}", head.verify().is_ok(), restored(&head, 1).verify().is_ok());
    }
}
