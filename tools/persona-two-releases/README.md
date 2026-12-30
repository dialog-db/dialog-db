# The persona's vault, by two releases in turn (#2035)

`zz_persona.rs` is one test for both releases. Put it in
`rust/dialog-remote-fs/tests` of a checkout of each, and add the `rename` it
calls at its end:

- v0.5.1: `async fn rename(_: &Peer<NativeSpace>) -> Result<String> { Ok("not in this release".into()) }`
- the other: one that calls `secrets::rename_root(peer.state(), "account", "persona", peer)`,
  which `feat/persona` had up to dba32439b.

Build each with `cargo test -p dialog-remote-fs --test zz_persona --no-run`, and
run the two binaries in turn with the same `OUT`, a directory, and `STEPS`:

    OUT=/tmp/a STEPS=onboard,space   zz_persona-0.5.1 --nocapture
    OUT=/tmp/a STEPS=rename          zz_persona-0.6   --nocapture
    OUT=/tmp/a STEPS=authority,space zz_persona-0.5.1 --nocapture

`onboard,space,authority` by v0.5.1 made `persona-0.5.1.json.zst`, the fixture
of `stored_persona.rs`: each file's path, with its bytes in hex.
