use dialog_capability::identity::Entity;
use std::str::FromStr;
fn main() {
    let cases = [
        "user:alice", "USER:alice", "User:Alice", "did:key:z6MkhaXgBZDvotDkL5257faiztiGiC2QtKLGpbnnEGta2doK",
        "did:web:Example.COM", "did:web:example.com%3A8080", "urn:uuid:F81D4FAE-7DEC-11D0-A765-00A0C91E6BF6",
        "http://Example.COM/a/../b", "HTTPS://example.com:443/x", "https://example.com", "http://example.com/%7Euser",
        "file:foo", "file:///tmp/x", "file://host/x", "ws://h/a/./b", "http:", "http:foo", "https:example.com",
        "user:a b", "user:a%20b", "user:é", "mailto:A@B.com", "tag:example.com,2026:x", "x:y#frag", "x:y?q=1",
        "a", "", "node:abc", "id:", "id:/abs", "id://authority/x",
    ];
    for c in cases {
        match Entity::from_str(c) {
            Ok(e) if e.as_str() == c => println!("{c:?} -> unchanged ({} bytes)", c.len()),
            Ok(e) => println!("{c:?} -> {:?} ({} -> {} bytes)", e.as_str(), c.len(), e.as_str().len()),
            Err(err) => println!("{c:?} -> refused: {err}"),
        }
    }
}
