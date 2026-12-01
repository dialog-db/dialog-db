# What normalization does to an entity

`Entity::from_str` on main `65ea77b55`, 2026-12-01, through
[`probes/er_normalize.rs`](probes/er_normalize.rs) (run as an example of
`dialog-capability`); the raw output is
[`normalization-raw.txt`](normalization-raw.txt).

| input | stored as | what happened |
|---|---|---|
| `user:alice` | unchanged | |
| `USER:alice`, `User:Alice` | `user:alice`, `user:Alice` | scheme lowercased, the rest kept |
| `http://Example.COM/a/../b` | `http://example.com/b` | host lowercased, dot segments removed |
| `HTTPS://example.com:443/x` | `https://example.com/x` | default port dropped |
| `https://example.com` | `https://example.com/` | empty path made `/` |
| `http:foo` | `http://foo/` | a special scheme gains an authority |
| `https:example.com` | `https://example.com/` | the same |
| `file:foo` | `file:///foo` | the same, for `file` |
| `ws://h/a/./b` | `ws://h/a/b` | dot segment removed |
| `user:é` | `user:%C3%A9` | non-ASCII percent-encoded (7 → 11 bytes) |
| `did:web:Example.COM` | unchanged | not lowercased: `did` is not a special scheme |
| `urn:uuid:F81D4FAE-…` | unchanged | not lowercased, though a UUID is case-insensitive |
| `http:` | refused | special scheme, empty host |
| `user:a b` | refused | whitespace |
| `a`, empty | refused | no scheme |
| `x:y#frag`, `x:y?q=1` | unchanged | a fragment and a query are part of the entity |

So one thing can have two entities (`did:web:Example.COM` and
`did:web:example.com`; two spellings of one UUID), two inputs can become
one entity (`http:foo` and `http://foo/`), and what was written is not
always what is read back. The rules are the WHATWG URL standard's, chosen
for browsers, and they differ between the six special schemes and every
other.

The stored form is checked on every read (`Uri::check_stored`): a byte
scan proves an opaque non-special URI canonical
(`is_provably_canonical`), and anything else is parsed again and compared
with its own rendering. Every entity in the perf datasets takes the scan;
none reaches the parser (the `url parse` column of
[cost](cost.md) is 0 in every scenario).
