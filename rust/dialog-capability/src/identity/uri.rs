use std::{
    fmt::{Display, Formatter, Result as FmtResult},
    hash::{Hash, Hasher},
    io,
    io::Write,
    ops::Deref,
    str::FromStr,
};

use serde::{Deserialize, Serialize, de::Error as _};
use url::Url;

use base58::ToBase58;
use ed25519_dalek::SigningKey;

use super::{ENTITY_LENGTH, IdentityError};
use dialog_common::Blake3Hash;
use dialog_common::random;

/// A [`Uri`] is a helper type that helps validate and reliably convert between
/// plain string URIs (which typically represent an [`Entity`]) and their other
/// representations such as their byte representation when used as a component
/// of an index key.
///
/// Internally this holds the NORMALIZED string form: parsing goes through
/// [`url::Url`] once at every ingest boundary ([`FromStr`], deserialization),
/// and what is stored is the parser's normalized rendering. Strings read back
/// out of the index are exactly these normalized renderings, so the read path
/// admits them via [`from_stored`](Uri::from_stored), which verifies they are
/// canonical (parse + equality with the parse's own rendering) and adopts the
/// stored string without re-rendering it. A stored string that fails that
/// check is a corrupt or foreign-written entry; it is rejected as
/// [`CorruptEntry`](IdentityError::CorruptEntry) so readers can ignore
/// the row. Either way a [`Uri`] holds a valid canonical URI by construction.
#[derive(Serialize, Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(transparent)]
pub struct Uri(Box<str>);

/// A string [`Uri::check_stored`] admitted: a URI in its canonical
/// rendering, holding no whitespace or control character. Only that check
/// makes one, so a [`Uri`] adopted from it through [`Uri::from_checked`]
/// is one this dialog would write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Checked<'a>(&'a str);

impl<'a> Checked<'a> {
    /// The checked string.
    pub fn as_str(&self) -> &'a str {
        self.0
    }
}

impl Hash for Uri {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.hash(state);
    }
}

impl<'de> Deserialize<'de> for Uri {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        // Deserialization is an ingest boundary: the bytes may come from
        // anywhere, so they get the full parse-and-normalize treatment.
        let s = String::deserialize(deserializer)?;
        s.parse().map_err(D::Error::custom)
    }
}

impl Uri {
    /// Generate a globally unique URI. The raw format will be an ed25519 DID
    /// Key.
    pub fn unique() -> Result<Self, IdentityError> {
        const PREFIX: &str = "z6Mk";

        // Through `dialog_common::random::identifier` on every target: the
        // system's source (on WASI, that of the target's own WASI version),
        // which a harness that seeds its thread replays.
        let signing_key = {
            let mut seed = [0u8; 32];
            random::identifier(&mut seed)
                .map_err(|error| IdentityError::InvalidEntity(format!("{error}")))?;
            SigningKey::from_bytes(&seed)
        };

        let key = [
            PREFIX,
            signing_key
                .verifying_key()
                .as_bytes()
                .as_ref()
                .to_base58()
                .as_str(),
        ]
        .concat();

        format!("did:key:{key}")
            .parse()
            .map_err(|error| IdentityError::InvalidEntity(format!("{error}")))
    }

    /// Builds a [`Uri`] from a string read back out of the index, validating
    /// that it is a URI in CANONICAL form: it parses as a [`url::Url`] and it
    /// is exactly the parser's own rendering of itself.
    ///
    /// Every entity string this crate writes into the index is the normalized
    /// rendering of a parsed [`url::Url`] ([`FromStr`] or deserialization
    /// stores nothing else), so for our own data the canonicality check always
    /// passes and the stored string is adopted as-is — no re-render, no second
    /// allocation. A string that fails either check did not come from this
    /// writer: the entry is corrupt or foreign, and the error is
    /// [`CorruptEntry`](IdentityError::CorruptEntry) so scan paths can
    /// ignore the row rather than fail the query. An [`Entity`](crate::Entity)
    /// therefore holds a valid canonical URI by construction on every path,
    /// stored reads included.
    pub fn from_stored(s: &str) -> Result<Self, IdentityError> {
        Ok(Self::from_checked(Self::check_stored(s)?))
    }

    /// Checks that `s` is what this dialog writes and so reads back as
    /// stored: a URI in its canonical rendering, holding no whitespace or
    /// control character. A canonical rendering can still hold those in an
    /// opaque path (`user:a b`), which a parse refuses, so they are refused
    /// here too: no string this check admits is one a write could not
    /// store. A string it refuses is a corrupt or foreign-written entry,
    /// [`CorruptEntry`](IdentityError::CorruptEntry).
    ///
    /// The [`Checked`] it returns is the only way to adopt `s` without
    /// checking it again, through [`Self::from_checked`]: a reader that only
    /// hands the stored string on (an answer's encoder) validates the row
    /// without allocating, and one that builds the [`Uri`] does so once.
    pub fn check_stored(s: &str) -> Result<Checked<'_>, IdentityError> {
        // A label is adopted as written, as a parse of it would be: it
        // never reaches `url`. Text in a label's shape that breaks its
        // grammar was not written by this dialog.
        if label_shaped(s) {
            return if is_label(s) {
                Ok(Checked(s))
            } else {
                Err(IdentityError::CorruptEntry(format!(
                    "stored entity is in a label's shape but is no label: {s:?}"
                )))
            };
        }
        // The cheap proof first: for the common entity shapes (did:key,
        // user:, blob: — opaque-path non-special URIs) canonicality is
        // PROVEN by a single byte scan, whose bytes exclude whitespace and
        // controls. Everything else takes the real parse below.
        if is_provably_canonical(s) {
            return Ok(Checked(s));
        }
        if s.chars().any(|c| c.is_ascii_whitespace() || c.is_control()) {
            return Err(IdentityError::CorruptEntry(format!(
                "stored entity holds whitespace or a control character: {s:?}"
            )));
        }
        let url: Url = s.parse().map_err(|error| {
            IdentityError::CorruptEntry(format!("stored entity is not a URI: {error}"))
        })?;
        if url.as_str() != s {
            return Err(IdentityError::CorruptEntry(format!(
                "stored entity is not a canonical URI rendering: {s:?}"
            )));
        }
        Ok(Checked(s))
    }

    /// Adopts the string [`Self::check_stored`] admitted, without checking
    /// it again.
    pub fn from_checked(checked: Checked<'_>) -> Self {
        Self(checked.0.into())
    }

    /// The URI as its normalized string.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The label's name, `ns/name` or `name`, when this is a label:
    /// the text without its closing `:`.
    pub fn as_label(&self) -> Option<&str> {
        is_label(&self.0).then(|| &self.0[..self.0.len() - 1])
    }

    /// Convert this [`Uri`] to the byte representation expected for use as part
    /// of an index key.
    ///
    /// The layout is 64 bytes wide. The first 32 bytes contain the first 32 bytes
    /// of the UTF-8-encoded URI string; the last 32 bytes are the hash of any
    /// remaining bytes in the URI string (or else all zeroes).
    pub fn key_bytes(&self) -> Result<[u8; ENTITY_LENGTH], IdentityError> {
        let format = |bytes: &[u8]| {
            let mut key_bytes = [0u8; 64];

            if let Some((l, r)) = bytes.split_at_checked(32) {
                let rest = *Blake3Hash::hash(r).as_bytes();

                key_bytes[0..32].as_mut().write_all(l)?;
                key_bytes[32..64].as_mut().write_all(rest.as_ref())?;
            } else {
                key_bytes[0..32].as_mut().write_all(bytes)?;
            }

            Ok(key_bytes) as Result<[u8; 64], io::Error>
        };

        format(self.0.as_bytes()).map_err(|error| {
            IdentityError::InvalidEntity(format!("Could not format as key bytes: {error}"))
        })
    }
}

/// Whether `s` is in a label's shape: exactly one `:`, and it is the last
/// character. Such text is a label or nothing; it is never handed to
/// `url`.
pub(crate) fn label_shaped(s: &str) -> bool {
    s.ends_with(':') && s.bytes().filter(|&b| b == b':').count() == 1
}

/// Whether `s` is a label: `name:` or `ns/name:`, read without `url`.
///
/// A label is what edn calls a keyword, and its grammar is edn's keyword's
/// with one rule removed: `ns` and `name` are each one or more of the ASCII
/// alphanumerics and `* + ! - _ ' ? < > = .`, neither starts with a digit,
/// at most one `/` separates them, and no `:` is inside (edn allows `:`
/// within a name; a label here has exactly one `:`, its last character). Case is kept. A label sits beside URIs in
/// one entity range: its bytes are what a scheme-only URI's are, so a
/// scheme-only URI an earlier release stored (`done:`) is the label
/// `done`.
///
/// A label is kept out of [`is_provably_canonical`] on purpose: that
/// proof claims `url` renders its input unchanged, which is false for a
/// label (`url` lowercases `Foo:` and rewrites `file:` to `file:///`).
/// Every site that consults the proof consults this beside it.
pub(crate) fn is_label(s: &str) -> bool {
    let Some(name) = s.strip_suffix(':') else {
        return false;
    };
    is_label_name(name)
}

/// Whether `name` is a label's name, `name` or `ns/name` (see
/// [`is_label`]).
pub(crate) fn is_label_name(name: &str) -> bool {
    let part = |part: &str| {
        let mut bytes = part.bytes();
        match bytes.next() {
            Some(first) if !first.is_ascii_digit() && LABEL[usize::from(first)] => {
                bytes.all(|byte| LABEL[usize::from(byte)])
            }
            _ => false,
        }
    };
    match name.split_once('/') {
        Some((namespace, name)) => part(namespace) && part(name),
        None => part(name),
    }
}

/// The bytes a label's `ns` and `name` may hold: ASCII alphanumerics and
/// `* + ! - _ ' ? < > = .`. Neither `/` nor `:` is among them.
static LABEL: [bool; 256] = {
    let mut table = [false; 256];
    let mut byte = 0;
    while byte < 256 {
        let b = byte as u8;
        table[byte] = b.is_ascii_alphanumeric()
            || matches!(
                b,
                b'*' | b'+' | b'!' | b'-' | b'_' | b'\'' | b'?' | b'<' | b'>' | b'=' | b'.'
            );
        byte += 1;
    }
    table
};

/// Proves — without parsing — that `url::Url::parse(s)` would succeed and
/// render exactly `s`, for a conservative subset of URIs: a lowercase
/// non-special scheme followed by a non-empty OPAQUE path (no leading `/`)
/// made of unreserved/sub-delim ASCII. For that subset the WHATWG parse is
/// the identity function:
///
/// - the scheme is already lowercase, so scheme normalization changes
///   nothing;
/// - the scheme is not special (`http`/`https`/`ws`/`wss`/`ftp`/`file`), so
///   no host/port/path normalization applies;
/// - the path does not start with `/`, so it parses as a cannot-be-a-base
///   opaque path, which the parser copies verbatim (percent-encoding only
///   C0 controls and non-ASCII — both excluded from the accepted alphabet);
/// - `%`, `?`, `#`, `\`, `[`, `]`, whitespace, and controls are all
///   excluded, so no percent-decoding, query/fragment, or stripping rules
///   can fire.
///
/// This covers the entity shapes this crate itself generates (`did:key:…`,
/// `user:…`, `asset:…`) at the cost of one byte scan; anything else — real
/// `https://` URLs included — simply returns `false` and the caller runs
/// the genuine parse. A `false` here is NEVER a verdict, only a fallback.
/// The equivalence claim is pinned against `url` itself by a generative
/// test below.
fn is_provably_canonical(s: &str) -> bool {
    let bytes = s.as_bytes();
    let Some(colon) = bytes.iter().position(|&b| b == b':') else {
        return false;
    };
    let (scheme, rest) = (&bytes[..colon], &bytes[colon + 1..]);
    let scheme_ok = match scheme.split_first() {
        Some((&first, tail)) => {
            first.is_ascii_lowercase()
                && tail.iter().all(|&b| {
                    b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'+' | b'.' | b'-')
                })
        }
        None => false,
    };
    if !scheme_ok
        || matches!(
            scheme,
            b"http" | b"https" | b"ws" | b"wss" | b"ftp" | b"file"
        )
    {
        return false;
    }
    // A leading `/` selects a hierarchical (non-opaque) path, where dot
    // segments collapse; `//` selects an authority. Only opaque paths are
    // provable, so both fall back.
    if rest.is_empty() || rest[0] == b'/' {
        return false;
    }
    rest.iter().all(|&b| OPAQUE[b as usize])
}

/// The bytes an opaque path may hold for its URI to be provably canonical:
/// ASCII alphanumerics and `:/.-_~+=@!$&'()*,;`. A table, so the check is a
/// load per byte: every stored entity is checked when it is read.
static OPAQUE: [bool; 256] = {
    let mut table = [false; 256];
    let mut byte = 0;
    while byte < 256 {
        let b = byte as u8;
        table[byte] = b.is_ascii_alphanumeric()
            || matches!(
                b,
                b':' | b'/'
                    | b'.'
                    | b'-'
                    | b'_'
                    | b'~'
                    | b'+'
                    | b'='
                    | b'@'
                    | b'!'
                    | b'$'
                    | b'&'
                    | b'\''
                    | b'('
                    | b')'
                    | b'*'
                    | b','
                    | b';'
            );
        byte += 1;
    }
    table
};

impl Display for Uri {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        f.write_str(&self.0)
    }
}

impl From<Uri> for String {
    fn from(value: Uri) -> Self {
        value.0.into()
    }
}

impl Deref for Uri {
    type Target = str;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl FromStr for Uri {
    type Err = IdentityError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        // Reject strings that only *look* URI-ish because they carry
        // whitespace. `url::Url::parse` is lenient: it silently strips
        // ASCII whitespace — spaces, tabs, and crucially `\r`/`\n` — and
        // lowercases the scheme, so an arbitrary text value like
        // `"Tonk-Prose-Version: 1\r\n…"` parses "successfully" into a
        // mangled URL (newlines gone, first token lowercased). Because
        // `Value` deserializes untagged and tries `Entity` before
        // `String`, that mangled parse would win and a plain multi-line
        // text value stored in an entity-less field would be corrupted.
        // A canonical URI never contains raw whitespace or control
        // characters, so their presence marks the value as text, not a
        // URI. (We deliberately don't require full round-trip stability:
        // `url` legitimately normalizes some real URLs, e.g. adding a
        // trailing slash to `https://host`, and those are valid entities.)
        if s.chars().any(|c| c.is_ascii_whitespace() || c.is_control()) {
            return Err(IdentityError::InvalidUri(format!(
                "URI must not contain whitespace or control characters: {s:?}"
            )));
        }
        // A label is taken as written, without `url`: its case is kept
        // and no scheme rule applies (`file:` stays `file:`, `http:` is
        // read). Text in its shape that breaks its grammar is refused here
        // rather than handed to `url`, which would read some of it as a
        // scheme-only URI.
        if label_shaped(s) {
            return if is_label(s) {
                Ok(Uri(s.into()))
            } else {
                Err(IdentityError::InvalidLabel(format!(
                    "{s:?} is in a label's shape (one `:`, last) but breaks its grammar"
                )))
            };
        }
        // A provably canonical input IS its own normalized rendering, so the
        // parse below would return it unchanged: skip it. Same proof (and
        // the same fallback) as the stored-read path in `from_stored`.
        if is_provably_canonical(s) {
            return Ok(Uri(s.into()));
        }
        // Parse plainly, with no memo. A memo here looks attractive (joins
        // re-parse the same entity per outer binding) but any bounded,
        // admit-on-miss cache inverts into pure overhead the moment a scan
        // materializes more DISTINCT entities than it can hold: every row
        // then pays the parse PLUS the memo's bookkeeping. Measured on the
        // query benches, a 4096-entry memo regressed 10k-row
        // scan-and-materialize by ~31% while buying joins only ~8% at
        // 1000 rows (their gains come from the engine, not this parse) —
        // and sieve eviction or second-sight admission only shrank, never
        // removed, the loss. (Strings coming back OUT of the index go
        // through `from_stored` instead, which validates canonicality
        // without re-rendering.)
        //
        // What is stored is the parser's normalized rendering, not the
        // input string — that is what makes `from_stored`'s canonicality
        // check exact: our own writes always pass it.
        //
        // The rendering is kept only if a read would adopt it as stored:
        // `url` does not render every input to a string its own parse
        // renders unchanged (`file://a/\H:#` renders `file://a/H:#`,
        // whose own parse renders otherwise). This is what makes every `Uri`,
        // and so every `Entity`, one a read takes back as stored, so a
        // write needs no check of its own.
        let url: Url = s
            .parse()
            .map_err(|error| IdentityError::InvalidUri(format!("{error}")))?;
        let rendering = String::from(url);
        if let Err(error) = Self::check_stored(&rendering) {
            return Err(IdentityError::InvalidUri(format!(
                "{s:?} renders as {rendering:?}, which does not read back: {error}"
            )));
        }
        Ok(Uri(rendering.into()))
    }
}

impl TryFrom<String> for Uri {
    type Error = IdentityError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        // A provably canonical string, or a label, is its own rendering,
        // as in `from_str`; owned, it becomes the URI without being copied.
        if is_provably_canonical(&value) || is_label(&value) {
            return Ok(Uri(value.into_boxed_str()));
        }
        value.parse()
    }
}

#[cfg(test)]
mod tests {
    use super::super::{Entity, IdentityError};
    use super::Uri;

    /// The canonicality prover accepts exactly the opaque non-special
    /// shapes it documents, and refuses everything whose WHATWG handling
    /// is non-trivial — including the hierarchical case the parser really
    /// does rewrite, proving the fallback matters.
    #[test]
    fn it_proves_only_opaque_non_special_shapes() {
        use super::is_provably_canonical;
        assert!(is_provably_canonical("did:key:z6MkExample"));
        assert!(is_provably_canonical("user:alice"));
        assert!(is_provably_canonical("blob:3vQB7B6MrGQZaxCuFg4oh"));
        assert!(is_provably_canonical("user:alice/profile"));
        // Not provable — each falls back to the real parse:
        assert!(!is_provably_canonical("https://google.com/")); // special scheme
        assert!(!is_provably_canonical("wss:x")); // special scheme
        assert!(!is_provably_canonical("a:/x")); // hierarchical path
        assert!(!is_provably_canonical("a://h")); // authority
        assert!(!is_provably_canonical("A:b")); // uppercase scheme
        assert!(!is_provably_canonical("a:%41")); // percent escape
        assert!(!is_provably_canonical("a:b c")); // whitespace
        assert!(!is_provably_canonical("a:")); // empty path
        assert!(!is_provably_canonical("noscheme"));
        // The refused hierarchical shape is genuinely rewritten by the
        // parser (dot segments collapse), so refusing it is load-bearing:
        let url: url::Url = "a:/b/../c".parse().expect("parses");
        assert_eq!(url.as_str(), "a:/c");
    }

    /// The prover is SOUND: every string it accepts parses via `url::Url`
    /// to exactly itself. (Completeness is not claimed — `false` only means
    /// the caller runs the real parse.) Deterministic generative pin
    /// against `url` itself, over an alphabet that straddles the accepted
    /// set with the characters whose WHATWG handling is non-trivial.
    #[test]
    fn it_never_proves_a_non_canonical_string() {
        use super::is_provably_canonical;
        const ALPHABET: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789:/.-_~+=@!$&'()*,;%?#\\[] <>\"^`{|}";
        const SCHEMES: &[&str] = &[
            "did:key:", "user:", "blob:", "a:", "x-y.z+w:", "wss:", "file:",
        ];
        let mut state = 0x9E37_79B9_7F4A_7C15u64;
        let mut next = move || {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            state
        };
        let mut proved = 0u32;
        for round in 0..200_000u32 {
            let len = (next() % 24 + 1) as usize;
            let tail: String = (0..len)
                .map(|_| ALPHABET[(next() % ALPHABET.len() as u64) as usize] as char)
                .collect();
            // Half the rounds force a plausible scheme so the accept path is
            // exercised heavily; half probe raw noise.
            let s = if round % 2 == 0 {
                format!(
                    "{}{}",
                    SCHEMES[(next() % SCHEMES.len() as u64) as usize],
                    tail
                )
            } else {
                tail
            };
            if is_provably_canonical(&s) {
                proved += 1;
                let url: url::Url = s.parse().unwrap_or_else(|error| {
                    panic!("prover accepted an unparseable string {s:?}: {error}")
                });
                assert_eq!(url.as_str(), s, "prover accepted a non-canonical string");
            }
        }
        assert!(
            proved > 5_000,
            "the accept path was barely exercised: {proved}"
        );
    }

    /// `from_stored` admits exactly the canonical renderings `from_str`
    /// stores, and rejects both non-URIs and valid-but-non-canonical
    /// strings as `CorruptEntry`.
    #[test]
    fn it_validates_stored_strings_as_canonical_uris() {
        assert!(Uri::from_stored("https://google.com/").is_ok());
        assert!(Uri::from_stored("did:key:z6MkExample").is_ok());
        assert!(matches!(
            Uri::from_stored("not a uri"),
            Err(IdentityError::CorruptEntry(_))
        ));
        // Parses as a URL, but is not the parser's own rendering of itself.
        assert!(matches!(
            Uri::from_stored("HTTPS://Google.com"),
            Err(IdentityError::CorruptEntry(_))
        ));

        // Whatever `from_str` normalizes and stores, `from_stored` admits:
        // the canonicality check is exact for this writer's own output.
        for raw in ["HTTPS://Google.com", "https://example.com", "user:alice"] {
            let parsed: Uri = raw.parse().expect("parses");
            assert!(Uri::from_stored(parsed.as_str()).is_ok(), "{raw}");
        }
    }

    #[test]
    fn it_can_convert_to_key_bytes() -> Result<(), IdentityError> {
        let entity: Entity = "https://google.com".parse()?;

        println!("\n{entity}");
        println!("{:?}", entity.key_bytes());
        assert_eq!(
            entity.key_bytes(),
            &[
                104, 116, 116, 112, 115, 58, 47, 47, 103, 111, 111, 103, 108, 101, 46, 99, 111,
                109, 47, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
                0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0
            ]
        );

        let entity: Entity = "https://www.reddit.com/r/Wellington/".parse()?;

        println!("\n{entity}");
        println!("{:?}", entity.key_bytes());
        assert_eq!(
            entity.key_bytes(),
            &[
                104, 116, 116, 112, 115, 58, 47, 47, 119, 119, 119, 46, 114, 101, 100, 100, 105,
                116, 46, 99, 111, 109, 47, 114, 47, 87, 101, 108, 108, 105, 110, 103, 174, 109, 72,
                16, 228, 74, 156, 26, 71, 116, 75, 44, 178, 112, 196, 124, 85, 229, 151, 72, 94,
                42, 78, 114, 123, 226, 181, 252, 47, 68, 96, 188
            ]
        );

        let entity: Entity = "did:web:cdata.earth".parse()?;

        println!("\n{entity}");
        println!("{:?}", entity.key_bytes());
        assert_eq!(
            entity.key_bytes(),
            &[
                100, 105, 100, 58, 119, 101, 98, 58, 99, 100, 97, 116, 97, 46, 101, 97, 114, 116,
                104, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
                0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0
            ]
        );

        let entity: Entity = "did:web:anubiarts.neocities.org".parse()?;

        println!("\n{entity}");
        println!("{:?}", entity.key_bytes());
        assert_eq!(
            entity.key_bytes(),
            &[
                100, 105, 100, 58, 119, 101, 98, 58, 97, 110, 117, 98, 105, 97, 114, 116, 115, 46,
                110, 101, 111, 99, 105, 116, 105, 101, 115, 46, 111, 114, 103, 0, 0, 0, 0, 0, 0, 0,
                0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0
            ]
        );

        let entity: Entity = "did:key:z6Mk2WiNvjBbuWZ8jYNmFzh4uFyt8iqwpDND6ymg6KnKzchw".parse()?;

        println!("\n{entity}");
        println!("{:?}", entity.key_bytes());
        assert_eq!(
            entity.key_bytes(),
            &[
                100, 105, 100, 58, 107, 101, 121, 58, 122, 54, 77, 107, 50, 87, 105, 78, 118, 106,
                66, 98, 117, 87, 90, 56, 106, 89, 78, 109, 70, 122, 104, 52, 145, 178, 200, 111,
                186, 28, 163, 145, 181, 81, 20, 47, 75, 48, 26, 200, 30, 45, 131, 111, 84, 186,
                185, 89, 166, 62, 252, 15, 108, 30, 140, 116
            ]
        );

        Ok(())
    }
}
