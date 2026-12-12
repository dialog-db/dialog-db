//! Every way to make a [`Uri`] or an [`Entity`] yields one this dialog
//! reads back as stored: a URI in its canonical rendering, holding no
//! whitespace or control character.
//!
//! A parse renders what it is given, so a parse of `Ref:qq` yields the
//! entity `ref:qq`; a parse refuses whitespace and controls, which a
//! rendering would drop or keep and so change. A stored string is adopted
//! as it is, so it is refused unless it already is that rendering: a
//! stored `Ref:qq`, `user:a b` or control character is a corrupt entry,
//! which a read passes over. A write takes only entities made these ways,
//! so a write cannot store one a read would refuse.

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::fmt::Debug;
use std::str::FromStr;

use super::{Entity, IdentityError, Uri};

/// A URI whose scheme is not in its canonical, lowercase rendering.
const UNCANONICAL: &str = "Ref:qq";
/// A URI holding a space in its opaque path, which its canonical
/// rendering keeps.
const BLANK: &str = "user:a b";
/// A URI holding a control character.
const CONTROL: &str = "user:a\u{1}b";

fn refused(result: Result<impl Debug, IdentityError>) -> bool {
    matches!(result, Err(IdentityError::InvalidUri(_)))
}

fn corrupt(result: Result<impl Debug, IdentityError>) -> bool {
    matches!(result, Err(IdentityError::CorruptEntry(_)))
}

/// A parse renders an uncanonical URI canonically, and refuses whitespace
/// and controls, for every parsing constructor of [`Uri`].
#[dialog_common::test]
fn a_parsed_uri_is_canonical() {
    assert_eq!(
        Uri::from_str(UNCANONICAL).map(String::from),
        Ok("ref:qq".into())
    );
    assert_eq!(
        Uri::try_from(UNCANONICAL.to_string()).map(String::from),
        Ok("ref:qq".into())
    );
    for bad in [BLANK, CONTROL] {
        assert!(refused(Uri::from_str(bad)), "from_str {bad:?}");
        assert!(refused(Uri::try_from(bad.to_string())), "try_from {bad:?}");
    }
}

/// The same, for every parsing constructor of [`Entity`].
#[dialog_common::test]
fn a_parsed_entity_is_canonical() {
    let canonical = |entity: Result<Entity, IdentityError>| entity.map(|entity| entity.to_string());
    assert_eq!(
        canonical(Entity::from_str(UNCANONICAL)),
        Ok("ref:qq".into())
    );
    assert_eq!(
        canonical(Entity::try_from(UNCANONICAL.to_string())),
        Ok("ref:qq".into())
    );
    assert_eq!(
        canonical(Entity::try_from(UNCANONICAL.as_bytes().to_vec())),
        Ok("ref:qq".into())
    );
    for bad in [BLANK, CONTROL] {
        assert!(refused(Entity::from_str(bad)), "from_str {bad:?}");
        assert!(
            refused(Entity::try_from(bad.to_string())),
            "try_from {bad:?}"
        );
        assert!(
            refused(Entity::try_from(bad.as_bytes().to_vec())),
            "try_from bytes {bad:?}"
        );
    }
}

/// Deserialization parses, as [`Uri::from_str`] does: an uncanonical URI
/// is rendered canonically, whitespace and controls refused.
#[dialog_common::test]
fn a_deserialized_uri_or_entity_is_canonical() {
    let quoted = |text: &str| serde_json::to_string(text).expect("a string serializes");
    assert_eq!(
        serde_json::from_str::<Uri>(&quoted(UNCANONICAL))
            .map(String::from)
            .ok(),
        Some("ref:qq".into())
    );
    assert_eq!(
        serde_json::from_str::<Entity>(&quoted(UNCANONICAL))
            .map(|entity| entity.to_string())
            .ok(),
        Some("ref:qq".into())
    );
    for bad in [BLANK, CONTROL] {
        let uri = serde_json::from_str::<Uri>(&quoted(bad));
        assert!(
            uri.as_ref()
                .is_err_and(|error| error.to_string().contains("whitespace")),
            "Uri {bad:?}: {uri:?}"
        );
        let entity = serde_json::from_str::<Entity>(&quoted(bad));
        assert!(
            entity
                .as_ref()
                .is_err_and(|error| error.to_string().contains("whitespace")),
            "Entity {bad:?}: {entity:?}"
        );
    }
}

/// A stored string is adopted only when it already is the canonical
/// rendering holding no whitespace or control: an uncanonical one,
/// whitespace and a control character are each a corrupt entry, for
/// [`Uri::from_stored`], [`Uri::check_stored`] and
/// [`Entity::from_stored`].
#[dialog_common::test]
fn a_stored_uri_or_entity_is_refused_unless_canonical() {
    for bad in [UNCANONICAL, BLANK, CONTROL] {
        assert!(corrupt(Uri::from_stored(bad)), "Uri::from_stored {bad:?}");
        assert!(corrupt(Uri::check_stored(bad)), "Uri::check_stored {bad:?}");
        assert!(
            corrupt(Entity::from_stored(bad)),
            "Entity::from_stored {bad:?}"
        );
    }
    assert!(Entity::from_stored("ref:qq").is_ok());
}

/// URI shapes, of the fast path's and the parser's alike, including those
/// whose parse rewrites them.
const SHAPES: &[&str] = &[
    "user:alice",
    "did:key:z6Mkabc",
    "https://example.com/",
    "https://example.com",
    "https://Example.com/",
    "HTTPS://example.com/",
    "User:alice",
    "user:a%20b",
    "user:",
    "user:/a/../b",
    "mailto:a@b",
    "urn:isbn:0451450523",
    "file:///tmp/x",
    "a:\u{e9}",
    "a:%C3%A9",
    "x-y.z+w:opaque",
    "user:a#frag",
    "user:a?q=1",
    "web+demo:/.//not-a-host/",
    "web+demo:/..//not-a-host/",
    "a:/.//b",
    "a:/..//b",
    "a://h/..//b",
    "a:/a/..//b",
    "a:/a/%2e%2e//b",
    "a:/%2e//b",
    "file://h/..//b",
    "a:/./b",
    "a:/.%2E/b",
    "a:/a/./..//./b",
    "https://h/a/..//b",
    "a://[::1]/x",
    "a://H/x",
    "a://h:0080/x",
    "http://h:80/x",
    "a:\\b",
    "http:\\\\h\\x",
    "a:?q#f",
    "a:#",
    "a:?",
    "a:/?",
    "a://h?",
    // A Windows drive letter after a host: the parse renders a string
    // its own parse renders again otherwise.
    "file://a/\\H:#",
    "file://a//C|",
    "https://h/a^b",
    "a:/x^y",
    "file:/\\aH\\\\E:",
    "file://--\\/E:",
];

/// Every URI a parse yields is one a read adopts as stored: the parse's
/// rendering passes [`Uri::check_stored`], or the parse is refused. A
/// write needs no check of its own on that account.
#[dialog_common::test]
fn every_parsed_uri_reads_back_as_stored() {
    let mut mismatches = Vec::new();
    for shape in SHAPES {
        if let Ok(uri) = Uri::from_str(shape)
            && let Err(error) = Uri::check_stored(uri.as_str())
        {
            mismatches.push(format!("{shape:?} parses to {:?}: {error}", uri.as_str()));
        }
    }
    assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
}

/// A parse whose rendering a read would not adopt is refused as an invalid
/// URI, by every parsing constructor.
#[dialog_common::test]
fn a_parse_whose_rendering_does_not_read_back_is_refused() {
    let unstable = "file://a//C|";
    assert!(refused(Uri::from_str(unstable)));
    assert!(refused(Uri::try_from(unstable.to_string())));
    assert!(refused(Entity::from_str(unstable)));
    assert!(refused(Entity::try_from(unstable.as_bytes().to_vec())));
}

/// A `^` in a path is written percent-encoded, and the raw form an earlier
/// release stored is refused as a corrupt entry, which a read passes over.
/// An opaque path keeps its `^`.
#[dialog_common::test]
fn a_caret_in_a_path_is_percent_encoded() {
    for (raw, rendered) in [("https://h/a^b", "https://h/a%5Eb"), ("a:/x^y", "a:/x%5Ey")] {
        let uri = Uri::from_str(raw).expect("a caret in a path parses");
        assert_eq!(uri.as_str(), rendered);
        assert!(matches!(
            Uri::check_stored(raw),
            Err(IdentityError::CorruptEntry(_))
        ));
    }
    let opaque = Uri::from_str("a:x^y").expect("a caret in an opaque path parses");
    assert_eq!(opaque.as_str(), "a:x^y");
}
