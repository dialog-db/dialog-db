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

use std::str::FromStr;

use super::{Entity, IdentityError, Uri};

/// A URI whose scheme is not in its canonical, lowercase rendering.
const UNCANONICAL: &str = "Ref:qq";
/// A URI holding a space in its opaque path, which its canonical
/// rendering keeps.
const BLANK: &str = "user:a b";
/// A URI holding a control character.
const CONTROL: &str = "user:a\u{1}b";

fn refused(result: Result<impl std::fmt::Debug, IdentityError>) -> bool {
    matches!(result, Err(IdentityError::InvalidUri(_)))
}

fn corrupt(result: Result<impl std::fmt::Debug, IdentityError>) -> bool {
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
