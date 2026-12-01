//! A keyword is an entity whose text is `name:` or `ns/name:`: exactly one
//! `:`, and it is the last character. It is read without `url::Url`, from
//! text and from stored bytes alike, so its case is kept and no scheme
//! rule rewrites it. Its bytes are the bytes a scheme-only URI has, so a
//! keyword an earlier release stored (`done:`) reads back as the same
//! keyword and nothing migrates.

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::str::FromStr;

use super::{Entity, IdentityError, Uri};

/// What `url::Url` renders `text` as, or `None` when it refuses it: how
/// the release before keywords read and wrote an entity.
fn url_rendering(text: &str) -> Option<String> {
    url::Url::parse(text).ok().map(String::from)
}

/// Each row reads from text and from stored bytes as stated: a keyword
/// whose name is `keyword`, kept as written.
#[dialog_common::test]
fn it_reads_a_keyword_from_text_and_from_stored_bytes() -> Result<(), IdentityError> {
    for (text, keyword) in [
        ("done:", "done"),
        ("Foo:", "Foo"),
        ("file:", "file"),
        ("http:", "http"),
        ("on/click:", "on/click"),
        ("a_b:", "a_b"),
        ("a.b-c*d+e!f'g?h<i>j=k:", "a.b-c*d+e!f'g?h<i>j=k"),
    ] {
        let parsed = Entity::from_str(text)?;
        assert_eq!(parsed.as_str(), text, "{text}: kept as written");
        assert!(parsed.is_keyword(), "{text}: a keyword");
        assert_eq!(parsed.as_keyword(), Some(keyword), "{text}");

        let stored = Entity::from_stored(text)?;
        assert_eq!(
            stored, parsed,
            "{text}: the stored bytes read back as the keyword"
        );
        assert_eq!(
            Entity::try_from(text.to_string())?,
            parsed,
            "{text}: from a String"
        );
        let deserialized: Entity = serde_json::from_value(serde_json::json!(text))
            .map_err(|error| IdentityError::InvalidEntity(error.to_string()))?;
        assert_eq!(deserialized, parsed, "{text}: deserialized");
        assert_eq!(
            Entity::keyword(keyword)?,
            parsed,
            "{text}: built from its name"
        );
    }
    Ok(())
}

/// What changed against the release before: `done:` is the bytes it
/// stored; `Foo:` kept its case where it was lowercased; `file:` stays
/// itself where it became `file:///`; `http:` is read where it was
/// refused.
#[dialog_common::test]
fn it_keeps_what_url_rewrote_or_refused() -> Result<(), IdentityError> {
    assert_eq!(url_rendering("done:").as_deref(), Some("done:"));
    assert_eq!(
        Entity::from_str("done:")?.as_str(),
        "done:",
        "byte-identical"
    );

    assert_eq!(url_rendering("Foo:").as_deref(), Some("foo:"));
    assert_eq!(Entity::from_str("Foo:")?.as_str(), "Foo:");

    assert_eq!(url_rendering("file:").as_deref(), Some("file:///"));
    assert_eq!(Entity::from_str("file:")?.as_str(), "file:");

    assert_eq!(url_rendering("http:"), None);
    assert_eq!(Entity::from_str("http:")?.as_str(), "http:");
    Ok(())
}

/// Text in a keyword's shape (one `:`, last) that breaks its grammar is
/// refused with `InvalidKeyword` from text, and as a corrupt entry from
/// stored bytes. Whitespace and controls are refused as before.
#[dialog_common::test]
fn it_refuses_text_in_a_keywords_shape_that_breaks_its_grammar() {
    for text in [
        "1st:", "/x:", "x/:", "a/b/c:", ":", "/:", "a/1b:", "é:", "a~b:",
    ] {
        let parsed = Entity::from_str(text);
        assert!(
            matches!(parsed, Err(IdentityError::InvalidKeyword(_))),
            "{text}: {parsed:?}"
        );
        let stored = Entity::from_stored(text);
        assert!(
            matches!(stored, Err(IdentityError::CorruptEntry(_))),
            "{text} stored: {stored:?}"
        );
        let built = Entity::keyword(text.trim_end_matches(':'));
        assert!(
            matches!(built, Err(IdentityError::InvalidKeyword(_))),
            "{text} built: {built:?}"
        );
    }
    for text in ["a b:", "a\u{1}:", "\t:"] {
        let parsed = Entity::from_str(text);
        assert!(
            matches!(parsed, Err(IdentityError::InvalidUri(_))),
            "{text:?}: {parsed:?}"
        );
    }
    let built = Entity::keyword("a:b");
    assert!(
        matches!(built, Err(IdentityError::InvalidKeyword(_))),
        "a name holding `:`: {built:?}"
    );
}

/// Text with more than one `:` is no keyword: `a:b:` is the URI it was,
/// and `::x` is refused as a URI, as before.
#[dialog_common::test]
fn it_reads_text_with_two_colons_as_a_uri() -> Result<(), IdentityError> {
    let uri = Entity::from_str("a:b:")?;
    assert!(!uri.is_keyword());
    assert_eq!(uri.as_keyword(), None);
    assert_eq!(Some(uri.as_str().to_string()), url_rendering("a:b:"));

    let refused = Entity::from_str("::x");
    assert!(
        matches!(refused, Err(IdentityError::InvalidUri(_))),
        "{refused:?}"
    );
    Ok(())
}

/// Entities an earlier release stored read back unchanged, keywords and
/// URIs alike, and only `done:` among them is a keyword.
#[dialog_common::test]
fn it_reads_back_what_an_earlier_release_stored() -> Result<(), IdentityError> {
    for (stored, keyword) in [
        ("done:", true),
        (
            "did:key:z6MkhaXgBZDvotDkL5257faiztiGiC2QtKLGpbnnEGta2doK",
            false,
        ),
        ("urn:uuid:f81d4fae-7dec-11d0-a765-00a0c91e6bf6", false),
        ("file:///x", false),
    ] {
        assert_eq!(
            url_rendering(stored).as_deref(),
            Some(stored),
            "written by the release before"
        );
        let read = Entity::from_stored(stored)?;
        assert_eq!(read.as_str(), stored);
        assert_eq!(read.is_keyword(), keyword, "{stored}");
        assert_eq!(Uri::from_stored(stored)?.as_str(), stored);
    }
    Ok(())
}
