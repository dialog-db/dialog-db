//! Pins a symbol value: qualified (`ns/name`, a [`Relation`]) or
//! unqualified (`name`), each read and written as it is.

#![allow(unexpected_cfgs)]

use std::str::FromStr;

use crate::{
    DialogCorpusError, RELATION_LENGTH, Relation, Symbol, TypeError, Value, ValueDataType,
    decode_value, encode_value_owned,
};

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The bytes a stored value of `symbol` holds, and the value read back
/// from them, by both the raw and the order-preserving decoding.
fn round_trip(symbol: &Symbol) -> (Vec<u8>, Value, Value) {
    let value = Value::Symbol(symbol.clone());
    let bytes = value.to_bytes();
    let raw = Value::try_from((ValueDataType::Symbol, bytes.clone())).expect("reads back");
    let encoded = encode_value_owned(&value);
    let (ordered, rest) = decode_value(ValueDataType::Symbol, &encoded).expect("decodes");
    assert!(rest.is_empty());
    (bytes, raw, ordered)
}

/// A qualified symbol is the relation it was, byte for byte: what an
/// earlier release stored reads back unchanged and is written the same.
#[dialog_common::test]
fn it_keeps_the_bytes_of_a_qualified_symbol() -> anyhow::Result<()> {
    for text in [
        "person/name",
        "todo.list/N5",
        "a/b/c",
        "x/has space",
        "/name",
    ] {
        let relation = Relation::from_str(text)?;
        let symbol = Symbol::from(relation.clone());
        assert!(symbol.is_qualified(), "{text:?}");
        assert_eq!(symbol.as_str(), text);
        let (bytes, raw, ordered) = round_trip(&symbol);
        assert_eq!(bytes, relation.key_bytes().to_vec(), "{text:?}");
        assert_eq!(raw, Value::Symbol(symbol.clone()));
        assert_eq!(ordered, Value::Symbol(symbol.clone()));
        assert_eq!(
            Symbol::from_str(text)?,
            symbol,
            "{text:?} parses as the relation"
        );
        assert_eq!(Relation::try_from(symbol)?, relation);
    }
    Ok(())
}

/// An unqualified symbol is its name: stored as the name's bytes, read
/// back as itself.
#[dialog_common::test]
fn it_reads_an_unqualified_symbol_as_its_name() -> anyhow::Result<()> {
    let longest = "a".repeat(RELATION_LENGTH);
    for text in [
        "name",
        "admin",
        "x",
        "*",
        "+",
        "-",
        "-x",
        "+x",
        ".x",
        "a.b",
        "x?",
        "<=>",
        "a:b",
        "a#b",
        "$%&",
        "Foo",
        "a1",
        longest.as_str(),
    ] {
        let symbol = Symbol::from_str(text)?;
        assert!(!symbol.is_qualified(), "{text:?}");
        assert_eq!(symbol.as_str(), text);
        let (bytes, raw, ordered) = round_trip(&symbol);
        let mut padded = text.as_bytes().to_vec();
        padded.resize(RELATION_LENGTH, 0);
        assert_eq!(bytes, padded, "{text:?} is stored as its name");
        assert_eq!(raw, Value::Symbol(symbol.clone()), "{text:?}");
        assert_eq!(ordered, Value::Symbol(symbol.clone()), "{text:?}");
        assert_eq!(
            Symbol::try_from(text.to_string())?,
            symbol,
            "{text:?} from a String"
        );
    }
    Ok(())
}

/// Text that is no edn symbol is refused as one, from text with
/// `InvalidSymbol` and from stored bytes as a corrupt entry.
#[dialog_common::test]
fn it_refuses_text_that_is_no_symbol() {
    let too_long = "a".repeat(RELATION_LENGTH + 1);
    for text in [
        "",
        "1x",
        "-1",
        "+1",
        ".5",
        ":x",
        "#x",
        "a b",
        "a\u{0}b",
        "é",
        "a~b",
        "a,b",
        "a\"b",
        too_long.as_str(),
    ] {
        assert!(
            matches!(
                Symbol::from_str(text),
                Err(DialogCorpusError::InvalidSymbol(_))
            ),
            "{text:?} from text: {:?}",
            Symbol::from_str(text)
        );
        if text.len() <= RELATION_LENGTH && !text.contains('\u{0}') {
            let mut bytes = text.as_bytes().to_vec();
            bytes.resize(RELATION_LENGTH, 0);
            let stored = Value::try_from((ValueDataType::Symbol, bytes));
            assert!(
                matches!(stored, Err(DialogCorpusError::CorruptEntry(_))),
                "{text:?} from storage: {stored:?}"
            );
        }
    }
}

/// `/name` is a qualified symbol with an empty domain and `name` an
/// unqualified one: two values, two encodings, neither read as the other.
#[dialog_common::test]
fn it_keeps_slash_name_and_name_apart() -> anyhow::Result<()> {
    let slashed = Symbol::from_str("/name")?;
    let bare = Symbol::from_str("name")?;
    assert!(slashed.is_qualified());
    assert!(!bare.is_qualified());
    assert_ne!(slashed, bare);
    let (slashed_bytes, slashed_back, _) = round_trip(&slashed);
    let (bare_bytes, bare_back, _) = round_trip(&bare);
    assert_ne!(slashed_bytes, bare_bytes);
    assert_ne!(
        encode_value_owned(&Value::Symbol(slashed.clone())),
        encode_value_owned(&Value::Symbol(bare.clone()))
    );
    assert_eq!(slashed_back, Value::Symbol(slashed));
    assert_eq!(bare_back, Value::Symbol(bare));
    Ok(())
}

/// Symbols order by their bytes, qualified and unqualified alike, and
/// the order-preserving encoding agrees.
#[dialog_common::test]
fn it_orders_symbols_by_their_bytes() -> anyhow::Result<()> {
    let expected = ["a/z", "b", "b/a", "name", "name/x", "z"];
    let mut symbols: Vec<Symbol> = ["z", "name/x", "b/a", "name", "b", "a/z"]
        .into_iter()
        .map(Symbol::from_str)
        .collect::<Result<_, _>>()?;
    symbols.sort();
    assert_eq!(
        symbols.iter().map(Symbol::as_str).collect::<Vec<_>>(),
        expected
    );
    let mut encoded: Vec<(Vec<u8>, &str)> = expected
        .iter()
        .map(|text| {
            let value = Value::Symbol(Symbol::from_str(text).expect("a symbol"));
            (encode_value_owned(&value), *text)
        })
        .collect();
    encoded.reverse();
    encoded.sort();
    assert_eq!(
        encoded.iter().map(|(_, text)| *text).collect::<Vec<_>>(),
        expected
    );
    Ok(())
}

/// An unqualified symbol is no relation: asked for one, it is refused
/// with the variant that says so, as a symbol and as a value.
#[dialog_common::test]
fn it_refuses_an_unqualified_symbol_as_a_relation() -> anyhow::Result<()> {
    let bare = Symbol::from_str("name")?;
    assert!(matches!(
        Relation::try_from(bare.clone()),
        Err(DialogCorpusError::UnqualifiedSymbol(_))
    ));
    assert!(matches!(
        Relation::try_from(Value::Symbol(bare)),
        Err(TypeError::UnqualifiedSymbol(_))
    ));
    Ok(())
}

/// A symbol serializes as its text and deserializes back to the same
/// arm.
#[dialog_common::test]
fn it_serializes_a_symbol_as_its_text() -> anyhow::Result<()> {
    for text in ["person/name", "name", "/name"] {
        let symbol = Symbol::from_str(text)?;
        let json = serde_json::to_string(&symbol)?;
        assert_eq!(json, format!("{text:?}"));
        assert_eq!(serde_json::from_str::<Symbol>(&json)?, symbol);
        let value = Value::Symbol(symbol);
        let back: Value = serde_json::from_str(&serde_json::to_string(&value)?)?;
        assert_eq!(back, value, "{text:?} as a value");
    }
    Ok(())
}

/// A slot that declares the symbol type conforms text that is a symbol,
/// qualified or not, and leaves other text as it is.
#[dialog_common::test]
fn it_conforms_text_to_a_symbol_when_it_is_one() -> anyhow::Result<()> {
    for text in ["person/name", "admin", "/name"] {
        assert_eq!(
            Value::String(text.into()).conform(ValueDataType::Symbol),
            Value::Symbol(text.parse()?),
            "{text:?}"
        );
    }
    for text in ["1x", "a b", ""] {
        assert_eq!(
            Value::String(text.into()).conform(ValueDataType::Symbol),
            Value::String(text.into()),
            "{text:?}"
        );
    }
    Ok(())
}
