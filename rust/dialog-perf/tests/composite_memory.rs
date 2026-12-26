//! Building a composite out of others asks for memory in proportion to the
//! bytes it is written in, and so does reading bytes, whether they are a
//! composite's or are refused (#1781).
//!
//! What is counted is every byte asked for, so also what was given back
//! before the end: more than is held at any one time. The tests take turns, so
//! that nothing beside one in the process is counted.

#![cfg(not(target_arch = "wasm32"))]

use std::sync::{Mutex, PoisonError};

use anyhow::{Context as _, Result};
use dialog_corpus::{Composite, CompositeError, Draft, Value};
use dialog_perf::allocator::{Counting, start, stop};

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// Held by the test that counts.
static TURN: Mutex<()> = Mutex::new(());

/// How many bytes a value of `make` asks for, for each byte it is written in.
fn asked(make: impl FnOnce() -> Result<Value>) -> Result<u64> {
    start();
    let made = make();
    let counts = stop();
    let Value::Composite(made) = made? else {
        anyhow::bail!("a composite");
    };
    Ok(counts["alloc.bytes"].div_ceil(made.to_bytes().len() as u64))
}

fn text(at: usize) -> Value {
    Value::String(char::from(b'a' + (at % 26) as u8).to_string())
}

#[test]
fn it_builds_a_composite_in_memory_of_its_size() -> Result<()> {
    let _turn = TURN.lock().unwrap_or_else(PoisonError::into_inner);
    const COUNT: usize = 100_000;
    let key = |at: usize| Value::UnsignedInt(at as u128);
    let letters = Value::Composite(Composite::list((0..COUNT).map(text))?);
    let others = Value::Composite(Composite::list((1..=COUNT).map(text))?);
    let numbers = Value::Composite(Composite::list((0..COUNT).map(key))?);
    let map = Composite::map((0..COUNT).map(|at| (key(at), text(at))))?;
    let empties = {
        let empty = Value::Composite(Composite::list([])?);
        Value::Composite(Composite::list(vec![empty; COUNT])?)
    };
    let Value::Composite(list) = &letters else {
        anyhow::bail!("a list");
    };
    // `letters` in a buffer that holds more than it.
    let around = Composite::tuple([letters.clone(), numbers.clone()])?;
    let view = || around.item(0).ok_or(anyhow::anyhow!("an item"));

    let twice = |value: &Value| {
        let pair = vec![value.clone(); 2];
        asked(|| Ok(Value::Composite(Composite::list(pair)?)))
    };
    let draft = |value: &Value| Draft::Tuple(vec![Draft::Value(value.clone())]);
    let measured = [
        ("a list that holds one twice", twice(&letters)?),
        ("one of numbers, each another", twice(&numbers)?),
        ("one of empty lists", twice(&empties)?),
        ("a view of another buffer", twice(&view()?)?),
        (
            "a map that holds it twice",
            asked(|| {
                let pair = [(text(0), letters.clone()), (text(1), letters.clone())];
                Ok(Value::Composite(Composite::map(pair)?))
            })?,
        ),
        (
            "a map that holds it a thousand times",
            asked(|| {
                let all = (0..1_000).map(|at| (key(at), letters.clone()));
                Ok(Value::Composite(Composite::map(all)?))
            })?,
        ),
        (
            "a set of two over the same scalars",
            asked(|| {
                Ok(Value::Composite(Composite::set([
                    letters.clone(),
                    others.clone(),
                ])?))
            })?,
        ),
        (
            "a set of two over many scalars",
            asked(|| {
                Ok(Value::Composite(Composite::set([
                    letters.clone(),
                    numbers.clone(),
                ])?))
            })?,
        ),
        (
            "a set of two made around them",
            asked(|| Ok(Draft::Set(vec![draft(&letters), draft(&others)]).value()?))?,
        ),
        (
            "a list with an item before it",
            asked(|| Ok(Value::Composite(list.preceded_by([text(3)])?)))?,
        ),
        (
            "a list without its first",
            asked(|| {
                Ok(Value::Composite(
                    list.after(1).ok_or(anyhow::anyhow!("fewer"))?,
                ))
            })?,
        ),
        (
            "a map with an entry more",
            asked(|| Ok(Value::Composite(map.with([(text(0), text(1))])?)))?,
        ),
        (
            "a map without an entry",
            asked(|| {
                let rest = map.without([&key(7)]);
                Ok(Value::Composite(rest.ok_or(anyhow::anyhow!("no map"))?))
            })?,
        ),
    ];
    let over: Vec<_> = measured.iter().filter(|(_, times)| *times > 10).collect();
    assert!(over.is_empty(), "{over:#?}");
    Ok(())
}

/// `bytes` with the root body, a list, said to be a set: its items stand as
/// they do in the list.
fn as_set(bytes: &[u8]) -> Result<Vec<u8>> {
    let body = |bytes: &[u8]| {
        let (_, body) = Composite::split_atoms(bytes)?;
        Some((bytes.len() - body.len(), body[0]))
    };
    let set = Composite::set([Value::Boolean(true)])?;
    let list = Composite::list([Value::Boolean(true)])?;
    let (_, set) = body(&set.to_bytes()).context("a set")?;
    let (_, list) = body(&list.to_bytes()).context("a list")?;
    let (at, _) = body(bytes).context("a list")?;
    let mut bytes = bytes.to_vec();
    bytes[at] ^= set ^ list;
    Ok(bytes)
}

#[test]
fn it_reads_or_refuses_bytes_in_memory_of_their_size() -> Result<()> {
    let _turn = TURN.lock().unwrap_or_else(PoisonError::into_inner);
    const COUNT: usize = 100_000;
    let key = |at: usize| Value::UnsignedInt(at as u128);
    let bytes = |composite: Composite| composite.to_bytes().into_owned();
    let one = |value: Value| Ok::<_, CompositeError>(Value::Composite(Composite::tuple([value])?));

    let letters = bytes(Composite::list((0..COUNT).map(text))?);
    let numbers = bytes(Composite::list((0..COUNT).map(key))?);
    let ones = (0..COUNT).map(|at| one(key(at)));
    let ones = ones.collect::<Result<Vec<_>, _>>()?;
    let beside = bytes(Composite::set(ones.clone())?);
    let disordered = as_set(&bytes(Composite::list(ones.into_iter().rev())?))?;
    let twice = as_set(&bytes(Composite::list(vec![one(key(1))?; COUNT])?))?;
    let deep = {
        let mut inner = Value::Composite(Composite::list((0..COUNT).map(key))?);
        for _ in 0..100 {
            inner = Value::Composite(Composite::set([inner, one(text(0))?])?);
        }
        let Value::Composite(deep) = inner else {
            anyhow::bail!("a composite");
        };
        bytes(deep)
    };
    let past = |bytes: &[u8]| [bytes, &[0]].concat();
    // Its last item names the first scalar, so one scalar is not named.
    let unnamed = {
        let mut bytes = numbers.clone();
        let last = bytes.len() - 3;
        bytes[last..].copy_from_slice(&[0x80, 0x80, 0x01]);
        bytes
    };

    let refused = Some(CompositeError::NotCanonical);
    let cases = [
        ("a list of letters", &letters, None),
        ("tuples of one in a set", &beside, None),
        ("a set in a set, a hundred deep", &deep, None),
        ("the tuples out of order", &disordered, refused),
        ("one tuple again and again", &twice, refused),
        ("a set of letters, repeated", &as_set(&letters)?, refused),
        ("a list with a scalar it does not name", &unnamed, refused),
        (
            "a byte past the end",
            &past(&numbers),
            Some(CompositeError::Malformed),
        ),
    ];
    let mut measured = Vec::new();
    for (name, bytes, error) in cases {
        start();
        let read = Composite::from_bytes(bytes);
        let counts = stop();
        assert_eq!(read.err(), error, "{name}");
        measured.push((name, counts["alloc.bytes"].div_ceil(bytes.len() as u64)));
    }
    let over: Vec<_> = measured.iter().filter(|(_, times)| *times > 12).collect();
    assert!(over.is_empty(), "{over:#?}");
    Ok(())
}
