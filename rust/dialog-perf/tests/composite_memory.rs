//! Building a composite out of others asks for memory in proportion to the
//! bytes it is written in (#1781).
//!
//! What is counted is every byte asked for, so also what was given back
//! before the end: more than is held at any one time. The test is one, so
//! that nothing beside it in the process is counted.

#![cfg(not(target_arch = "wasm32"))]

use anyhow::Result;
use dialog_corpus::{Composite, Draft, Value};
use dialog_perf::allocator::{Counting, start, stop};

#[global_allocator]
static ALLOCATOR: Counting = Counting;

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
    println!("{measured:#?}");
    let over: Vec<_> = measured.iter().filter(|(_, times)| *times > 10).collect();
    assert!(over.is_empty(), "{over:#?}");
    Ok(())
}
