//! What a read answers where another writer replaces the file under it.

use super::{FileSystemHandle, MountedDirectory, TRIES, open_reader, read_optional, write};
use crate::helpers::unique_name;
use futures_util::StreamExt as _;
use futures_util::future::join;
use js_sys::{Function, Object, Promise, Reflect};
use std::cell::Cell;
use std::mem::replace;
use std::rc::Rc;
use wasm_bindgen::prelude::Closure;
use wasm_bindgen::{JsCast as _, JsValue};
use wasm_bindgen_futures::future_to_promise;

/// A file of a directory of its own, holding `contents`.
async fn file(contents: &[u8]) -> anyhow::Result<FileSystemHandle> {
    let directory = MountedDirectory::opfs(&unique_name("web-replaced")).await?;
    let provider = directory.provider();
    let handle = provider.resolve("memory")?.resolve("cell")?;
    write(&handle, contents).await?;
    Ok(handle)
}

/// The contents of the `n`th write: `n` over and over, each of another length.
fn contents(n: usize) -> Vec<u8> {
    vec![(n % 251) as u8; 1_000 + (n * 37) % 500]
}

/// Whether `read` is one write's contents, whole.
fn is_whole(read: &[u8]) -> bool {
    (0..WRITES).any(|n| contents(n) == read)
}

const WRITES: usize = 200;

/// What a stream over `handle` gives, put together.
async fn stream(
    handle: &FileSystemHandle,
    offset: u64,
    len: Option<u64>,
) -> anyhow::Result<Vec<u8>> {
    let mut reader = open_reader(handle, offset, len).await?;
    let mut read = Vec::new();
    while let Some(chunk) = reader.next().await {
        read.extend(chunk?);
    }
    Ok(read)
}

/// The method that reads a file whole, and the one that reads the next part of
/// a stream.
const WHOLE: (&str, &str) = ("Blob", "arrayBuffer");
const PART: (&str, &str) = ("ReadableStreamDefaultReader", "read");

/// Runs `before` ahead of each call of a method, which fails where that does,
/// until it is dropped.
struct Interposed {
    prototype: Object,
    method: JsValue,
    original: JsValue,
    _before: Closure<dyn FnMut() -> Promise>,
}

impl Interposed {
    fn new((class, method): (&str, &str), before: impl FnMut() -> Promise + 'static) -> Self {
        let class = Reflect::get(&js_sys::global(), &class.into()).expect("the class is there");
        let prototype = Reflect::get(&class, &"prototype".into()).expect("it has a prototype");
        let prototype: Object = prototype.unchecked_into();
        let method = JsValue::from_str(method);
        let original = Reflect::get(&prototype, &method).expect("it has the method");
        let before = Closure::<dyn FnMut() -> Promise>::new(before);
        let wrapped = Function::new_with_args(
            "before, original",
            "return async function () { await before(); return original.call(this); }",
        )
        .call2(&JsValue::NULL, before.as_ref(), &original)
        .expect("a function is made");
        Reflect::set(&prototype, &method, &wrapped).expect("it is replaced");
        Self {
            prototype,
            method,
            original,
            _before: before,
        }
    }
}

impl Drop for Interposed {
    fn drop(&mut self) {
        let _ = Reflect::set(&self.prototype, &self.method, &self.original);
    }
}

/// Replaces `handle` before each of the first `times` calls of `method`.
/// Counts the calls.
fn replacing(
    handle: &FileSystemHandle,
    method: (&str, &str),
    times: usize,
) -> (Interposed, Rc<Cell<usize>>) {
    let reads = Rc::new(Cell::new(0));
    let (handle, counted) = (handle.clone(), reads.clone());
    let interposed = Interposed::new(method, move || {
        counted.set(counted.get() + 1);
        let (handle, nth) = (handle.clone(), counted.get());
        future_to_promise(async move {
            if nth <= times {
                let replaced = write(&handle, &contents(nth)).await;
                replaced.map_err(|error| JsValue::from_str(&error.to_string()))?;
            }
            Ok(JsValue::UNDEFINED)
        })
    });
    (interposed, reads)
}

#[dialog_common::test]
async fn it_reads_a_file_that_is_replaced_over_and_over() -> anyhow::Result<()> {
    let handle = file(&contents(0)).await?;
    let done = Cell::new(false);
    let writes = async {
        for n in 1..WRITES {
            write(&handle, &contents(n)).await?;
        }
        done.set(true);
        anyhow::Ok(())
    };
    let reads = async {
        let mut answered = Vec::new();
        while !done.get() {
            let read = read_optional(&handle).await?;
            answered.push(read.expect("it is there"));
            answered.push(stream(&handle, 0, None).await?);
        }
        anyhow::Ok(answered)
    };
    let (written, read) = join(writes, reads).await;
    written?;
    let answered = read?;
    assert!(!answered.is_empty());
    assert!(answered.iter().all(|read| is_whole(read)));
    Ok(())
}

#[dialog_common::test]
async fn it_reads_again_a_file_replaced_since_it_was_opened() -> anyhow::Result<()> {
    let handle = file(&contents(0)).await?;
    let (interposed, reads) = replacing(&handle, WHOLE, 2);
    let read = read_optional(&handle).await?;
    drop(interposed);
    assert_eq!(read, Some(contents(2)));
    assert_eq!(reads.get(), 3);
    Ok(())
}

#[dialog_common::test]
async fn it_reads_once_a_file_nobody_replaces() -> anyhow::Result<()> {
    let handle = file(&contents(0)).await?;
    let (interposed, reads) = replacing(&handle, WHOLE, 0);
    let read = read_optional(&handle).await?;
    assert_eq!(reads.get(), 1);
    let streamed = stream(&handle, 0, None).await?;
    drop(interposed);
    assert_eq!(read, Some(contents(0)));
    assert_eq!(streamed, contents(0));
    assert_eq!(reads.get(), 1, "a stream asks for nothing beside itself");
    Ok(())
}

#[dialog_common::test]
async fn it_gives_up_on_a_file_replaced_at_each_try() -> anyhow::Result<()> {
    let handle = file(&contents(0)).await?;
    let (interposed, reads) = replacing(&handle, WHOLE, usize::MAX);
    let read = read_optional(&handle).await;
    drop(interposed);
    let error = read.expect_err("it is never read").to_string();
    assert!(error.contains(&format!("tried {TRIES} times")), "{error}");
    assert_eq!(reads.get(), TRIES);
    Ok(())
}

#[dialog_common::test]
async fn it_reports_another_refusal_at_once() -> anyhow::Result<()> {
    let handle = file(&contents(0)).await?;
    let reads = Rc::new(Cell::new(0));
    let counted = reads.clone();
    let interposed = Interposed::new(WHOLE, move || {
        counted.set(counted.get() + 1);
        Promise::reject(&js_sys::RangeError::new("no room for it"))
    });
    let read = read_optional(&handle).await;
    drop(interposed);
    let error = read.expect_err("it is refused").to_string();
    assert!(error.contains("no room for it"), "{error}");
    assert_eq!(reads.get(), 1);
    Ok(())
}

#[dialog_common::test]
async fn it_finds_no_file_where_it_was_removed_since() -> anyhow::Result<()> {
    let handle = file(&contents(0)).await?;
    let removed = handle.clone();
    let interposed = Interposed::new(WHOLE, move || {
        let handle = removed.clone();
        future_to_promise(async move {
            let removed = super::remove(&handle).await;
            removed.map_err(|error| JsValue::from_str(&error.to_string()))?;
            Ok(JsValue::UNDEFINED)
        })
    });
    let read = read_optional(&handle).await;
    drop(interposed);
    assert_eq!(read?, None);
    Ok(())
}

#[dialog_common::test]
async fn it_streams_a_file_replaced_before_its_first_part() -> anyhow::Result<()> {
    let handle = file(&contents(0)).await?;
    for (offset, len) in [(0, None), (10, None), (10, Some(20))] {
        write(&handle, &contents(1)).await?;
        let mut reader = open_reader(&handle, offset, len).await?;
        write(&handle, &contents(2)).await?;
        let mut read = Vec::new();
        while let Some(chunk) = reader.next().await {
            read.extend(chunk?);
        }
        let whole = &contents(2)[offset as usize..];
        let expected = len.map_or(whole, |len| &whole[..len as usize]);
        assert_eq!(read, expected, "from {offset}, {len:?} of it");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_gives_up_on_a_stream_replaced_at_each_try() -> anyhow::Result<()> {
    let handle = file(&contents(0)).await?;
    let mut reader = open_reader(&handle, 0, None).await?;
    let (interposed, reads) = replacing(&handle, PART, usize::MAX);
    let first = reader.next().await;
    drop(interposed);
    let error = first.expect("it says so").expect_err("it is never read");
    let error = error.to_string();
    assert!(error.contains(&format!("tried {TRIES} times")), "{error}");
    assert_eq!(reads.get(), TRIES);
    assert!(reader.next().await.is_none(), "and ends");
    Ok(())
}

#[dialog_common::test]
async fn it_reports_another_refusal_of_a_stream_at_once() -> anyhow::Result<()> {
    let handle = file(&contents(0)).await?;
    let mut reader = open_reader(&handle, 0, None).await?;
    let reads = Rc::new(Cell::new(0));
    let counted = reads.clone();
    let interposed = Interposed::new(PART, move || {
        counted.set(counted.get() + 1);
        Promise::reject(&js_sys::TypeError::new("no room for it"))
    });
    let first = reader.next().await;
    drop(interposed);
    let error = first.expect("it says so").expect_err("it is refused");
    assert!(error.to_string().contains("no room for it"), "{error}");
    assert_eq!(reads.get(), 1);
    Ok(())
}

/// The browser may have the rest at hand already, or fail. Either way what was
/// given out is of one file, and a stream that ends has all of it.
#[dialog_common::test]
async fn it_mixes_no_two_files_once_a_part_was_given_out() -> anyhow::Result<()> {
    const SIZE: usize = 8_000_000;
    let handle = file(&vec![1; SIZE]).await?;
    let mut reader = open_reader(&handle, 0, None).await?;
    let mut read = reader.next().await.expect("it has a part")?;
    let (interposed, reads) = replacing(&handle, WHOLE, 0);
    write(&handle, &vec![2; SIZE]).await?;
    let mut failed = false;
    while let Some(chunk) = reader.next().await {
        match chunk {
            Ok(chunk) => read.extend(chunk),
            Err(_) => failed = true,
        }
    }
    drop(interposed);
    assert!(read.iter().all(|byte| *byte == 1), "of another file");
    assert!(failed || read.len() == SIZE, "cut short at {}", read.len());
    assert_eq!(reads.get(), 0, "it is not opened again");
    Ok(())
}

#[dialog_common::test]
async fn it_opens_no_file_again_once_a_part_was_given_out() -> anyhow::Result<()> {
    let handle = file(&contents(0)).await?;
    let mut reader = open_reader(&handle, 0, None).await?;
    assert_eq!(reader.next().await.expect("it has a part")?, contents(0));
    write(&handle, &contents(1)).await?;
    let mut failed = false;
    let failing = Interposed::new(PART, move || match replace(&mut failed, true) {
        false => Promise::reject(&js_sys::TypeError::new("network error")),
        true => Promise::resolve(&JsValue::UNDEFINED),
    });
    let next = reader.next().await;
    drop(failing);
    let error = next.expect("it says so").expect_err("it fails");
    assert!(error.to_string().contains("network error"), "{error}");
    assert!(reader.next().await.is_none(), "and ends");
    Ok(())
}
