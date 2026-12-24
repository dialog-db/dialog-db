//! Every browser test has an origin of its own, and finds nothing there
//! that another test stored. Each test here stores under one name and
//! passes only where that name was free, so the two of a kind pass only
//! apart. The runner (`wbg-pool`) lets the tests of one program share a
//! process and a compiled module, and every test that opens a store
//! counts on their sharing nothing else.
//!
//! Browser only: a native test has no origin.
#![cfg(all(target_arch = "wasm32", target_os = "unknown"))]

use js_sys::{Function, Promise, Reflect};
use wasm_bindgen::{JsCast as _, JsValue};
use wasm_bindgen_futures::JsFuture;
use wasm_bindgen_test::wasm_bindgen_test;
use web_sys::{FileSystemDirectoryHandle, FileSystemGetFileOptions, StorageManager};

wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The member `path` names, from the global object.
fn global(path: &[&str]) -> Result<JsValue, JsValue> {
    path.iter()
        .try_fold(JsValue::from(js_sys::global()), |held, name| {
            Reflect::get(&held, &JsValue::from_str(name))
        })
}

/// Whether the origin's private files were without one of this name, which
/// it then has.
async fn first_file() -> Result<bool, JsValue> {
    let storage: StorageManager = global(&["navigator", "storage"])?.unchecked_into();
    let root: FileSystemDirectoryHandle = JsFuture::from(storage.get_directory())
        .await?
        .unchecked_into();
    let first = JsFuture::from(root.get_file_handle("canary"))
        .await
        .is_err();
    let create = FileSystemGetFileOptions::new();
    create.set_create(true);
    JsFuture::from(root.get_file_handle_with_options("canary", &create)).await?;
    // Stored where this origin, at least, finds it.
    JsFuture::from(root.get_file_handle("canary")).await?;
    Ok(first)
}

/// Whether the origin was without a database of this name, which it then
/// has: opening one that is not there upgrades it.
async fn first_database() -> Result<bool, JsValue> {
    let open = Function::new_with_args(
        "indexed",
        "return new Promise((resolve, reject) => {
             let made = false;
             const open = indexed.open('canary', 1);
             open.onupgradeneeded = () => { made = true; };
             open.onerror = () => reject(open.error);
             open.onsuccess = () => { open.result.close(); resolve(made); };
         })",
    );
    let opened = open.call1(&JsValue::NULL, &global(&["indexedDB"])?)?;
    let made = JsFuture::from(opened.unchecked_into::<Promise>()).await?;
    Ok(made.is_truthy())
}

#[wasm_bindgen_test]
async fn it_finds_no_file_of_another_test() -> Result<(), JsValue> {
    assert!(first_file().await?, "another test's file is here");
    Ok(())
}

#[wasm_bindgen_test]
async fn it_leaves_no_file_to_another_test() -> Result<(), JsValue> {
    assert!(first_file().await?, "another test's file is here");
    Ok(())
}

#[wasm_bindgen_test]
async fn it_finds_no_database_of_another_test() -> Result<(), JsValue> {
    assert!(first_database().await?, "another test's database is here");
    Ok(())
}

#[wasm_bindgen_test]
async fn it_leaves_no_database_to_another_test() -> Result<(), JsValue> {
    assert!(first_database().await?, "another test's database is here");
    Ok(())
}
