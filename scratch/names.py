from pathlib import Path

p = Path("rust/dialog-notation/tests/layered_todo.rs")
s = p.read_text()
start = s.index("/// A name typed into the create form that makes no layer creates nothing")
end = s.index("/// The table on the filesystem provider, then row 6")
new = '''/// The names no layer can have (`layer/memory`): empty, which is Base's,
/// with a space, shaped like a path, or holding a `:`.
const NO_LAYER: [&str; 6] = ["", "my draft", "../x", "a/b", "..", "a:b"];

/// Each name of [`NO_LAYER`] typed into the create form creates nothing
/// and writes nothing: no op, no rank, no declaration, the branch where
/// it was.
async fn creates_no_layer<E: Writer>(at: &mut Session<'_, E>) -> Result<()> {
    let revision = at.host.branch().revision();
    let declared = at
        .rows("(select (?layer :layer/type ?type))")
        .await?;
    for (time, name) in NO_LAYER.iter().enumerate() {
        let ops = at.create(name, time as f64).await?;
        ensure!(ops.is_empty(), "{name:?} changes nothing shown: {ops:?}");
    }
    assert_eq!(at.labels()?, ["Base"]);
    assert_eq!(
        at.rows("(select (?layer :layer/rank ?rank))").await?,
        ["(app.layer :memory rank: 0)"]
    );
    assert_eq!(
        at.rows("(select (?layer :layer/type ?type))").await?,
        declared,
        "no layer declared"
    );
    assert_eq!(at.host.branch().revision(), revision, "nothing written");
    Ok(())
}

#[dialog_common::test]
async fn it_creates_no_layer_of_a_name_no_layer_can_have() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut at = Session::open(branch, true, &env).await?;
    creates_no_layer(&mut at).await
}

#[cfg(not(target_arch = "wasm32"))]
#[path = "../examples/layered_todo/store.rs"]
mod store;

/// [`creates_no_layer`] on the filesystem provider, where a name shaped
/// like a path would be one: nothing is written beside the notebook's
/// directory, and the notebook opens again, Base alone. Native only: the
/// filesystem provider is the native one; the volatile provider, which
/// keys by the raw string, runs the same names in
/// `it_creates_no_layer_of_a_name_no_layer_can_have`, in the browser too.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_creates_no_layer_of_a_name_no_layer_can_have_on_a_filesystem_stack() -> Result<()> {
    let outer = tempfile::tempdir()?;
    let root = outer.path().join("notebook");
    std::fs::create_dir(&root)?;
    let (env, branch) = store::open(&root).await?;
    let mut at = Session::open(branch, true, &env).await?;
    creates_no_layer(&mut at).await?;
    let beside: Vec<_> = std::fs::read_dir(outer.path())?
        .map(|entry| entry.map(|entry| entry.file_name()))
        .collect::<Result<_, _>>()?;
    assert_eq!(beside, ["notebook"], "nothing written beside the notebook");
    drop(at);
    drop(env);
    let (env, branch) = store::open(&root).await?;
    let at = Session::open(branch, false, &env).await?;
    assert_eq!(at.labels()?, ["Base"], "the notebook opens again");
    Ok(())
}

'''
s = s[:start] + new + s[end:]
p.write_text(s)
