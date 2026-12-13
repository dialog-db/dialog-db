p = 'rust/dialog-notation/tests/conformance.rs'
s = open(p).read()
anchor = '#[dialog_common::test]\nasync fn it_keeps_the_layered_list_as_its_rule_derives_it() -> Result<()> {'
assert s.count(anchor) == 1
test = '''/// A todo's title is elected across the shown layers (`:todo/visible-title`,
/// `(max ?rank)`): renaming it in the layer edits go to, and hiding that
/// layer so the title elected falls back to Base's, each only set holes
/// of the todo's row, which stays the row it was: no row is added,
/// removed or moved, so a page keeps the element, and the input focused
/// in it.
#[dialog_common::test]
async fn it_sets_an_elected_title_in_place_when_it_is_renamed_or_its_layer_hidden() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let main = repo.branch("main").open().perform(&env).await?;
    let stack = main.stack().perform(&env).await?;
    let select = "(select (cfg:sidebar :todo/list {:html ?html}))";
    let mut kept = Kept::open(stack, LAYERED, select, LIST_LEVELS, &env)
        .await?
        .drawn()?;
    kept.poll().await?;
    kept.change(r#"(:todo/add! {:title "Milk" :at 1})"#).await?;
    kept.change(r#"(:todo/create-layer! {:name "draft"})"#)
        .await?;
    kept.change("(:todo/select-layer! {:layer memory:draft})")
        .await?;
    let checked = checked(
        &mut kept.analyzer.clone(),
        "(select (?todo :todo/visible-title {:title ?title}))",
    )?;
    let mut todos = Vec::new();
    for form in dialog_notation::answer(&kept.stack, &checked, kept.env)
        .await
        .forms
    {
        let dialog_notation::Answer::Rows(rows) = form.answered? else {
            bail!("no rows");
        };
        todos.extend(rows.iter().map(ToString::to_string));
    }
    let [todo] = todos.as_slice() else {
        bail!("one todo: {todos:?}");
    };
    let todo = todo
        .split_whitespace()
        .nth(1)
        .context("the todo's entity")?
        .to_string();
    for (step, text, title) in [
        (
            "renamed in draft, which wins",
            format!(r#"(:todo/rename! {{:item {todo} :title "Oat milk"}})"#),
            "Oat milk",
        ),
        (
            "draft hidden, so Base's title wins again",
            "(:todo/hide-layer! {:layer memory:draft :hidden true})".to_string(),
            "Milk",
        ),
    ] {
        let edits = kept.change(&text).await?;
        kept.conforms(step).await?;
        assert!(!edits.is_empty(), "{step}: something changed");
        assert!(
            edits.iter().all(|edit| matches!(edit, Edit::Set { .. })),
            "{step}: the row is set in place, {edits:?}"
        );
        assert!(kept.page()?.contains(&format!("value=\\"{title}\\"")), "{step}: {}", kept.page()?);
    }
    Ok(())
}

'''
s = s.replace(anchor, test + anchor)
open(p, 'w').write(s)
