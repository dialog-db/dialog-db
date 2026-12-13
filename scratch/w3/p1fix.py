exec(open('../../scratch/w3/edit.py').read())
edit('src/stack.rs',[("""    /// A channel's log holds each tick until every reader has passed it:""","""    /// A rule this replica did not write, here one a peer's sync brought
    /// that writes `dialog.layer/type` into the layer edits go to, breaks
    /// no local commit that fires it: the declaration lands where the
    /// rule put it, a fact in a layer that no stack reads as a
    /// declaration, the stack's layers are as before, and a program can
    /// retract it again by an ordinary commit naming that layer.
    #[dialog_common::test]
    async fn it_commits_what_fires_a_pulled_rule_declaring_a_layer_into_a_layer() -> Result<()> {
        let (operator, peer) = test_session_with_peer().await;
        let repo = test_repo(&operator, &peer).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let state = declare_state(&branch, &operator).await?;
        let declare: InductiveRule = serde_json::from_value(serde_json::json!({
            "assert!": {
                "with": { "kind": { "the": "dialog.layer/type", "as": "Entity", "pick": "last" } }
            },
            "when": [
                {
                    "assert": {
                        "with": {
                            "doc": { "the": "cmd.mark/doc", "as": "Entity" },
                            "kind": { "the": "cmd.mark/kind", "as": "Entity" }
                        }
                    },
                    "where": {
                        "doc": { "?": { "name": "this" } },
                        "kind": { "?": { "name": "kind" } }
                    }
                }
            ]
        }))?;
        branch
            .transact(|transaction| {
                let declare = declare.clone();
                async move { Ok::<_, CommitError>(transaction.assert(declare)) }
            })
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        let stack = branch.stack().perform(&operator).await?;
        let memory = ephemeral(&stack, &state).expect("the state layer").clone();
        stack.select(Some(state.clone())).perform(&operator).await?;
        let layers = stack.layers();

        let other = layer("other");
        let mut marked = Changes::new();
        dialog_query::the!("cmd.mark/doc")
            .of(Entity::from_str("cmd:1")?)
            .is(other.clone())
            .assert(&mut marked);
        dialog_query::the!("cmd.mark/kind")
            .of(Entity::from_str("cmd:1")?)
            .is(session_layer())
            .assert(&mut marked);
        stack.invoke(marked).perform(&operator).await?;
        assert_eq!(
            held(&memory, "dialog.layer/type", &other)?.len(),
            1,
            "the declaration lands where the rule put it"
        );
        assert_eq!(stack.layers(), layers, "and declares nothing");
        stack
            .retract(
                dialog_query::the!("dialog.layer/type")
                    .of(other.clone())
                    .is(session_layer())
                    .at(state.clone()),
            )
            .perform(&operator)
            .await?;
        assert!(
            held(&memory, "dialog.layer/type", &other)?.is_empty(),
            "retracted by an ordinary commit"
        );
        Ok(())
    }

    /// A channel's log holds each tick until every reader has passed it:""")])
edit('src/placement.rs',[("""/// builds from the primary's tree and its session store alone, so a
/// declaration written into a layer would be read by nothing. Refused
/// with [`CommitError::InvalidPlacement`] before anything is settled.
pub(crate) fn refuse_layered_declarations(shares: &[(Entity, Changes)]) -> Result<(), CommitError> {
    let declares = layer_type_attr();
    let primary = memory_layer();
    for (layer, share) in shares.iter().filter(|(layer, _)| *layer != primary) {
        let declared = share
            .iter()
            .map(|(of, the, _)| (of, the))
            .chain(share.iter_in().map(|(_, of, the, _)| (of, the)))
            .find(|(_, the)| **the == declares);""","""/// builds from the primary's tree and its session store alone, so a
/// declaration written into a layer would be read by nothing. Refused
/// with [`CommitError::InvalidPlacement`] before anything is settled.
/// A retraction is not refused: a declaration already in a layer, which
/// a rule a peer wrote may have put there, can always be taken back.
pub(crate) fn refuse_layered_declarations(shares: &[(Entity, Changes)]) -> Result<(), CommitError> {
    let declares = layer_type_attr();
    let primary = memory_layer();
    for (layer, share) in shares.iter().filter(|(layer, _)| *layer != primary) {
        let declared = share
            .iter()
            .chain(share.iter_in().map(|(_, of, the, change)| (of, the, change)))
            .filter(|(_, _, change)| matches!(change, Change::Assert(..)))
            .map(|(of, the, _)| (of, the))
            .find(|(_, the)| **the == declares);""")])
edit('src/repository/branch/transaction/batch.rs',[("""        let (derived, primary) = route_shares(round, &held)?;
        // A rule that writes a declaration into a layer is refused as a
        // link that does.
        refuse_layered_declarations(&derived)?;
        changes.merge(primary);""","""        // What a rule derived is not refused as the link's own writes are:
        // the rule may be one a peer wrote, and data this replica did not
        // write never makes its commits fail. A declaration it writes into
        // a layer lands there, read by nothing, and one no stack can build
        // is set aside by the stack that opens it ([`crate::SetAsideLayer`]).
        let (derived, primary) = route_shares(round, &held)?;
        changes.merge(primary);"""),
("""    // A declaration a rule wrote is refused as one the link wrote: the
    // check above saw the link's own writes alone, and a layer no stack
    // can open must not land either way.
    refuse_unbuildable_layers(changes.iter().chain(ticks.iter().flatten().flat_map(
        |(_, share)| {
            share.iter().chain(
                share
                    .iter_in()
                    .map(|(_, of, the, change)| (of, the, change)),
            )
        },
    )))?;
""","")])
