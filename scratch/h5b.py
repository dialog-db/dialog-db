p = 'rust/dialog-repository/src/placement.rs'
s = open(p).read()
old = s[s.index('/// The declarations among `types`, the `dialog.layer/type` facts one'):]
old = old[:old.index('    (built, aside)\n}\n') + len('    (built, aside)\n}\n')]
new = '''/// The declarations among `types`, the `dialog.layer/type` facts one
/// place holds, by layer, and those set aside. A place that declares one
/// layer two ways declares it no way: the layer is set aside, and none
/// of its declarations is built.
pub(crate) fn declarations(
    types: impl IntoIterator<Item = Fact>,
) -> (HashMap<Entity, LayerType>, Vec<SetAsideLayer>) {
    let mut by_layer: Vec<(Entity, Vec<Value>)> = Vec::new();
    for fact in types {
        match by_layer.iter_mut().find(|(layer, _)| *layer == fact.of) {
            Some((_, values)) => values.push(fact.is),
            None => by_layer.push((fact.of, vec![fact.is])),
        }
    }
    let mut built = HashMap::new();
    let mut aside = Vec::new();
    for (layer, values) in by_layer {
        if let [value] = values.as_slice() {
            match declared(&layer, value) {
                Ok(kind) => {
                    built.insert(layer, kind);
                }
                Err(set) => aside.push(set),
            }
            continue;
        }
        let said: Vec<String> = values.iter().map(|value| format!("{value:?}")).collect();
        aside.push(SetAsideLayer {
            reason: format!(
                "dialog.layer/type of {layer} is declared {} ways in one place: {}",
                values.len(),
                said.join(", ")
            ),
            layer,
            declared: values[0].clone(),
        });
    }
    (built, aside)
}
'''
s = s.replace(old, new)
open(p, 'w').write(s)

p = 'rust/dialog-repository/src/stack.rs'
s = open(p).read()
anchor = '    /// A channel\'s log holds each tick until every reader has passed it:'
assert anchor in s
test = '''    /// The session store outranks the tree for a layer they both
    /// declare, a declaration it sets aside too: a layer the tree
    /// declares a session layer and another session wrote into the
    /// session store as a type this release does not know is not built,
    /// and is reported. A session store that declares one layer two ways
    /// declares it no way: it is set aside and not built. Neither fails
    /// the open, and the primary still reads.
    #[dialog_common::test]
    async fn it_sets_aside_what_the_session_store_declares_over_the_tree() -> Result<()> {
        let (operator, peer) = test_session_with_peer().await;
        let repo = test_repo(&operator, &peer).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let notes = layer("notes");
        branch
            .transaction()
            .assert(LayerDeclaration::new(notes.clone(), LayerType::Session))
            .assert(
                dialog_query::the!("doc/title")
                    .of("doc:0".parse::<Entity>()?)
                    .is("Kept".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        assert_eq!(
            branch.stack().perform(&operator).await?.layers(),
            implied_and([notes.clone()]),
            "the tree's declaration alone builds it"
        );

        branch.overlay().assert(
            dialog_query::the!("dialog.layer/type")
                .of(notes.clone())
                .is("queue:".parse::<Entity>()?),
        )?;
        let twice = layer("twice");
        for kind in ["session:", "channel:"] {
            branch.overlay().assert(
                dialog_query::the!("dialog.layer/type")
                    .of(twice.clone())
                    .is(kind.parse::<Entity>()?),
            )?;
        }
        let stack = branch.stack().perform(&operator).await?;
        assert_eq!(stack.layers(), implied_and([]), "neither is built");
        assert_eq!(
            set_aside(&stack),
            [notes.to_string(), twice.to_string()]
        );
        let doc: Entity = "doc:0".parse()?;
        assert_eq!(
            read::<String>(stack.query(), &operator, "doc/title", &doc).await?,
            [r#"String("Kept")"#]
        );
        Ok(())
    }

'''
s = s.replace(anchor, test + anchor, 1)
open(p, 'w').write(s)
