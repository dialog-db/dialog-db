p = 'rust/dialog-repository/src/stack.rs'
s = open(p).read()

def rep(old, new):
    global s
    assert old in s, old
    s = s.replace(old, new, 1)

# alias / active test
rep('''    /// A layer declared `active:` or under it, or declared an alias, in
    /// the schema or by the stack, fails the open with
    /// `InvalidPlacement`, and nothing is written.''', '''    /// A layer declared `active:` or under it, or declared an alias, by
    /// the stack fails the open with `InvalidPlacement`, and nothing is
    /// written. Declared in the schema, which a peer may have written,
    /// it is set aside: the stack opens without it and reports it.''')
rep('''            branch.refresh(&operator).await?;
            let opened = branch.stack().perform(&operator).await;
            assert!(
                matches!(opened, Err(CommitError::InvalidPlacement { .. })),
                "{name} declared in the schema: {:?}",
                opened.err()
            );
            assert_eq!(
                branch.overlay().revision().sequence,
                0,
                "{name}: nothing written"
            );
        }
        Ok(())
    }''', '''            assert_eq!(
                branch.overlay().revision().sequence,
                0,
                "{name}: nothing written"
            );
            branch.refresh(&operator).await?;
            let stack = branch.stack().perform(&operator).await?;
            assert_eq!(stack.layers(), implied_and([]), "{name}: not built");
            assert_eq!(
                set_aside(&stack),
                [name.to_string()],
                "{name} declared in the schema is set aside"
            );
        }
        Ok(())
    }

    /// The layers `stack` set aside, by name.
    fn set_aside(stack: &Stack) -> Vec<String> {
        stack
            .set_aside()
            .iter()
            .map(|aside| aside.layer.to_string())
            .collect()
    }''')

# channel test
rep('''    /// A channel named under `memory:`, `session:` or `active:` is refused with
    /// `InvalidPlacement`, declared in the schema or created at run time,
    /// and nothing is written into `session:`.''', '''    /// A channel named under `memory:`, `session:` or `active:` is refused with
    /// `InvalidPlacement` when created at run time, and nothing is written
    /// into `session:`. Declared in the schema, which a peer may have
    /// written, it is set aside: the stack opens without it, reports it,
    /// and writes nothing.''')
rep('''            branch.refresh(&operator).await?;
            let opened = branch.stack().perform(&operator).await;
            assert!(
                matches!(opened, Err(CommitError::InvalidPlacement { .. })),
                "{name}: {:?}",
                opened.err()
            );
            assert_eq!(
                branch.overlay().revision().sequence,
                0,
                "{name}: nothing written"
            );
        }
        Ok(())
    }''', '''            branch.refresh(&operator).await?;
            let stack = branch.stack().perform(&operator).await?;
            assert_eq!(stack.layers(), implied_and([]), "{name}: not built");
            assert_eq!(set_aside(&stack), [name.to_string()], "{name}");
            assert_eq!(
                branch.overlay().revision().sequence,
                0,
                "{name}: nothing written"
            );
        }
        Ok(())
    }

    /// Layer declarations a peer wrote that this stack cannot build
    /// arrive by a pull and never fail it: a type this release does not
    /// know (one a later release adds), an alias, a channel under
    /// `memory:`. The stack opens with the layers it can build, reads
    /// the primary, reports the three, and refuses a write naming one
    /// with `UnboundLayer`, writing nothing. A durable layer outside
    /// `memory:<name>`, refused at the commit, is set aside by the same
    /// check when an older peer wrote it
    /// (`it_sets_aside_a_misnamed_durable_declaration`).
    #[dialog_common::test]
    async fn it_sets_aside_a_pulled_layer_declaration_no_stack_can_build() -> Result<()> {
        let (operator, peer) = test_session_with_peer().await;
        let repo = test_repo(&operator, &peer).await;
        let upstream = repo.branch("upstream").open().perform(&operator).await?;
        let later: Entity = "session:later".parse()?;
        upstream
            .transaction()
            .assert(
                dialog_query::the!("dialog.layer/type")
                    .of(later.clone())
                    .is("queue:".parse::<Entity>()?),
            )
            .assert(LayerDeclaration::new(
                "session:x".parse()?,
                LayerType::Alias,
            ))
            .assert(LayerDeclaration::new(
                "memory:x".parse()?,
                LayerType::Channel,
            ))
            .assert(LayerDeclaration::new(layer("state"), LayerType::Session))
            .assert(
                dialog_query::the!("doc/title")
                    .of("doc:0".parse::<Entity>()?)
                    .is("Upstream".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let branch = repo.branch("main").open().perform(&operator).await?;
        branch.set_upstream(&upstream).perform(&operator).await?;
        branch
            .pull(crate::Download::MinimalRanges)
            .perform(&operator)
            .await?;
        let stack = branch.stack().perform(&operator).await?;
        assert_eq!(stack.layers(), implied_and([layer("state")]));
        assert_eq!(
            set_aside(&stack),
            ["memory:x", "session:later", "session:x"]
        );
        let doc: Entity = "doc:0".parse()?;
        assert_eq!(
            read::<String>(stack.query(), &operator, "doc/title", &doc).await?,
            [r#""Upstream""#]
        );

        let before = branch.revision();
        let refused = stack
            .assert(
                dialog_query::the!("ui/note")
                    .of(doc.clone())
                    .is("aside".to_string())
                    .at(later.clone()),
            )
            .perform(&operator)
            .await;
        assert!(
            matches!(
                &refused,
                Err(CommitError::UnboundLayer { layer, .. }) if *layer == later.to_string()
            ),
            "{:?}",
            refused.err()
        );
        branch.refresh(&operator).await?;
        assert_eq!(branch.revision(), before, "nothing written");
        Ok(())
    }''')

# durable test: keep (stack's own declaration). Add unit test for misnamed durable through the read path.
rep('''    /// A commit declaring a durable layer under a name the stack would
    /// refuse to open,''', '''    /// A durable layer declared outside `memory:<name>` in the primary's
    /// tree or session store, which only a peer without the commit's
    /// check can write, is set aside rather than built, by the check
    /// that reads every declaration of the two
    /// (`placement::declarations`).
    #[test]
    fn it_sets_aside_a_misnamed_durable_declaration() -> Result<()> {
        let fact = |of: &str, kind: LayerType| -> Result<dialog_corpus::Fact> {
            Ok(dialog_corpus::Fact {
                the: crate::layer_type_attr(),
                of: of.parse()?,
                is: dialog_corpus::Value::Entity(kind.entity()),
                cause: None,
            })
        };
        let (built, aside) = crate::placement::declarations([
            fact("session:notes", LayerType::Branch)?,
            fact("memory:..", LayerType::Branch)?,
            fact("memory:notes", LayerType::Branch)?,
        ]);
        assert_eq!(
            built.into_iter().collect::<Vec<_>>(),
            [("memory:notes".parse()?, LayerType::Branch)]
        );
        let mut aside: Vec<String> = aside.iter().map(|a| a.layer.to_string()).collect();
        aside.sort();
        assert_eq!(aside, ["memory:..", "session:notes"]);
        Ok(())
    }

    /// A commit declaring a durable layer under a name the stack would
    /// refuse to open,''')
open(p, 'w').write(s)
