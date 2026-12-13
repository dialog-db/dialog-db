p = 'rust/dialog-repository/src/stack.rs'
s = open(p).read()

def rep(old, new):
    global s
    assert old in s, old[:200]
    s = s.replace(old, new, 1)

rep('''    /// A layer declared `active:` or under it, or declared an alias, by
    /// the stack fails the open with `InvalidPlacement`, and nothing is
    /// written. Declared in the schema, which a peer may have written,
    /// it is set aside: the stack opens without it and reports it.''', '''    /// A layer declared `active:` or under it, or declared an alias, by
    /// the stack fails the open with `InvalidPlacement`, and nothing is
    /// written. A commit declaring it in the schema is refused with
    /// `InvalidPlacement`: the head does not move, and the branch's stack
    /// opens with nothing set aside. One that arrives already written,
    /// by a pull, is set aside
    /// (`it_sets_aside_a_pulled_layer_declaration_no_stack_can_build`).''')
rep('''            branch
                .transaction()
                .assert(LayerDeclaration::new(name.parse()?, kind))
                .commit()
                .publish()
                .perform(&operator)
                .await?;
            assert_eq!(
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
    }''', '''            refused_in_the_schema(&branch, &operator, name, kind).await?;
        }
        Ok(())
    }

    /// A commit declaring `name` a `kind` layer in `branch`'s schema is
    /// refused with `InvalidPlacement`: the head does not move, nothing
    /// is written into `session:`, and the branch's stack opens with
    /// nothing set aside.
    async fn refused_in_the_schema(
        branch: &Branch,
        operator: &Operator,
        name: &str,
        kind: LayerType,
    ) -> Result<()> {
        let head = branch.revision();
        let committed = branch
            .transaction()
            .assert(LayerDeclaration::new(name.parse()?, kind))
            .commit()
            .publish()
            .perform(operator)
            .await;
        assert!(
            matches!(committed, Err(CommitError::InvalidPlacement { .. })),
            "{name} declared in the schema: {committed:?}"
        );
        branch.refresh(operator).await?;
        assert_eq!(branch.revision(), head, "{name}: the head did not move");
        assert_eq!(
            branch.overlay().revision().sequence,
            0,
            "{name}: nothing written into session:"
        );
        let stack = branch.stack().perform(operator).await?;
        assert_eq!(stack.layers(), implied_and([]), "{name}: nothing built");
        assert!(set_aside(&stack).is_empty(), "{name}: nothing set aside");
        Ok(())
    }

    /// Write `name`'s `dialog.layer/type` as `kind` into `branch` by a
    /// raw commit, as a peer on a release that does not refuse it would:
    /// the model of what arrives already written.
    async fn planted(
        branch: &Branch,
        operator: &Operator,
        name: &str,
        kind: &str,
    ) -> Result<()> {
        use dialog_corpus::{Fact, Instruction};
        branch
            .commit(futures_util::stream::iter(vec![Instruction::Assert(
                Fact {
                    the: crate::layer_type_attr(),
                    of: name.parse()?,
                    is: Value::Entity(kind.parse()?),
                },
                dialog_corpus::Cardinality::One,
            )]))
            .perform(operator)
            .await?;
        branch.refresh(operator).await?;
        Ok(())
    }''')

rep('''    /// A channel named under `memory:`, `session:` or `active:` is refused with
    /// `InvalidPlacement` when created at run time, and nothing is written
    /// into `session:`. Declared in the schema, which a peer may have
    /// written, it is set aside: the stack opens without it, reports it,
    /// and writes nothing.''', '''    /// A channel named under `memory:`, `session:` or `active:` is refused with
    /// `InvalidPlacement`, created at run time or declared in the schema
    /// by a commit, and nothing is written. One that arrives already
    /// written, by a pull, is set aside
    /// (`it_sets_aside_a_pulled_layer_declaration_no_stack_can_build`).''')
rep('''            branch
                .transaction()
                .assert(LayerDeclaration::new(name.parse()?, LayerType::Channel))
                .commit()
                .publish()
                .perform(&operator)
                .await?;
            branch.refresh(&operator).await?;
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
    }''', '''            refused_in_the_schema(&branch, &operator, name, LayerType::Channel).await?;
        }
        Ok(())
    }''')

# pulled test
start = s.index('    /// Layer declarations a peer wrote that this stack cannot build\n')
end = s.index('        let branch = repo.branch("main").open().perform(&operator).await?;\n        branch.set_upstream(&upstream)', start)
s = s[:start] + '''    /// Layer declarations a peer wrote that this stack cannot build
    /// arrive by a pull and never fail it: a type this release does not
    /// know (one a later release adds), an alias, a layer under
    /// `active:`, a channel under `memory:`, a durable layer outside
    /// `memory:<name>`. A commit of this release refuses each
    /// (`refused_in_the_schema`); the peer writes them by a raw commit,
    /// as a release without that check would. The stack opens with the
    /// layers it can build, reads the primary, reports the five, and
    /// refuses a write naming one with `UnboundLayer`, writing nothing.
    #[dialog_common::test]
    async fn it_sets_aside_a_pulled_layer_declaration_no_stack_can_build() -> Result<()> {
        let (operator, peer) = test_session_with_peer().await;
        let repo = test_repo(&operator, &peer).await;
        let upstream = repo.branch("upstream").open().perform(&operator).await?;
        let later: Entity = "session:later".parse()?;
        upstream
            .transaction()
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
        upstream.refresh(&operator).await?;
        for (name, kind) in [
            ("session:later", "queue:"),
            ("session:x", "alias:"),
            ("active:x", "session:"),
            ("memory:x", "channel:"),
            ("session:notes", "branch:"),
        ] {
            planted(&upstream, &operator, name, kind).await?;
        }

''' + s[end:]
rep('''        assert_eq!(
            set_aside(&stack),
            ["memory:x", "session:later", "session:x"]
        );''', '''        assert_eq!(
            set_aside(&stack),
            [
                "active:x",
                "memory:x",
                "session:later",
                "session:notes",
                "session:x"
            ]
        );''')

# drop unit test of misnamed durable (covered by the pull)
start = s.index('    /// A durable layer declared outside `memory:<name>` in the primary\'s\n')
end = s.index('    /// A commit declaring a durable layer under a name the stack would', start)
s = s[:start] + s[end:]
s = s.replace('    use crate::placement::{declarations, revision_entity, tree_value};', '    use crate::placement::{revision_entity, tree_value};')
open(p, 'w').write(s)
