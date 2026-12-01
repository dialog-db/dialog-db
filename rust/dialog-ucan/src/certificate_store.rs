#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use dialog_capability::access::{Certificate, CertificateStore};
    use dialog_credentials::{Ed25519Signer, Signer};
    use dialog_effects::storage::{Directory, Location};
    use dialog_storage::resource::Resource;
    use dialog_storage::unique_name;
    use dialog_ucan_core::subject::Subject;
    use dialog_ucan_core::{DelegationBuilder, DelegationChain};
    use dialog_varsig::Principal;

    use crate::{Ucan, UcanDelegation};

    async fn generate_signer() -> Signer {
        Signer::from(Ed25519Signer::generate().await.unwrap())
    }

    async fn delegate(issuer: &Signer, audience: &Signer, subject: Subject) -> UcanDelegation {
        let delegation = DelegationBuilder::new()
            .issuer(issuer.clone())
            .audience(audience)
            .subject(subject)
            .command(vec!["storage".to_string()])
            .try_build()
            .await
            .unwrap();

        UcanDelegation::new(DelegationChain::new(delegation))
    }

    #[cfg(not(target_arch = "wasm32"))]
    type Store = dialog_storage::provider::FileSystem;

    #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
    type Store = dialog_storage::provider::IndexedDb;

    async fn open_store(name: &str) -> Store {
        let location = Location::new(Directory::Temp, name);
        Store::open(&location).await.unwrap()
    }

    #[dialog_common::test]
    async fn it_saves_and_lists_certificates() {
        let store = open_store(&unique_name("cert-save")).await;
        let space = generate_signer().await;
        let operator = generate_signer().await;

        let delegation = delegate(&space, &operator, Subject::Specific(space.did())).await;

        CertificateStore::<Ucan>::save(&store, &delegation)
            .await
            .unwrap();

        let certs = CertificateStore::<Ucan>::list(&store, &operator.did(), Some(&space.did()))
            .await
            .unwrap();

        assert_eq!(certs.len(), 1);
        assert_eq!(certs[0].issuer(), &space.did());
        assert_eq!(certs[0].audience(), &operator.did());
        assert_eq!(certs[0].subject(), Some(&space.did()));
    }

    #[dialog_common::test]
    async fn it_stores_powerline_certificates() {
        let store = open_store(&unique_name("cert-powerline")).await;
        let space = generate_signer().await;
        let operator = generate_signer().await;

        // Powerline: subject=None means it applies to any subject
        let delegation = delegate(&space, &operator, Subject::Any).await;
        CertificateStore::<Ucan>::save(&store, &delegation)
            .await
            .unwrap();

        // Listed under subject=None
        let certs = CertificateStore::<Ucan>::list(&store, &operator.did(), None)
            .await
            .unwrap();

        assert_eq!(certs.len(), 1);
        assert!(certs[0].subject().is_none());
    }

    #[dialog_common::test]
    async fn it_separates_powerline_from_specific() {
        let store = open_store(&unique_name("cert-separate")).await;
        let space = generate_signer().await;
        let operator = generate_signer().await;

        // Store both a specific and a powerline delegation
        let specific = delegate(&space, &operator, Subject::Specific(space.did())).await;
        let powerline = delegate(&space, &operator, Subject::Any).await;

        CertificateStore::<Ucan>::save(&store, &specific)
            .await
            .unwrap();
        CertificateStore::<Ucan>::save(&store, &powerline)
            .await
            .unwrap();

        // Specific query returns only the specific cert
        let specific_certs =
            CertificateStore::<Ucan>::list(&store, &operator.did(), Some(&space.did()))
                .await
                .unwrap();
        assert_eq!(specific_certs.len(), 1);
        assert_eq!(specific_certs[0].subject(), Some(&space.did()));

        // Powerline query returns only the powerline cert
        let powerline_certs = CertificateStore::<Ucan>::list(&store, &operator.did(), None)
            .await
            .unwrap();
        assert_eq!(powerline_certs.len(), 1);
        assert!(powerline_certs[0].subject().is_none());
    }

    #[dialog_common::test]
    async fn it_returns_empty_for_unknown_audience() {
        let store = open_store(&unique_name("cert-unknown")).await;
        let unknown = generate_signer().await.did();

        let certs = CertificateStore::<Ucan>::list(&store, &unknown, None)
            .await
            .unwrap();

        assert!(certs.is_empty());
    }

    #[dialog_common::test]
    async fn it_isolates_by_audience() {
        let store = open_store(&unique_name("cert-isolate")).await;
        let space = generate_signer().await;
        let operator1 = generate_signer().await;
        let operator2 = generate_signer().await;

        let delegation = delegate(&space, &operator1, Subject::Specific(space.did())).await;
        CertificateStore::<Ucan>::save(&store, &delegation)
            .await
            .unwrap();

        // operator2 should not see operator1's certificates
        let certs = CertificateStore::<Ucan>::list(&store, &operator2.did(), Some(&space.did()))
            .await
            .unwrap();

        assert!(certs.is_empty());
    }

    #[dialog_common::test]
    async fn it_stores_multiple_delegations_for_same_audience() {
        let store = open_store(&unique_name("cert-multi")).await;
        let space1 = generate_signer().await;
        let space2 = generate_signer().await;
        let operator = generate_signer().await;

        let d1 = delegate(&space1, &operator, Subject::Specific(space1.did())).await;
        let d2 = delegate(&space2, &operator, Subject::Specific(space2.did())).await;

        CertificateStore::<Ucan>::save(&store, &d1).await.unwrap();
        CertificateStore::<Ucan>::save(&store, &d2).await.unwrap();

        let certs1 = CertificateStore::<Ucan>::list(&store, &operator.did(), Some(&space1.did()))
            .await
            .unwrap();
        assert_eq!(certs1.len(), 1);

        let certs2 = CertificateStore::<Ucan>::list(&store, &operator.did(), Some(&space2.did()))
            .await
            .unwrap();
        assert_eq!(certs2.len(), 1);
    }

    #[dialog_common::test]
    async fn it_persists_certificates_across_opens() {
        let name = unique_name("cert-persist");
        let space = generate_signer().await;
        let operator = generate_signer().await;

        {
            let store = open_store(&name).await;
            let delegation = delegate(&space, &operator, Subject::Specific(space.did())).await;
            CertificateStore::<Ucan>::save(&store, &delegation)
                .await
                .unwrap();
        }

        let store = open_store(&name).await;
        let certs = CertificateStore::<Ucan>::list(&store, &operator.did(), Some(&space.did()))
            .await
            .unwrap();

        assert_eq!(certs.len(), 1);
    }

    mod volatile {
        use super::*;
        use dialog_storage::provider::Volatile;

        #[dialog_common::test]
        async fn it_saves_and_lists_certificates() {
            let store = Volatile::new();
            let space = generate_signer().await;
            let operator = generate_signer().await;

            let delegation = delegate(&space, &operator, Subject::Specific(space.did())).await;

            CertificateStore::<Ucan>::save(&store, &delegation)
                .await
                .unwrap();

            let certs = CertificateStore::<Ucan>::list(&store, &operator.did(), Some(&space.did()))
                .await
                .unwrap();

            assert_eq!(certs.len(), 1);
        }

        #[dialog_common::test]
        async fn it_finds_powerline_certificates() {
            let store = Volatile::new();
            let space = generate_signer().await;
            let operator = generate_signer().await;

            let delegation = delegate(&space, &operator, Subject::Any).await;
            CertificateStore::<Ucan>::save(&store, &delegation)
                .await
                .unwrap();

            let certs = CertificateStore::<Ucan>::list(&store, &operator.did(), None)
                .await
                .unwrap();

            assert_eq!(certs.len(), 1);
            assert!(certs[0].subject().is_none());
        }
    }

    mod prove {
        use super::*;
        use crate::scope::{Parameters, Scope};
        use dialog_capability::access::{Proof, Prove};
        use dialog_ucan_core::command::Command;
        use dialog_ucan_core::subject::Subject as UcanSubject;

        fn scope(subject: &Signer, command: &[&str]) -> Scope {
            Scope {
                subject: UcanSubject::Specific(subject.did()),
                command: Command(command.iter().map(|s| s.to_string()).collect()),
                parameters: Parameters::default(),
            }
        }

        #[dialog_common::test]
        async fn it_proves_with_direct_delegation() {
            let store = open_store(&unique_name("prove-direct")).await;
            let space = generate_signer().await;
            let operator = generate_signer().await;

            let delegation = delegate(&space, &operator, Subject::Specific(space.did())).await;
            CertificateStore::<Ucan>::save(&store, &delegation)
                .await
                .unwrap();

            let access = scope(&space, &["storage"]);
            let prove = Prove::<Ucan>::new(operator.did(), access);
            let proof = CertificateStore::<Ucan>::prove(&store, prove).await;

            assert!(
                proof.is_ok(),
                "direct delegation should prove: {:?}",
                proof.err()
            );
            assert!(!proof.unwrap().proofs().is_empty());
        }

        #[dialog_common::test]
        async fn it_proves_with_powerline_delegation() {
            let store = open_store(&unique_name("prove-powerline")).await;
            let space = generate_signer().await;
            let operator = generate_signer().await;

            let delegation = delegate(&space, &operator, Subject::Any).await;
            CertificateStore::<Ucan>::save(&store, &delegation)
                .await
                .unwrap();

            let access = scope(&space, &["storage"]);
            let prove = Prove::<Ucan>::new(operator.did(), access);
            let proof = CertificateStore::<Ucan>::prove(&store, prove).await;

            assert!(proof.is_ok(), "powerline should prove: {:?}", proof.err());
        }

        #[dialog_common::test]
        async fn it_fails_prove_without_delegation() {
            let store = open_store(&unique_name("prove-none")).await;
            let space = generate_signer().await;
            let operator = generate_signer().await;

            let access = scope(&space, &["storage"]);
            let prove = Prove::<Ucan>::new(operator.did(), access);
            let result = CertificateStore::<Ucan>::prove(&store, prove).await;

            assert!(result.is_err());
        }

        #[dialog_common::test]
        async fn it_fails_prove_for_wrong_audience() {
            let store = open_store(&unique_name("prove-wrong-aud")).await;
            let space = generate_signer().await;
            let operator1 = generate_signer().await;
            let operator2 = generate_signer().await;

            let delegation = delegate(&space, &operator1, Subject::Specific(space.did())).await;
            CertificateStore::<Ucan>::save(&store, &delegation)
                .await
                .unwrap();

            // operator2 has no delegation
            let access = scope(&space, &["storage"]);
            let prove = Prove::<Ucan>::new(operator2.did(), access);
            let result = CertificateStore::<Ucan>::prove(&store, prove).await;

            assert!(result.is_err());
        }

        #[dialog_common::test]
        async fn it_proves_self_authorization() {
            // When principal == subject, prove succeeds without any stored certs
            let store = open_store(&unique_name("prove-self")).await;
            let space = generate_signer().await;

            let access = scope(&space, &["storage"]);
            let prove = Prove::<Ucan>::new(space.did(), access);
            let proof = CertificateStore::<Ucan>::prove(&store, prove).await;

            assert!(proof.is_ok(), "self-authorization should succeed");
            // Self-auth proof has no delegation chain
            assert!(proof.unwrap().proofs().is_empty());
        }

        async fn delegate_with_expiration(
            issuer: &Signer,
            audience: &Signer,
            subject: Subject,
            expiration: dialog_ucan_core::time::timestamp::Timestamp,
        ) -> UcanDelegation {
            let delegation = DelegationBuilder::new()
                .issuer(issuer.clone())
                .audience(audience)
                .subject(subject)
                .command(vec!["storage".to_string()])
                .expiration(expiration)
                .try_build()
                .await
                .unwrap();

            UcanDelegation::new(DelegationChain::new(delegation))
        }

        #[dialog_common::test]
        async fn it_rejects_expired_delegation() {
            use dialog_capability::access::TimeRange;
            use dialog_ucan_core::time::timestamp::Timestamp;

            let store = open_store(&unique_name("prove-expired")).await;
            let space = generate_signer().await;
            let operator = generate_signer().await;

            // Create a delegation that expired 1 hour ago
            let now_secs = dialog_common::time::now()
                .duration_since(dialog_common::time::UNIX_EPOCH)
                .unwrap()
                .as_secs();
            let past = Timestamp::try_from((now_secs - 3600) as i128).unwrap();

            let delegation =
                delegate_with_expiration(&space, &operator, Subject::Specific(space.did()), past)
                    .await;

            CertificateStore::<Ucan>::save(&store, &delegation)
                .await
                .unwrap();

            // Request validity at "now", which is after the expiration
            let now = dialog_common::time::now()
                .duration_since(dialog_common::time::UNIX_EPOCH)
                .unwrap()
                .as_secs();
            let access = scope(&space, &["storage"]);
            let mut prove = Prove::<Ucan>::new(operator.did(), access);
            prove.duration = TimeRange {
                not_before: Some(now),
                expiration: Some(now + 60),
            };
            let result = CertificateStore::<Ucan>::prove(&store, prove).await;

            assert!(result.is_err(), "expired delegation should not prove");
        }

        #[dialog_common::test]
        async fn it_proves_via_powerline_chain() {
            // space delegates to intermediary via powerline (any subject),
            // intermediary re-delegates to operator for a specific subject.
            // prove should walk the chain: operator -> intermediary -> space.
            let store = open_store(&unique_name("prove-powerline-chain")).await;
            let space = generate_signer().await;
            let intermediary = generate_signer().await;
            let operator = generate_signer().await;

            // space -> intermediary (powerline)
            let d1 = delegate(&space, &intermediary, Subject::Any).await;
            CertificateStore::<Ucan>::save(&store, &d1).await.unwrap();

            // intermediary -> operator (specific subject = space)
            let d2 = delegate(&intermediary, &operator, Subject::Specific(space.did())).await;
            CertificateStore::<Ucan>::save(&store, &d2).await.unwrap();

            let access = scope(&space, &["storage"]);
            let prove = Prove::<Ucan>::new(operator.did(), access);
            let proof = CertificateStore::<Ucan>::prove(&store, prove).await;

            assert!(
                proof.is_ok(),
                "powerline chain should prove: {:?}",
                proof.err()
            );
            assert_eq!(proof.unwrap().proofs().len(), 2);
        }

        #[dialog_common::test]
        async fn it_fails_prove_for_wrong_subject() {
            let store = open_store(&unique_name("prove-wrong-subj")).await;
            let space1 = generate_signer().await;
            let space2 = generate_signer().await;
            let operator = generate_signer().await;

            // Delegated for space1 only
            let delegation = delegate(&space1, &operator, Subject::Specific(space1.did())).await;
            CertificateStore::<Ucan>::save(&store, &delegation)
                .await
                .unwrap();

            // Try to prove for space2
            let access = scope(&space2, &["storage"]);
            let prove = Prove::<Ucan>::new(operator.did(), access);
            let result = CertificateStore::<Ucan>::prove(&store, prove).await;

            assert!(result.is_err(), "wrong subject should not prove");
        }

        #[dialog_common::test]
        async fn it_proves_through_powerline_middle_link() {
            // space -> intermediary (specific) -> operator (powerline)
            // The intermediary has a powerline delegation to operator,
            // meaning operator can act on any subject the intermediary
            // has access to.
            let store = open_store(&unique_name("prove-mid-powerline")).await;
            let space = generate_signer().await;
            let intermediary = generate_signer().await;
            let operator = generate_signer().await;

            // space -> intermediary (specific for space)
            let d1 = delegate(&space, &intermediary, Subject::Specific(space.did())).await;
            CertificateStore::<Ucan>::save(&store, &d1).await.unwrap();

            // intermediary -> operator (powerline)
            let d2 = delegate(&intermediary, &operator, Subject::Any).await;
            CertificateStore::<Ucan>::save(&store, &d2).await.unwrap();

            let access = scope(&space, &["storage"]);
            let prove = Prove::<Ucan>::new(operator.did(), access);
            let proof = CertificateStore::<Ucan>::prove(&store, prove).await;

            assert!(
                proof.is_ok(),
                "chain through powerline middle should prove: {:?}",
                proof.err()
            );
            assert_eq!(proof.unwrap().proofs().len(), 2);
        }

        #[dialog_common::test]
        async fn it_proves_through_powerline_chain() {
            // space -> intermediary (powerline) -> operator (powerline)
            let store = open_store(&unique_name("prove-powerline-powerline")).await;
            let space = generate_signer().await;
            let intermediary = generate_signer().await;
            let operator = generate_signer().await;

            let d1 = delegate(&space, &intermediary, Subject::Any).await;
            CertificateStore::<Ucan>::save(&store, &d1).await.unwrap();

            let d2 = delegate(&intermediary, &operator, Subject::Any).await;
            CertificateStore::<Ucan>::save(&store, &d2).await.unwrap();

            let access = scope(&space, &["storage"]);
            let prove = Prove::<Ucan>::new(operator.did(), access);
            let proof = CertificateStore::<Ucan>::prove(&store, prove).await;

            assert!(
                proof.is_ok(),
                "powerline -> powerline chain should prove: {:?}",
                proof.err()
            );
            assert_eq!(proof.unwrap().proofs().len(), 2);
        }

        #[dialog_common::test]
        async fn it_proves_when_audience_is_subject() {
            // Space delegates to itself (audience == subject). This happens
            // when a space grants itself capabilities for internal operations.
            let store = open_store(&unique_name("prove-audience-is-subject")).await;
            let space = generate_signer().await;

            let delegation = delegate(&space, &space, Subject::Specific(space.did())).await;
            CertificateStore::<Ucan>::save(&store, &delegation)
                .await
                .unwrap();

            // A different operator tries to prove via the self-delegation
            let operator = generate_signer().await;
            let d2 = delegate(&space, &operator, Subject::Specific(space.did())).await;
            CertificateStore::<Ucan>::save(&store, &d2).await.unwrap();

            let access = scope(&space, &["storage"]);
            let prove = Prove::<Ucan>::new(operator.did(), access);
            let proof = CertificateStore::<Ucan>::prove(&store, prove).await;

            assert!(
                proof.is_ok(),
                "should prove via direct delegation: {:?}",
                proof.err()
            );
        }
    }

    /// The file a store holds for `delegation`'s one certificate, and the
    /// names in its directory.
    #[cfg(not(target_arch = "wasm32"))]
    async fn stored_file(
        store: &Store,
        audience: &Signer,
        subject: &Signer,
    ) -> (std::path::PathBuf, Vec<String>) {
        let dir = store
            .certificate()
            .and_then(|root| root.resolve(audience.did().as_ref()))
            .and_then(|dir| dir.resolve(&subject.did().to_string()))
            .unwrap();
        let names = dir.list().await.unwrap();
        assert_eq!(names.len(), 1, "one certificate file: {names:?}");
        let path = std::path::PathBuf::try_from(dir.resolve(&names[0]).unwrap()).unwrap();
        (path, names)
    }

    /// Saving a delegation the store already holds leaves its certificate
    /// file in place: the same file, under the same name, with nothing
    /// staged beside it. A file is named by its content's hash, so the one
    /// already there holds the bytes a save would write. Rewriting it
    /// would rename a new file over the name, and a directory listing
    /// running meanwhile may then miss the certificate on some
    /// filesystems (btrfs; see `a_certificate_saved_again_is_listed_throughout`).
    ///
    /// Native and unix only: it compares the file's inode. On wasm the
    /// store is IndexedDB, whose save is one `put` that lists no file, and
    /// `it_saves_and_lists_certificates` pins a save and a list there.
    #[cfg(all(not(target_arch = "wasm32"), unix))]
    #[dialog_common::test]
    async fn a_certificate_saved_again_is_left_in_place() {
        use std::os::unix::fs::MetadataExt as _;

        let store = open_store(&unique_name("cert-in-place")).await;
        let space = generate_signer().await;
        let operator = generate_signer().await;
        let delegation = delegate(&space, &operator, Subject::Specific(space.did())).await;
        CertificateStore::<Ucan>::save(&store, &delegation)
            .await
            .unwrap();
        let (path, names) = stored_file(&store, &operator, &space).await;
        let inode = std::fs::metadata(&path).unwrap().ino();

        for _ in 0..3 {
            CertificateStore::<Ucan>::save(&store, &delegation)
                .await
                .unwrap();
        }

        let (again, names_again) = stored_file(&store, &operator, &space).await;
        assert_eq!((&again, &names_again), (&path, &names));
        assert_eq!(
            std::fs::metadata(&again).unwrap().ino(),
            inode,
            "a re-save replaced the certificate file"
        );
    }

    /// A certificate file that does not hold its certificate whole, as an
    /// older release's interrupted save could leave it (it truncated, then
    /// wrote), is rewritten whole by the next save of the delegation, and
    /// lists again.
    ///
    /// Native only: it truncates the file on disk. On wasm the store is
    /// IndexedDB, which never left a record half written.
    #[cfg(not(target_arch = "wasm32"))]
    #[dialog_common::test]
    async fn a_certificate_file_left_partial_is_rewritten_on_save() {
        let store = open_store(&unique_name("cert-partial")).await;
        let space = generate_signer().await;
        let operator = generate_signer().await;
        let delegation = delegate(&space, &operator, Subject::Specific(space.did())).await;
        CertificateStore::<Ucan>::save(&store, &delegation)
            .await
            .unwrap();
        let (path, _) = stored_file(&store, &operator, &space).await;
        let whole = std::fs::read(&path).unwrap();
        std::fs::write(&path, &whole[..whole.len() / 2]).unwrap();
        let listed = |store: &Store| {
            let (audience, subject) = (operator.did(), space.did());
            let store = store.clone();
            async move {
                CertificateStore::<Ucan>::list(&store, &audience, Some(&subject))
                    .await
                    .unwrap()
                    .len()
            }
        };
        assert_eq!(listed(&store).await, 0, "a partial file does not list");

        CertificateStore::<Ucan>::save(&store, &delegation)
            .await
            .unwrap();

        assert_eq!(std::fs::read(&path).unwrap(), whole);
        assert_eq!(listed(&store).await, 1);
    }

    /// A certificate read while another opener of the same store saves it
    /// again is listed exactly once: re-saving a delegation already held
    /// neither takes its certificate away from a concurrent reader, even
    /// for a moment, nor lists the copy being saved beside it. Two stores
    /// open one directory, on two threads, as two processes of one profile
    /// would; the window a save leaves is a race, so the writer saves many
    /// times and the reader lists until it is done.
    ///
    /// It holds because a re-save changes nothing on disk
    /// (`a_certificate_saved_again_is_left_in_place`). An atomic rewrite
    /// was not enough: on btrfs a rename over a name moves its directory
    /// entry, and a listing running meanwhile missed the certificate in
    /// about 1% of lists, as CI's temp directory showed. On ext4 the race
    /// cannot show, as a rename rewrites the entry in place. What a
    /// concurrent list can still miss is a certificate being saved for the
    /// first time, or rewritten because its file was not whole: until its
    /// rename lands it is absent, and a list during the rename may or may
    /// not see it. Every other certificate in the directory lists, as a
    /// listing returns each entry left unchanged while it runs.
    ///
    /// Native only, as the race needs two threads over one directory. On
    /// wasm the store is IndexedDB, where a save is one `put` in a
    /// `readwrite` transaction that no reader sees half-applied; there
    /// `it_saves_and_lists_certificates` and
    /// `it_persists_certificates_across_opens` in this module pin a save
    /// and a list with one reader. No test covers a concurrent reader on
    /// the web.
    #[cfg(not(target_arch = "wasm32"))]
    #[dialog_common::test]
    async fn a_certificate_saved_again_is_listed_throughout() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};

        let name = unique_name("cert-resave");
        let space = generate_signer().await;
        let operator = generate_signer().await;
        let delegation = delegate(&space, &operator, Subject::Specific(space.did())).await;
        CertificateStore::<Ucan>::save(&open_store(&name).await, &delegation)
            .await
            .unwrap();

        let runtime = || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
        };
        let done = Arc::new(AtomicBool::new(false));
        let writing = {
            let (done, name) = (Arc::clone(&done), name.clone());
            std::thread::spawn(move || {
                runtime().block_on(async move {
                    let store = open_store(&name).await;
                    for _ in 0..2000 {
                        CertificateStore::<Ucan>::save(&store, &delegation)
                            .await
                            .unwrap();
                    }
                });
                done.store(true, Ordering::Release);
            })
        };
        let (audience, subject) = (operator.did(), space.did());
        let reading = std::thread::spawn(move || {
            runtime().block_on(async move {
                let store = open_store(&name).await;
                let (mut missed, mut doubled, mut reads) = (0usize, 0usize, 0usize);
                while !done.load(Ordering::Acquire) {
                    let certs = CertificateStore::<Ucan>::list(&store, &audience, Some(&subject))
                        .await
                        .unwrap();
                    reads += 1;
                    match certs.len() {
                        0 => missed += 1,
                        1 => {}
                        _ => doubled += 1,
                    }
                }
                (missed, doubled, reads)
            })
        });
        writing.join().unwrap();
        let (missed, doubled, reads) = reading.join().unwrap();
        assert_eq!(
            (missed, doubled),
            (0, 0),
            "of {reads} lists during a re-save, {missed} missed the certificate and \
             {doubled} listed it more than once"
        );
    }
}
