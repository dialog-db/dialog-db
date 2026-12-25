//! A rule about syntax written on one replica, stored, pushed, and found by a
//! second that holds none of its blocks, which expands a form by it as the
//! first does.

use anyhow::{Context as _, Result};
use dialog_credentials::Credential;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_notation::syntax_rules::{Rules, expand_stored, stored, told};
use dialog_notation::{Error, Syntax, read};
use dialog_peer::helpers::{test_session_with_peer, unique_name};
use dialog_peer::{Peer, Session};
use dialog_query::definition::syntax::SyntaxRule;
use dialog_remote_fs::FsAddress;
use dialog_repository::{
    Branch, ConnectedReplica, Download, RepositoryExt as _, SiteAddress, contact,
};
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use dialog_varsig::Did;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

fn tree(text: &str) -> Result<Syntax> {
    let forms = read(text)?;
    let [form] = forms.as_slice() else {
        anyhow::bail!("{text} is one form");
    };
    Ok(Syntax::try_from(form)?)
}

fn trees(texts: &[&str]) -> Result<Vec<Syntax>> {
    texts.iter().map(|text| tree(text)).collect()
}

/// The claim of the relation `app/do` reaches its result through.
const CLAIM: &str = "(claim (:app.do/part* any) :app.do.form/part)";

/// A greeting is the write of a fact, its relation one of the author's.
const GREET: &str = "(deduce {
  :when   #{(?f :syntax/form `(app/greet ?who ?what))}
  :assert #{(?f :syntax/expansion* `(assert (?who :app/greeting ?what)))}})";

/// One that expands to a form of another operator.
const HAIL: &str = "(deduce {
  :when   #{(?f :syntax/form `(app/hail ?who))}
  :assert #{(?f :syntax/expansion* `(app/greet ?who \"hail\"))}})";

/// Two that reach the result through a relation of their author's, with a set
/// and runs in the pattern and the template.
const DO: [&str; 2] = [
    "(deduce {
      :when   #{(?f :syntax/form `(app/do {:effect #{... (assert ?facts) ...} ... ?keys}))
                (?facts collection/member ?fact)}
      :assert #{(?f :app.do/part* ?fact)}})",
    "(deduce {
      :when   #{(?f :app.do/part* ?fact)}
      :assert #{(?f :syntax/expansion* `(assert ?fact))}})",
];

/// Forms of each, and what they come to.
const FORMS: [&str; 3] = [
    "(app/greet person:1 \"hello\")",
    "(app/hail person:2)",
    "(app/do {:effect #{(assert (person:3 :app/name \"C\"))} :why \"so\"})",
];

fn rules() -> Result<Vec<SyntaxRule>> {
    let claims = trees(&[CLAIM])?;
    let written = [GREET, HAIL].into_iter().chain(DO);
    written
        .map(|rule| Ok(stored(&tree(rule)?, &claims)?))
        .collect()
}

/// The replica of `subject` that the peer `did` serves at `address`.
async fn connect(
    did: Did,
    address: &SiteAddress,
    subject: Did,
    session: &Peer<VolatileSpace, Session>,
) -> Result<ConnectedReplica> {
    (contact(&did).add_address(address.clone()).name("origin"))
        .perform(session)
        .await?;
    let replica = contact(&did).connect().repository(subject).open();
    Ok(replica.perform(session).await?)
}

/// A replica at the head of an upstream that stores `rules`, holding none of
/// its blocks.
async fn replica(rules: Vec<SyntaxRule>) -> Result<(Peer<VolatileSpace, Session>, Branch)> {
    let (writer, profile) = test_session_with_peer().await;
    let repository = (profile.space(unique_name("syntax-rules")).create())
        .perform(&writer)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("syntax-rules"));
    let site = FileSystem::open(&location).await?;
    (repository.did().credential().key("self"))
        .save(Credential::Signer(repository.credential().clone()))
        .perform(&site)
        .await?;
    let address = SiteAddress::Fs(FsAddress::new(location));
    let remote = connect(profile.did(), &address, repository.did(), &writer).await?;
    let upstream = repository.branch("main").open().perform(&writer).await?;
    let served = remote.branch("main").open().perform(&writer).await?;
    upstream.set_upstream(served).perform(&writer).await?;
    for rule in rules {
        #[allow(deprecated)]
        (upstream.transaction().assert(rule).commit().publish())
            .perform(&writer)
            .await?;
    }
    upstream.push().perform(&writer).await?.context("push")?;

    let (reader, peer) = test_session_with_peer().await;
    let access = repository.access();
    let granted = access.claim(&repository).delegate(peer.did());
    peer.access()
        .save(granted.perform(&writer).await?)
        .perform(&reader)
        .await?;
    let replica = (peer.space(unique_name("replica")).open())
        .perform(&reader)
        .await?;
    let origin = connect(profile.did(), &address, repository.did(), &reader).await?;
    let branch = replica.branch("main").open().perform(&reader).await?;
    let tracked = origin.branch("main").open().perform(&reader).await?;
    branch.set_upstream(tracked).perform(&reader).await?;
    (branch.pull(Download::MinimalRanges).perform(&reader))
        .await?
        .context("the replica adopts the head")?;
    Ok((reader, branch))
}

/// What a form comes to by the rules a second replica finds is what it comes
/// to by the rules as their author wrote them.
#[dialog_common::test]
async fn it_expands_a_form_by_the_rules_another_replica_stored() -> Result<()> {
    let forms = trees(&FORMS)?;
    let (reader, branch) = replica(rules()?).await?;
    let compiled = expand_stored(&forms, &mut branch.syntax_rules(), &reader).await?;
    assert!(compiled.unread.is_empty(), "{:?}", compiled.unread);

    let written: Vec<&str> = [CLAIM, GREET, HAIL].into_iter().chain(DO).collect();
    let here = Rules::of(&trees(&written)?)?;
    let here = here.expand(&forms, &reader).await?;
    let said = |given: &[Result<_, Error>]| -> Result<Vec<Vec<String>>> {
        (given.iter())
            .map(
                |form: &Result<dialog_notation::syntax_rules::Expanded, Error>| {
                    let form = form.as_ref().map_err(Clone::clone)?;
                    Ok(form.forms.iter().map(ToString::to_string).collect())
                },
            )
            .collect()
    };
    let there = said(&compiled.forms)?;
    assert_eq!(there, said(&here)?);
    assert_eq!(
        there,
        [
            vec!["(assert (person:1 :app/greeting \"hello\"))"],
            vec!["(assert (person:2 :app/greeting \"hail\"))"],
            vec!["(assert (person:3 :app/name \"C\"))"],
        ]
    );
    Ok(())
}

/// The forms the driver is given of a stored rule store as that rule.
#[dialog_common::test]
fn it_reads_back_the_rule_it_stored() -> Result<()> {
    for rule in rules()? {
        let mut forms = told([&rule])?;
        let again = forms.pop().context("a rule")?;
        assert_eq!(stored(&again, &forms)?.entity(), rule.entity());
    }
    Ok(())
}

/// What the stored form has no words for is refused where the rule is stored.
#[dialog_common::test]
fn it_refuses_to_store_what_it_cannot_say() -> Result<()> {
    let typed = tree("(claim (:app.do/part* text) :app.do.form/part)")?;
    assert!(matches!(
        stored(&tree(DO[1])?, &[typed]),
        Err(Error::Unsupported(_))
    ));
    assert!(matches!(stored(&tree(DO[1])?, &[]), Err(Error::Refused(_))));
    Ok(())
}
