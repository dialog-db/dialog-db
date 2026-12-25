//! A rule about syntax written on one replica, stored, pushed, and found by a
//! second that holds none of its blocks, which expands a form by it as the
//! first does.

use anyhow::{Context as _, Result};
use dialog_corpus::{Composite, Value};
use dialog_credentials::Credential;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_notation::syntax_rules::{Rules, expand_stored, stored, told};
use dialog_notation::{Error, Syntax, read};
use dialog_peer::helpers::{test_session_with_peer, unique_name};
use dialog_peer::{Peer, Session};
use dialog_query::definition::Definition;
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

/// Rules over a call with named parts, as a map and as they are written, and
/// over the empty set, each named or empty in the template too.
const PARTS: [&str; 3] = [
    "(deduce {
      :when   #{(?f :syntax/form `(app/in {:a ?x}))}
      :assert #{(?f :syntax/expansion* `(assert (?x :app/out {:b ?x})))}})",
    "(deduce {
      :when   #{(?f :syntax/form `(app/by who: ?who text: ?text))}
      :assert #{(?f :syntax/expansion* `(app/greet ?who ?text))}})",
    "(deduce {
      :when   #{(?f :syntax/form `(app/none #{} ?who))}
      :assert #{(?f :syntax/expansion* `(assert (?who :app/none #{})))}})",
];

/// Forms of each, and what they come to.
const FORMS: [&str; 6] = [
    "(app/greet person:1 \"hello\")",
    "(app/hail person:2)",
    "(app/do {:effect #{(assert (person:3 :app/name \"C\"))} :why \"so\"})",
    "(app/in {:a person:4})",
    "(app/by text: \"hi\" who: person:5)",
    "(app/none #{} person:6)",
];

/// A rule that reads what others conclude of a form under an `unless`, which
/// takes part whatever the operator and which the driver does not evaluate.
const REFUSED: &str = "(deduce {
  :when   #{(?f :syntax/form `(app/odd ?x)) (unless (?f :syntax/expansion* `(app/even ?x)))}
  :assert #{(?f :syntax/warning* \"odd\")}})";

/// [`REFUSED`] as a peer stores it, past the check of the notation.
fn refused() -> Result<Definition> {
    let symbol = |name: &str| -> Result<Value> {
        let name = match name.contains('/') {
            true => name.to_string(),
            false => format!("/{name}"),
        };
        Ok(Value::Symbol(name.parse()?))
    };
    let list = |items: Vec<Value>| Composite::list(items).map(Value::Composite);
    let set = |items: Vec<Value>| Composite::set(items).map(Value::Composite);
    let map = |entries: Vec<(&str, Value)>| {
        let entries = entries.into_iter();
        Composite::map(entries.map(|(key, value)| (Value::String(key.into()), value)))
            .map(Value::Composite)
    };
    let fact = |the: &str, is: Value| -> Result<Value> {
        let of = symbol("?f")?;
        let the = Value::Entity(format!("dialog.syntax/{the}:").parse()?);
        let body = map(vec![("the", the), ("of", of), ("is", is)])?;
        Ok(list(vec![symbol("_")?, symbol("claim/many")?, body])?)
    };
    let form = |word: &str| -> Result<Value> {
        let form = list(vec![symbol(word)?, symbol("?x")?])?;
        Ok(list(vec![symbol("quasiquote")?, form])?)
    };
    let when = vec![
        fact("form", form("app/odd")?)?,
        list(vec![
            symbol("unless")?,
            fact("expansion", form("app/even")?)?,
        ])?,
    ];
    let assert = vec![fact("warning", Value::String("odd".into()))?];
    let body = map(vec![("when", set(when)?), ("assert", set(assert)?)])?;
    Ok(Definition::read(&list(vec![symbol("deduce")?, body])?)?)
}

fn rules() -> Result<Vec<SyntaxRule>> {
    let claims = trees(&[CLAIM])?;
    let written = [GREET, HAIL].into_iter().chain(DO).chain(PARTS);
    written
        .map(|rule| Ok(stored(&tree(rule)?, &claims)?))
        .collect()
}

/// The replica of `subject` that the peer at `address` serves, which is neither
/// of the two that sync through it.
async fn connect(
    address: &SiteAddress,
    subject: Did,
    session: &Peer<VolatileSpace, Session>,
) -> Result<ConnectedReplica> {
    let did: Did = "did:web:origin.test".parse()?;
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
    let remote = connect(&address, repository.did(), &writer).await?;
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
    let origin = connect(&address, repository.did(), &reader).await?;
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

    let written: Vec<&str> = [CLAIM, GREET, HAIL]
        .into_iter()
        .chain(DO)
        .chain(PARTS)
        .collect();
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
            vec!["(assert (person:4 :app/out {:b person:4}))"],
            vec!["(assert (person:5 :app/greeting \"hi\"))"],
            vec!["(assert (person:6 :app/none #{}))"],
        ]
    );
    Ok(())
}

/// A rule that is well formed and that the driver refuses, as a peer may write
/// one, takes no part. The forms of other operators compile, and it is said.
#[dialog_common::test]
async fn it_expands_beside_a_rule_the_driver_refuses() -> Result<()> {
    assert!(matches!(
        stored(&tree(REFUSED)?, &[]),
        Err(Error::Refused(_) | Error::Unsupported(_))
    ));
    let odd = SyntaxRule::new(&refused()?)?;
    let entity = odd.entity().clone();
    let mut every = rules()?;
    every.push(odd);
    let (reader, branch) = replica(every).await?;
    let forms = trees(&FORMS[..1])?;
    let compiled = expand_stored(&forms, &mut branch.syntax_rules(), &reader).await?;
    let made = compiled.forms[0].as_ref().map_err(Clone::clone)?;
    assert_eq!(
        made.forms,
        trees(&["(assert (person:1 :app/greeting \"hello\"))"])?
    );
    assert_eq!(compiled.unread.keys().collect::<Vec<_>>(), [&entity]);
    Ok(())
}

/// Of two rules the driver accepts alone and refuses beside each other, the
/// older takes part and the newer is said. The commit cannot refuse them: what
/// they conclude has two types only in the driver's eyes.
#[dialog_common::test]
async fn it_uses_the_older_of_two_rules_the_driver_refuses_together() -> Result<()> {
    let claim = tree("(claim (:app.loop/a* any) :app.loop/a)")?;
    let rule = |value: &str| -> Result<SyntaxRule> {
        let text = format!(
            "(deduce {{
              :when   #{{(?f :syntax/form `(app/greet ?who ?what)) (?f :app.loop/a* ?x)}}
              :assert #{{(?f :app.loop/a* {value})}}}})"
        );
        Ok(stored(&tree(&text)?, std::slice::from_ref(&claim))?)
    };
    let (older, newer) = (rule("\"text\"")?, rule("true")?);
    let entity = newer.entity().clone();
    assert!(Rules::of(&told([&older, &newer])?).is_err());
    let mut every = rules()?;
    every.extend([older, newer]);
    let (reader, branch) = replica(every).await?;
    let forms = trees(&FORMS[..1])?;
    let compiled = expand_stored(&forms, &mut branch.syntax_rules(), &reader).await?;
    let made = compiled.forms[0].as_ref().map_err(Clone::clone)?;
    assert_eq!(
        made.forms,
        trees(&["(assert (person:1 :app/greeting \"hello\"))"])?
    );
    assert_eq!(compiled.unread.keys().collect::<Vec<_>>(), [&entity]);
    Ok(())
}

/// Two rules that give one relation values of two types take part together: a
/// claim of `any` takes both.
#[dialog_common::test]
async fn it_uses_rules_that_conclude_values_of_two_types() -> Result<()> {
    let claim = tree("(claim (:app.two/a* any) :app.two/a)")?;
    let given = ["1", "\"one\""].map(|value| {
        format!(
            "(deduce {{
              :when   #{{(?f :syntax/form `(app/two ?who))}}
              :assert #{{(?f :app.two/a* {value})}}}})"
        )
    });
    let read = "(deduce {
      :when   #{(?f :syntax/form `(app/two ?who)) (?f :app.two/a* ?value)}
      :assert #{(?f :syntax/expansion* `(assert (?who :app/value ?value)))}})";
    let mut every = Vec::new();
    for rule in given.iter().map(String::as_str).chain([read]) {
        every.push(stored(&tree(rule)?, std::slice::from_ref(&claim))?);
    }
    let (reader, branch) = replica(every).await?;
    let forms = trees(&["(app/two person:1)"])?;
    let compiled = expand_stored(&forms, &mut branch.syntax_rules(), &reader).await?;
    assert!(compiled.unread.is_empty(), "{:?}", compiled.unread);
    let made = compiled.forms[0].as_ref().map_err(Clone::clone)?;
    let mut said: Vec<String> = made.forms.iter().map(ToString::to_string).collect();
    said.sort();
    assert_eq!(
        said,
        [
            "(assert (person:1 :app/value \"one\"))",
            "(assert (person:1 :app/value 1))",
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
    // The driver tells a key of text from a name, and one is stored of both.
    let text = PARTS[0].replace("{:a ?x}", "{\"a\" ?x}");
    assert_ne!(text, PARTS[0]);
    assert!(matches!(
        stored(&tree(&text)?, &[]),
        Err(Error::Unsupported(_))
    ));
    Ok(())
}
