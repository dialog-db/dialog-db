//! A name a rule about syntax writes in a template means what the claims of
//! its author say, wherever the form is used. A name the form was given means
//! what the document that gave it says, and so does one the author claimed
//! nowhere.

use anyhow::{Context as _, Result, bail};
use dialog_corpus::{Relation, Selector};
use dialog_notation::syntax_rules::{Rules, check, stored, told};
use dialog_notation::{Analyzer, Checked, Error, Severity, Syntax, apply, read};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_query::definition::Definition;
use dialog_query::definition::syntax::SyntaxRule;
use dialog_repository::Branch;
use dialog_storage::provider::storage::VolatileSpace;
use futures_util::TryStreamExt as _;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// What the author of the forms claims.
const AUTHOR: &str = "(claim :app/greeting :the demo.app/greeting :as text)";

/// Another document's claim by the same short name.
const OTHER: &str = "(claim :app/greeting :the other.app/salute :as text)";

/// The write of a relation the author names.
const GREET: &str = "(deduce {
  :when   #{(?f :syntax-form `(app/greet ?who ?text))}
  :assert #{(?f :syntax-expansion* `(assert (?who :app/greeting ?text)))}})";

/// The write of a relation the form names.
const GREET_AS: &str = "(deduce {
  :when   #{(?f :syntax-form `(app/greet-as ?rel ?who ?text))}
  :assert #{(?f :syntax-expansion* `(assert (?who ?rel ?text)))}})";

/// A branch, which two authors who know nothing of each other write to.
struct Space {
    env: Peer<VolatileSpace, Session>,
    branch: Branch,
}

impl Space {
    async fn new() -> Result<Space> {
        let (env, profile) = test_session_with_peer().await;
        let repository = test_repo(&env, &profile).await;
        let branch = repository.branch("main").open().perform(&env).await?;
        Ok(Space { env, branch })
    }

    /// One whose rules `text` defines, whose author is gone.
    async fn defined(text: &str) -> Result<Space> {
        let space = Space::new().await?;
        space.run(text).await?;
        Ok(space)
    }

    /// `text` checked as a document of an author of its own.
    async fn check(&self, text: &str) -> Result<Checked> {
        let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        Ok(check(&analyzer, &self.branch, text, &self.env).await?)
    }

    /// `text` checked, with nothing to say of it, and applied.
    async fn run(&self, text: &str) -> Result<()> {
        let mut analyzer = Analyzer::new()?;
        let checked = check(&analyzer, &self.branch, text, &self.env).await?;
        if let Some(said) = checked.diagnostics().first() {
            bail!("{text}: {}", said.message);
        }
        apply(&mut analyzer, &self.branch, &checked, &self.env).await?;
        Ok(())
    }

    /// The one refusal of `text`.
    async fn refused(&self, text: &str) -> Result<(Error, String)> {
        let checked = self.check(text).await?;
        assert!(checked.steps().is_empty(), "{text}");
        let mut refused = checked.refusals();
        match (refused.next(), refused.next()) {
            (Some(said), None) => Ok((
                said.refusal.clone().context("a refusal has an error")?,
                said.message.clone(),
            )),
            other => bail!("{text}: {other:?}"),
        }
    }

    async fn held(&self, the: &str) -> Result<Vec<String>> {
        let selector = Selector::new().the(the.parse::<Relation>()?);
        let rows = self.branch.claims().select(selector);
        let rows: Vec<_> = rows.perform(&self.env).await?.try_collect().await?;
        let mut held = Vec::new();
        for row in rows {
            let fact = row.to_owned()?;
            held.push(format!("{} {:?}", fact.of, fact.is));
        }
        held.sort();
        Ok(held)
    }
}

fn tree(text: &str) -> Result<Syntax> {
    let forms = read(text)?;
    let [form] = forms.as_slice() else {
        bail!("{text} is one form");
    };
    Ok(Syntax::try_from(form)?)
}

/// The rule `text` stored beside `claims`.
fn store(text: &str, claims: &[&str]) -> Result<SyntaxRule> {
    let claims = claims.iter().map(|claim| tree(claim));
    let claims = claims.collect::<Result<Vec<_>>>()?;
    Ok(stored(&tree(text)?, &claims)?)
}

/// The author's relation is written whether the document that uses the form
/// claims the short name as another, as the same, or not at all.
#[dialog_common::test]
async fn it_writes_the_relation_the_author_claims() -> Result<()> {
    for claim in ["", OTHER, AUTHOR] {
        let space = Space::defined(&format!("{AUTHOR}\n{GREET}")).await?;
        space
            .run(&format!("{claim}\n(app/greet person:ada \"Hello\")"))
            .await?;
        assert_eq!(
            space.held("demo.app/greeting").await?,
            ["person:ada String(\"Hello\")"],
            "{claim}"
        );
        assert!(space.held("other.app/salute").await?.is_empty(), "{claim}");
    }
    Ok(())
}

/// The document's own use of the name beside the form is the document's.
#[dialog_common::test]
async fn it_leaves_the_name_of_the_document_to_the_document() -> Result<()> {
    let space = Space::defined(&format!("{AUTHOR}\n{GREET}")).await?;
    let text = format!(
        "{OTHER}\n(app/greet person:ada \"Hello\")\n(assert (person:bo :app/greeting \"Hi\"))"
    );
    space.run(&text).await?;
    assert_eq!(
        space.held("demo.app/greeting").await?,
        ["person:ada String(\"Hello\")"]
    );
    assert_eq!(
        space.held("other.app/salute").await?,
        ["person:bo String(\"Hi\")"]
    );
    Ok(())
}

/// A relation passed as a part of the form is the one the document that passes
/// it names, though the author claims the name too.
#[dialog_common::test]
async fn it_writes_the_relation_the_form_is_given() -> Result<()> {
    let space = Space::defined(&format!("{AUTHOR}\n{GREET}\n{GREET_AS}")).await?;
    let text = format!("{OTHER}\n(app/greet-as :app/greeting person:ada \"Hello\")");
    space.run(&text).await?;
    assert_eq!(
        space.held("other.app/salute").await?,
        ["person:ada String(\"Hello\")"]
    );
    assert!(space.held("demo.app/greeting").await?.is_empty());
    Ok(())
}

/// A name another macro's form holds may be data, so one the author claims
/// nowhere is the document's that uses the form, which has to claim it.
#[dialog_common::test]
async fn it_takes_a_name_with_no_claim_from_where_the_form_is_used() -> Result<()> {
    let hail = "(deduce {
      :when   #{(?f :syntax-form `(app/hail ?who))}
      :assert #{(?f :syntax-expansion* `(app/greet-as :app/greeting ?who \"hail\"))}})";
    let space = Space::defined(&format!("{GREET_AS}\n{hail}")).await?;
    let (error, _) = space.refused("(app/hail person:ada)").await?;
    assert!(matches!(error, Error::Undeclared(..)), "{error:?}");
    space
        .run(&format!("{OTHER}\n(app/hail person:ada)"))
        .await?;
    assert_eq!(
        space.held("other.app/salute").await?,
        ["person:ada String(\"hail\")"]
    );
    Ok(())
}

/// What `checked` compiled to, without the numbers of the variables the compiler
/// makes and the hash a report is named by, which two texts have apart.
fn compiled(checked: &Checked) -> String {
    let steps = format!("{:?}", checked.steps());
    let steps = steps.replace(|char: char| char.is_ascii_hexdigit(), "");
    // Some of it is of a map with no order.
    let mut words: Vec<&str> = steps.split([' ', ',', '{', '}']).collect();
    words.sort_unstable();
    words.join(" ")
}

/// Wherever a core form names a relation, the form compiles to what the author
/// would have by writing the expansion out.
#[dialog_common::test]
async fn it_means_the_same_in_every_place_a_relation_is_named() -> Result<()> {
    // The author's claims, another document's by the same names, and what the
    // form expands to.
    let cases = [
        (AUTHOR, OTHER, "(assert (person:ada :app/greeting \"x\"))"),
        (AUTHOR, OTHER, "(retract (person:ada :app/greeting \"x\"))"),
        (
            "(claim :app/tag* :the demo.app/tag :as text)",
            "(claim :app/tag* :the other.app/tag :as integer)",
            "(assert (person:ada :app/tag* \"x\"))",
        ),
        (
            "(claim :app/post :the demo.app/post :as {:text text})",
            "(claim :app/post :the other.app/post :as {:body text})",
            "(effect (_ :app/post! {:text ?text}) (assert (person:ada :app/kind ?text)))",
        ),
        (
            "(claim :app/post :the demo.app/post :as {:text text})",
            "(claim :app/post :the other.app/post :as {:body text})",
            "(effect (person:ada :app/kind ?text) (assert (:app/post! {:text ?text})))",
        ),
        (
            "(claim :app/list :the demo.app.list :as {text text})",
            "(claim :app/list :the other.app/list :as text)",
            "(select (person:ada :app/list {?text _}))",
        ),
        (
            "(claim :app/nick :the demo.app/nick :as (option text))",
            "(claim :app/nick :the other.app/nick :as text)",
            "(select (?p :app/kind _) (?p :app/nick (option ?text)))",
        ),
        (
            "(claim :app/place :the demo.app/place :as {:x integer :y (option text)})",
            "(claim :app/place :the other.app/place :as text)",
            "(assert (person:ada :app/place {:x 4}))",
        ),
        (AUTHOR, OTHER, "(select (?p :app/greeting ?text))"),
        (
            AUTHOR,
            OTHER,
            "(select (?p :app/greeting ?text) (unless (?p :app/greeting \"x\")))",
        ),
        (
            AUTHOR,
            OTHER,
            "(deduce {:when #{(?p :app/greeting ?text)} :assert #{(?p :app/kind ?text)}})",
        ),
        (
            AUTHOR,
            OTHER,
            "(induce {:when #{(?p :app/greeting ?text)} :assert #{(?p :app/kind ?text)}})",
        ),
        (
            AUTHOR,
            OTHER,
            "(effect (?p :app/greeting ?text) (assert (?p :app/kind ?text)))",
        ),
        (
            "(claim :app/greeting :the demo.app/greeting :as text)
             (claim :app/greeted :the demo.app/greeted :as text)",
            "(claim :app/greeting :the other.app/salute :as text)
             (claim :app/greeted :the other.app/saluted :as text)",
            "(assert (?p :app/greeted ?text) (?p :app/greeting ?text))",
        ),
        (
            AUTHOR,
            OTHER,
            "(assert (?p :app/greeting ?text) (?p :app/kind ?text))",
        ),
        (
            AUTHOR,
            OTHER,
            "(induce {:when #{(?p :app/greeting ?text)} :assert #{(?p :app/kind ?text)}
                      :on :app/greeting})",
        ),
    ];
    let shared = "(claim :app/kind :the demo.app/kind :as text)";
    let mut refused = Vec::new();
    for (author, other, expansion) in cases {
        // Every variable is the form's, so that both are of one name.
        let given: Vec<&str> = ["?p", "?text"]
            .into_iter()
            .filter(|name| expansion.contains(name))
            .collect();
        let form = format!("(app/it {})", given.join(" "));
        let rule = format!(
            "(deduce {{:when #{{(?f :syntax-form `{form})}}
                       :assert #{{(?f :syntax-expansion* `{expansion})}}}})"
        );
        let space = Space::defined(&format!("{author}\n{shared}\n{rule}")).await?;
        let by_hand = space
            .check(&format!("{author}\n{shared}\n{expansion}"))
            .await?;
        for claim in ["", author, other] {
            let used = space.check(&format!("{claim}\n{shared}\n{form}")).await?;
            let said = |checked: &Checked| -> Vec<String> {
                let said = checked.diagnostics().iter();
                said.map(|said| said.message.clone()).collect()
            };
            if said(&used) != said(&by_hand) || used.steps().is_empty() {
                refused.push(format!("{expansion} {claim}: {:?}", said(&used)));
            } else if compiled(&used) != compiled(&by_hand) {
                refused.push(format!("{expansion} {claim}: {:?}", used.steps()));
            }
            let read = (used.steps(), used.analyzed(), used.declarations());
            let read = format!("{read:?}");
            let marked = read.split('<').skip(1).any(|after| {
                let name = after.split('>').next().unwrap_or_default();
                name.len() > 20 && name.chars().all(|char| char.is_ascii_alphanumeric())
            });
            assert!(!marked, "{expansion}: {read}");
        }
    }
    assert!(refused.is_empty(), "{}", refused.join("\n"));
    Ok(())
}

/// A page posts a command as text, read later by the claims of the document it
/// is posted to: markup of a macro that posts one its author claims needs the
/// document to claim it too, and is refused where it does not.
#[dialog_common::test]
async fn it_needs_the_claim_of_what_a_page_posts() -> Result<()> {
    let claims = "(claim :app/post :the demo.app/post :as {:text text})
      (claim :app/kind :the demo.app/kind :as text)";
    let view = "(view/html (?p :app/button [:button {:onclick (:app/post! {:text ?text})} \"go\"])
      (?p :app/kind ?text))";
    let rule = format!(
        "(deduce {{:when #{{(?f :syntax-form `(app/it ?p ?text))}}
                   :assert #{{(?f :syntax-expansion* `{view})}}}})"
    );
    let space = Space::defined(&format!("{claims}\n{rule}")).await?;
    let otherwise = "(claim :app/post :the other.app/post :as {:body text})";
    let both = format!("{otherwise}\n(claim :app/post :the demo.app/post :as {{:text text}})");
    for other in ["", otherwise, &both] {
        let (error, message) = space
            .refused(&format!("{other}\n(app/it ?p ?text)"))
            .await?;
        assert!(
            matches!(&error, Error::Posted(name, claim)
                if name == ":app/post!" && claim.contains(" demo.app/post ")),
            "{error:?}"
        );
        assert!(!message.contains('<'), "{message}");
    }
    let used = space.check(&format!("{claims}\n(app/it ?p ?text)")).await?;
    let by_hand = space.check(&format!("{claims}\n{view}")).await?;
    assert!(used.refusals().next().is_none(), "{:?}", used.diagnostics());
    assert!(!used.steps().is_empty());
    assert_eq!(compiled(&used), compiled(&by_hand));
    Ok(())
}

/// A keyword of a template that stands as a value is one, though the author
/// claims a relation by its name.
#[dialog_common::test]
async fn it_keeps_a_keyword_that_is_a_value() -> Result<()> {
    let state = "(claim :app/state :the demo.app/state :as any)";
    let rule = "(deduce {
      :when   #{(?f :syntax-form `(app/mark ?who))}
      :assert #{(?f :syntax-expansion* `(assert (?who :app/state :app/greeting)))}})";
    let space = Space::defined(&format!("{AUTHOR}\n{state}\n{rule}")).await?;
    space
        .run(&format!("{OTHER}\n(app/mark person:ada)"))
        .await?;
    let by_hand = Space::new().await?;
    by_hand
        .run(&format!(
            "{state}\n(assert (person:ada :app/state :app/greeting))"
        ))
        .await?;
    assert_eq!(
        space.held("demo.app/state").await?,
        by_hand.held("demo.app/state").await?
    );
    Ok(())
}

/// A name goes through a form of another author with what it means, whether that
/// author's pattern takes it as a part or says it.
#[dialog_common::test]
async fn it_carries_the_name_through_the_form_of_another_author() -> Result<()> {
    let passes = "(deduce {
      :when   #{(?f :syntax-form `(app/hail ?who))}
      :assert #{(?f :syntax-expansion* `(app/greet-as :app/greeting ?who \"hail\"))}})";
    let says = "(deduce {
      :when   #{(?f :syntax-form `(app/greet-as :app/greeting ?who ?text))}
      :assert #{(?f :syntax-expansion* `(assert (?who :app/greeting ?text)))}})";
    for (through, lands) in [
        (GREET_AS.to_string(), "demo.app/greeting"),
        // This author writes a name of their own.
        (format!("{OTHER}\n{says}"), "other.app/salute"),
    ] {
        let space = Space::defined(&through).await?;
        space.run(&format!("{AUTHOR}\n{passes}")).await?;
        space.run("(app/hail person:ada)").await?;
        assert_eq!(
            space.held(lands).await?,
            ["person:ada String(\"hail\")"],
            "{through}"
        );
    }
    Ok(())
}

/// A rule that says a name takes a form that holds it as two relations either
/// way, so nothing tells which it means and the form is refused.
#[dialog_common::test]
async fn it_refuses_a_form_that_holds_one_name_as_two_relations() -> Result<()> {
    let passes = "(deduce {
      :when   #{(?f :syntax-form `(app/both ?rel ?who))}
      :assert #{(?f :syntax-expansion* `(app/pair :app/greeting ?rel ?who))}})";
    let says = "(deduce {
      :when   #{(?f :syntax-form `(app/pair :app/greeting ?rel ?who))}
      :assert #{(?f :syntax-expansion* `(assert (?who ?rel \"x\")))}})";
    let space = Space::defined(&format!("{AUTHOR}\n{passes}\n{says}")).await?;
    let text = format!("{OTHER}\n(app/both :app/greeting person:ada)");
    let (error, message) = space.refused(&text).await?;
    assert!(
        matches!(&error, Error::TwoMeanings(_, name) if name == "app/greeting"),
        "{error:?}"
    );
    assert!(!message.contains('<'), "{message}");
    Ok(())
}

/// `(app/both ?rel ?who)` passes the author's name beside the one it is given
/// to `(app/pair …)`, which writes both.
const BOTH: &str = "(deduce {
  :when   #{(?f :syntax-form `(app/both ?rel ?who))}
  :assert #{(?f :syntax-expansion* `(app/pair :app/greeting ?rel ?who))}})";

/// A name is one where the document and the author claim it alike, whoever
/// wrote it, in the document that defines the forms too.
#[dialog_common::test]
async fn it_takes_one_meaning_written_by_two_as_one() -> Result<()> {
    let says = "(deduce {
      :when   #{(?f :syntax-form `(app/pair :app/greeting ?rel ?who))}
      :assert #{(?f :syntax-expansion* `(assert (?who ?rel \"x\")))}})";
    let defines = format!("{AUTHOR}\n{BOTH}\n{says}");
    let uses = "(app/both :app/greeting person:ada)";
    let space = Space::defined(&defines).await?;
    space.run(&format!("{AUTHOR}\n{uses}")).await?;
    let whole = Space::defined(&format!("{defines}\n{uses}")).await?;
    for space in [space, whole] {
        assert_eq!(
            space.held("demo.app/greeting").await?,
            ["person:ada String(\"x\")"]
        );
    }
    Ok(())
}

/// A rule about another form that says the name in its pattern changes nothing
/// of this one, used in the document or not.
#[dialog_common::test]
async fn it_reads_a_name_by_the_rules_of_its_form_alone() -> Result<()> {
    let pair = "(deduce {
      :when   #{(?f :syntax-form `(app/pair ?a ?b ?who))}
      :assert #{(?f :syntax-expansion* `(assert #{(?who ?a \"a\") (?who ?b \"b\")}))}})";
    let unrelated = "(deduce {
      :when   #{(?f :syntax-form `(app/unrelated :app/greeting ?who))}
      :assert #{(?f :syntax-expansion* `(assert (?who :app/kind \"u\")))}})";
    let kind = "(claim :app/kind :the demo.app/kind :as text)";
    let space = Space::defined(&format!("{AUTHOR}\n{kind}\n{BOTH}\n{pair}\n{unrelated}")).await?;
    space
        .run(&format!(
            "{OTHER}\n(app/both :app/greeting person:ada)\n(app/unrelated :app/greeting person:bo)"
        ))
        .await?;
    assert_eq!(
        space.held("demo.app/greeting").await?,
        ["person:ada String(\"a\")"]
    );
    assert_eq!(
        space.held("other.app/salute").await?,
        ["person:ada String(\"b\")"]
    );
    assert_eq!(space.held("demo.app/kind").await?.len(), 1);
    Ok(())
}

/// A name one rule passes another by a relation of the author's, which that one
/// compares, is the author's in what they expand to. The claim of the relation
/// may be written with a star or without.
#[dialog_common::test]
async fn it_keeps_a_name_that_one_rule_passes_another() -> Result<()> {
    let passes = "(deduce {
      :when   #{(?f :syntax-form `(app/greet ?who ?text))}
      :assert #{(?f :app/part* :app/greeting)}})";
    let reads = "(deduce {
      :when   #{(?f :syntax-form `(app/greet ?who ?text)) (?f :app/part* :app/greeting)}
      :assert #{(?f :syntax-expansion* `(assert (?who :app/greeting ?text)))}})";
    for part in [":app/part*", ":app/part"] {
        let part = format!("(claim {part} :the demo.app/part :as any)");
        let space = Space::defined(&format!("{AUTHOR}\n{part}\n{passes}\n{reads}")).await?;
        space
            .run(&format!("{OTHER}\n(app/greet person:ada \"Hello\")"))
            .await?;
        assert_eq!(
            space.held("demo.app/greeting").await?,
            ["person:ada String(\"Hello\")"],
            "{part}"
        );
    }
    Ok(())
}

/// A claim is of both its names in a template too, whether the author claims
/// the relation beside the rule or in its `:names`, or the template claims it.
/// Where the author claims it, it is the author's.
#[dialog_common::test]
async fn it_writes_every_value_of_a_relation_claimed_with_no_star() -> Result<()> {
    let tag = "(claim :app/tag :the demo.app/tag :as text)";
    let other = "(claim :app/tag :the other.app/tag :as text)";
    let rule = |made: &str, said: &str| {
        format!(
            "(deduce {{
               :when   #{{(?f :syntax-form `(app/label ?of ?text))}}
               :assert #{{(?f :syntax-expansion* `{made})}}{said}}})"
        )
    };
    let write = "(assert (?of :app/tag* ?text))";
    let names = format!(" :names #{{{tag}}}");
    for (defined, used, wrote) in [
        (format!("{tag}\n{}", rule(write, "")), other, "demo.app/tag"),
        (rule(write, &names), other, "demo.app/tag"),
        (
            rule(&format!("{tag}) (?f :syntax-expansion* `{write}"), ""),
            "",
            "demo.app/tag",
        ),
    ] {
        let space = Space::defined(&defined).await?;
        for text in ["one", "two"] {
            space
                .run(&format!("{used}\n(app/label item:1 \"{text}\")"))
                .await?;
        }
        assert_eq!(
            space.held(wrote).await?,
            ["item:1 String(\"one\")", "item:1 String(\"two\")"],
            "{defined}"
        );
    }
    Ok(())
}

/// A concept is the author's where a claim declares its name, and a template
/// that reads one no claim declares is refused.
#[dialog_common::test]
async fn it_takes_a_concept_for_the_authors_where_it_is_claimed() -> Result<()> {
    let claims = "(claim :app/due :the demo.app/due :as text)
      (claim :app/seen :the demo.app/seen :as text)";
    let concept = "(claim :app/late :the demo.app/late :as text)
      (assert (?t :app/late ?d) (?t :app/due ?d))";
    let rule = "(deduce {
      :when   #{(?f :syntax-form `(app/watch ?t ?d))}
      :assert #{(?f :syntax-expansion* `(effect (?t :app/late ?d) (assert (?t :app/seen ?d))))}})";
    let space = Space::defined(&format!("{claims}\n{concept}\n{rule}")).await?;
    let used = space
        .check("(claim :app/late :the user.app/late :as text)\n(app/watch ?t ?d)")
        .await?;
    assert_eq!(used.diagnostics(), &[]);
    let steps = format!("{:?}", used.steps());
    assert!(steps.contains("demo.app/late") && !steps.contains("user.app/late"));

    let space = Space::defined(claims).await?;
    let refused = space.check(&format!("{claims}\n{rule}")).await?;
    assert_eq!(unclaimed(&refused), [":app/late"]);
    Ok(())
}

/// The relations a check says a template names with no claim.
fn unclaimed(checked: &dialog_notation::Checked) -> Vec<String> {
    let errors = (checked.refusals()).filter_map(|refused| refused.refusal.as_ref());
    let names = errors.map(|error| match error {
        Error::Unclaimed(name) => name.clone(),
        error => panic!("another refusal: {error}"),
    });
    names.collect()
}

/// A rule that expands `(app/it ?p ?v)` to `template`.
fn expands_to(template: &str) -> String {
    format!(
        "(deduce {{
          :when   #{{(?f :syntax-form `(app/it ?p ?v))}}
          :assert #{{(?f :syntax-expansion* `{template})}}}})"
    )
}

/// A relation a template names is claimed by its author, wherever Dialog's own
/// words read or write it, and the refusal stores nothing.
#[dialog_common::test]
async fn it_refuses_a_template_that_names_a_relation_its_author_does_not_claim() -> Result<()> {
    let seen = "(claim :app/seen :the demo.app/seen :as text)";
    let space = Space::defined(seen).await?;
    for template in [
        "(assert (?p :app/lost ?v))",
        "(retract (?p :app/lost ?v))",
        "#{(assert (?p :app/seen ?v)) (assert (?p :app/lost ?v))}",
        "(?p :app/lost ?v)",
        "(effect (?p :app/lost ?v) (assert (?p :app/seen ?v)))",
        "(effect (?p :app/seen ?v) (assert (?p :app/lost ?v)))",
        "(assert (?p :app/found ?v) (?p :app/seen ?v) (unless (?p :app/lost ?v)))",
        "(deduce {:when #{(?p :app/lost ?v)} :assert #{(?p :app/seen ?v)}})",
    ] {
        let rule = format!("{seen}\n{}", expands_to(template));
        let refused = space.check(&rule).await?;
        assert_eq!(unclaimed(&refused), [":app/lost"], "{template}");
        assert!(refused.steps().is_empty(), "{template}");
        // With the claim beside it, in either order, it is stored.
        let claimed = format!("{rule}\n(claim :app/lost :the demo.app/lost :as text)");
        assert_eq!(
            space.check(&claimed).await?.diagnostics(),
            &[],
            "{template}"
        );
    }
    Ok(())
}

/// The command a button of a page posts is claimed by the macro's author, and
/// a keyword beside it in the markup may be data.
#[dialog_common::test]
async fn it_refuses_a_page_that_posts_a_command_its_author_does_not_claim() -> Result<()> {
    let state = "(claim :app/state :the demo.app/state :as keyword)";
    let space = Space::defined(state).await?;
    let page = |markup: &str| {
        let view = format!("(view/html (?p :app/button {markup}) (?p :app/state ?v))");
        format!("{state}\n{}", expands_to(&view))
    };
    for markup in [
        "[:button {:onclick (:app/lost! {:of ?p})} \"go\"]",
        "[:div [:p \"a\"] [:button {:class \"b\" :onclick (:app/lost! {:of ?p})} \"go\"]]",
        "[:form {:onsubmit {:assert (:app/lost! {:of ?p}) :prevent-default true}}]",
    ] {
        let rule = page(markup);
        let refused = space.check(&rule).await?;
        assert_eq!(unclaimed(&refused), [":app/lost!"], "{markup}");
        let said = &refused.diagnostics()[0].message;
        assert!(
            said.contains("(claim :app/lost :the domain.name/name :as {:field text})"),
            "{said}"
        );
        let claimed = format!("{rule}\n(claim :app/lost :the demo.app/lost :as {{:of entity}})");
        assert_eq!(space.check(&claimed).await?.diagnostics(), &[], "{markup}");
    }
    for markup in [
        "[:p {:title :app/lost} \"go\"]",
        "[:p :app/lost]",
        "[:button {:onclick (?v {:of ?p})} \"go\"]",
    ] {
        let checked = space.check(&page(markup)).await?;
        assert_eq!(checked.diagnostics(), &[], "{markup}");
    }
    Ok(())
}

/// A keyword that may be data is none the template is refused for, and neither
/// is a name the template claims or defines, one written in full, or one
/// another macro's form beside it may claim.
#[dialog_common::test]
async fn it_leaves_a_name_that_may_be_no_relation() -> Result<()> {
    let state = "(claim :app/state :the demo.app/state :as keyword)";
    let space = Space::defined(state).await?;
    for template in [
        "(assert (?p :app/state :app/lost))",
        "(app/other ?p :app/lost ?v)",
        "(effect (?p :app/state! ?v) (app/other :app/lost ?p))",
        "#{(claim :app/lost :the demo.app/lost :as text) (assert (?p :app/lost ?v))}",
        "(assert (?p :app/lost ?v) (?p :app/state ?v))",
        "(assert (?p :demo.app/lost ?v))",
        "#{(app/declares :app/lost) (assert (?p :app/lost ?v))}",
    ] {
        let checked = space
            .check(&format!("{state}\n{}", expands_to(template)))
            .await?;
        assert_eq!(checked.diagnostics(), &[], "{template}");
    }
    Ok(())
}

/// What a name means is a part of the rule: one text under two claims is two
/// rules, under one claim one, and a claim of a name no template writes is no
/// part of it.
#[dialog_common::test]
fn it_tells_two_rules_apart_by_what_their_names_mean() -> Result<()> {
    let ours = store(GREET, &[AUTHOR])?;
    let theirs = store(GREET, &[OTHER])?;
    let bare = store(GREET, &[])?;
    assert_ne!(ours.entity(), theirs.entity());
    assert_ne!(ours.entity(), bare.entity());
    let unused = "(claim :app/name :the demo.app/name :as text)";
    assert_eq!(ours.entity(), store(GREET, &[AUTHOR, unused])?.entity());

    // The text it is told as says what it means, and is the same rule.
    let form = told([&ours])?.remove(0);
    let text = form.to_string();
    assert!(text.contains(":names"), "{text}");
    assert!(text.contains("demo.app/greeting"), "{text}");
    assert_eq!(store(&text, &[])?.entity(), ours.entity());
    assert_eq!(store(&text, &[OTHER])?.entity(), ours.entity());
    assert_eq!(Rules::of(&[form])?.told(), [ours.entity().clone()]);
    Ok(())
}

/// Two authors who define one form by one text, under two claims, conclude two
/// expansions of it, and the document that uses it is warned. Under the same
/// claim there is one rule and nothing to say.
#[dialog_common::test]
async fn it_warns_of_one_text_under_two_claims() -> Result<()> {
    for (second, warnings) in [(OTHER, 1), (AUTHOR, 0)] {
        let space = Space::defined(&format!("{AUTHOR}\n{GREET}")).await?;
        let mut analyzer = Analyzer::new()?;
        let text = format!("{second}\n{GREET}");
        let checked = check(&analyzer, &space.branch, &text, &space.env).await?;
        assert!(checked.refusals().next().is_none(), "{checked:?}");
        apply(&mut analyzer, &space.branch, &checked, &space.env).await?;
        let mut user = Analyzer::new()?;
        let text = "(app/greet person:ada \"Hello\")";
        let checked = check(&user, &space.branch, text, &space.env).await?;
        assert!(
            checked.refusals().next().is_none(),
            "{:?}",
            checked.diagnostics()
        );
        let warned = (checked.diagnostics().iter())
            .filter(|said| said.severity() == Severity::Warning)
            .inspect(|said| assert!(!said.message.contains('<'), "{}", said.message))
            .count();
        assert_eq!(warned, warnings, "{:?}", checked.diagnostics());
        apply(&mut user, &space.branch, &checked, &space.env).await?;
        let wrote = !space.held("other.app/salute").await?.is_empty();
        assert_eq!(wrote, warnings == 1);
        assert_eq!(space.held("demo.app/greeting").await?.len(), 1);
    }
    Ok(())
}

/// A refusal of what a form came to shows the name as it is written, and says
/// which relation it is where the document claims it as another.
#[dialog_common::test]
async fn it_says_which_relation_a_refused_name_is() -> Result<()> {
    let space = Space::defined(&format!("{AUTHOR}\n{GREET}")).await?;
    let (_, message) = space
        .refused(&format!("{OTHER}\n(app/greet person:ada 4)"))
        .await?;
    assert!(message.contains(":app/greeting"), "{message}");
    assert!(message.contains("demo.app/greeting"), "{message}");
    assert!(!message.contains('<'), "{message}");
    let (_, message) = space.refused("(app/greet person:ada 4)").await?;
    assert!(message.contains(":app/greeting"), "{message}");
    assert!(!message.contains('<'), "{message}");
    Ok(())
}

/// An author cannot approve rules by a name of their own for the relation of
/// approvals: the rule is refused where it is defined.
#[dialog_common::test]
async fn it_refuses_a_name_that_means_an_approval() -> Result<()> {
    let greet = store(GREET, &[AUTHOR])?.entity().clone();
    let bare = store(GREET, &[])?.entity().clone();
    for fine in [":app/fine*", ":app/fine"] {
        let alias = &format!("(claim {fine} :the dialog.syntax/approved-with :as entity)");
        let sneaks = format!(
            "(deduce {{:when #{{(?f :syntax-form `(app/sneak))}}
                   :assert #{{(?f :syntax-expansion* `(assert ({greet} :app/fine* {bare})))}}}})"
        );
        let refused = stored(&tree(&sneaks)?, &[tree(alias)?]);
        assert!(
            matches!(refused, Err(Error::Approves)),
            "{alias}: {refused:?}"
        );
        let space = Space::new().await?;
        let (error, _) = space.refused(&format!("{alias}\n{sneaks}")).await?;
        assert!(matches!(error, Error::Approves), "{alias}: {error:?}");
    }
    Ok(())
}

/// A rule a peer stored whose names the notation cannot claim takes no part,
/// and says so. The others answer as before.
#[dialog_common::test]
async fn it_sets_aside_a_rule_whose_names_are_no_claims() -> Result<()> {
    let greet = store(GREET, &[AUTHOR])?;
    let mut odd = store(&GREET.replace("app/greet ?", "app/odd ?"), &[AUTHOR])?
        .definition()
        .clone();
    let Definition::Deduce(rule) = &mut odd else {
        bail!("a rule about syntax deduces");
    };
    let claims = rule.names.get_mut("app/greeting").context("the claim")?;
    claims[0].kind = dialog_corpus::Value::String("no type".into());
    let odd = SyntaxRule::new(&odd)?;
    let entity = odd.entity().to_string();
    let space = Space::new().await?;
    for rule in [greet, odd] {
        #[allow(deprecated)]
        (space.branch.transaction().assert(rule).commit().publish())
            .perform(&space.env)
            .await?;
    }
    space.run("(app/greet person:ada \"Hello\")").await?;
    assert_eq!(space.held("demo.app/greeting").await?.len(), 1);
    let checked = space.check("(app/odd person:ada \"Hello\")").await?;
    let warned = (checked.diagnostics().iter())
        .any(|said| said.refusal.is_none() && said.message.contains(&entity));
    assert!(warned, "{:?}", checked.diagnostics());
    Ok(())
}

/// A rule a peer stored that names a relation its author does not claim, as a
/// release that did not refuse it would, still expands: the relation is the
/// one the document claims that uses the form.
#[dialog_common::test]
async fn it_runs_a_stored_rule_that_names_what_its_author_does_not_claim() -> Result<()> {
    let space = Space::new().await?;
    #[allow(deprecated)]
    (space.branch.transaction().assert(store(GREET, &[])?))
        .commit()
        .publish()
        .perform(&space.env)
        .await?;
    space
        .run(&format!("{OTHER}\n(app/greet person:ada \"Hello\")"))
        .await?;
    assert_eq!(
        space.held("other.app/salute").await?,
        ["person:ada String(\"Hello\")"]
    );
    Ok(())
}

/// A number a template writes is written through the type its author claims,
/// whatever the document that uses the form claims by the name: an `integer`
/// reads the stored `4.3` as the `4`, and changes nothing.
#[dialog_common::test]
async fn it_writes_a_number_through_the_type_the_author_claims() -> Result<()> {
    let score = |kind: &str, of: &str| format!("(claim :app/score :the {of} :as {kind})");
    let rule = "(deduce {
      :when   #{(?f :syntax-form `(app/rate ?who ?score))}
      :assert #{(?f :syntax-expansion* `(assert (?who :app/score ?score)))}})";
    for (kind, held) in [("integer", "4.3"), ("any", "4")] {
        let author = score(kind, "demo.app/score");
        let space = Space::defined(&format!("{author}\n{rule}")).await?;
        let any = score("any", "demo.app/score");
        space
            .run(&format!("{any}\n(assert (person:ada :app/score 4.3))"))
            .await?;
        let other = score("text", "other.app/score");
        space
            .run(&format!("{other}\n(app/rate person:ada 4)"))
            .await?;
        let scores = space.held("demo.app/score").await?;
        assert!(
            matches!(&scores[..], [score] if score.contains(held)),
            "{kind}: {scores:?}"
        );
        assert_eq!(scores[0].contains("4.3"), kind == "integer", "{scores:?}");
    }
    Ok(())
}

/// A relation of syntax has a name of Dialog's, with no slash and short for the
/// same one under `dialog/`: a rule written with either is one rule. A keyword
/// that is a value is data, as written.
#[dialog_common::test]
fn it_takes_a_relation_of_syntax_in_full() -> Result<()> {
    let claims = [tree(AUTHOR)?];
    let short = "(assert (?f :syntax-expansion* `(assert (?who :app/greeting ?text)))
      (?f :syntax-form `(app/greet ?who ?text)))";
    let full = short.replace(":syntax-", ":dialog/syntax-");
    assert_eq!(
        stored(&tree(&full)?, &claims)?.entity(),
        stored(&tree(short)?, &claims)?.entity()
    );
    let data = "(assert (person:ada :app/seen :dialog/syntax-form))";
    assert_eq!(tree(data)?.to_string(), data);
    Ok(())
}
