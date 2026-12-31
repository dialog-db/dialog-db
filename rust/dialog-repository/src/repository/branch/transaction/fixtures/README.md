# Fixtures captured from the release on `main`

`main-120fba8.json` is what `main` at `120fba8` stores: the facts it
writes to install two rules (a deductive `org/salary := org/bonus` and
an inductive `derived/tag := doc/title`), and the identities it gives
two attributes and two concepts. The migration tests in
`../migration.rs` replay these facts onto a branch of this release, so
they test what a replica that ran `main` actually holds rather than
this release's encoding of the same rules.

It was produced by the program below, added as a workspace member
`rust/capture` of a `main` checkout and run with `cargo run -p capture`.

```rust
use dialog_corpus::{Changes, Instruction, Value};
use dialog_query::rule::{DeductiveRuleDescriptor, InductiveRule};
use dialog_query::{AttributeDescriptor, Cardinality, ConceptDescriptor, Statement, Type};
use serde_json::{Value as Json, json};

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn value(value: &Value) -> Json {
    match value {
        Value::Bytes(bytes) => json!({ "bytes": hex(bytes) }),
        Value::Entity(entity) => json!({ "entity": entity.to_string() }),
        Value::String(text) => json!({ "string": text }),
        Value::Boolean(flag) => json!({ "boolean": flag }),
        Value::UnsignedInt(n) => json!({ "unsigned": n.to_string() }),
        other => panic!("not captured: {other:?}"),
    }
}

fn facts(statement: impl Statement) -> Json {
    let mut changes = Changes::new();
    statement.assert(&mut changes);
    let mut facts: Vec<Json> = changes
        .into_instructions()
        .into_iter()
        .map(|instruction| match instruction {
            Instruction::Assert(fact) | Instruction::Replace(fact) => json!({
                "the": fact.the.to_string(),
                "of": fact.of.to_string(),
                "is": value(&fact.is),
            }),
            Instruction::Retract(_) => panic!("an install retracts nothing"),
        })
        .collect();
    facts.sort_by_key(|fact| fact.to_string());
    Json::Array(facts)
}
fn main() {
    let salary = AttributeDescriptor::new(
        "org/salary".parse().unwrap(),
        "",
        Cardinality::One,
        Some(Type::UnsignedInt),
    );
    let tag = AttributeDescriptor::new(
        "org/tag".parse().unwrap(),
        "",
        Cardinality::Many,
        Some(Type::String),
    );
    let concept = ConceptDescriptor::try_from(vec![("salary", salary.clone()), ("tag", tag.clone())])
        .unwrap();
    let stage: ConceptDescriptor = serde_json::from_value(json!({
        "with": { "target": { "the": "cmd.stage/target", "as": "Entity" } }
    }))
    .unwrap();

    // org/salary(x) := bonus :- org/bonus(x) = bonus
    let salary_from_bonus: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": {
            "salary": { "the": "org/salary", "as": "UnsignedInteger" }
        }},
        "when": [{
            "assert": { "with": {
                "bonus": { "the": "org/bonus", "as": "UnsignedInteger" }
            }},
            "where": {
                "this": { "?": { "name": "this" } },
                "bonus": { "?": { "name": "salary" } }
            }
        }]
    }))
    .unwrap();
    let salary_from_bonus = salary_from_bonus.compile().unwrap();

    // assert! derived/tag(x) := t when doc/title(x) = t
    let tagger: InductiveRule = serde_json::from_value(json!({
        "assert!": {
            "with": { "tag": { "the": "derived/tag", "as": "Text" } }
        },
        "when": [{
            "assert": {
                "with": { "title": { "the": "doc/title", "as": "Text" } }
            },
            "where": {
                "this": { "?": { "name": "this" } },
                "title": { "?": { "name": "tag" } }
            }
        }]
    }))
    .unwrap();

    let out = json!({
        "release": "main 120fba8",
        "attributes": {
            "org/salary one UnsignedInteger": salary.to_uri(),
            "org/tag many Text": tag.to_uri(),
        },
        "concepts": {
            "{salary: org/salary one UnsignedInteger, tag: org/tag many Text}": concept.this().to_string(),
            "{target: cmd.stage/target Entity}": stage.this().to_string(),
        },
        "rules": {
            "salary_from_bonus": {
                "entity": salary_from_bonus.this().to_string(),
                "facts": facts(&salary_from_bonus),
            },
            "tagger": {
                "entity": tagger.this().to_string(),
                "facts": facts(&tagger),
            },
        },
    });
    println!("{}", serde_json::to_string_pretty(&out).unwrap());
}
```

# Fixtures captured from the `v0.4.0` release

`v0.4.0.json` is what the `v0.4.0` release, which read every attribute
under a pick, stores: the facts it writes to install seven rules, and
the identities it gives three attributes and two concepts. The rules
read their attributes under `last` (spelled or implied), under `all`,
under `last` over a listed domain, under `max`, under `top` (a listed
`as` without a pick), and over a chain of relations; `tagger` is an
inductive rule whose head is read under `all`. The tests in
`../pick_migration.rs` replay these facts onto a branch of this
release.

It was produced by the program below, added as a workspace member
`rust/capture` of a `v0.4.0` checkout (its `Cargo.toml` depends on
`dialog-corpus`, `dialog-query` and `serde_json`) and run with
`cargo run -p capture`.

```rust
use dialog_corpus::{Changes, Instruction, Statement, Value};
use dialog_query::rule::{DeductiveRuleDescriptor, InductiveRule};
use dialog_query::{AttributeDescriptor, ConceptDescriptor};
use serde_json::{Value as Json, json};

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn value(value: &Value) -> Json {
    match value {
        Value::Bytes(bytes) => json!({ "bytes": hex(bytes) }),
        Value::Entity(entity) => json!({ "entity": entity.to_string() }),
        Value::String(text) => json!({ "string": text }),
        Value::Boolean(flag) => json!({ "boolean": flag }),
        Value::UnsignedInt(n) => json!({ "unsigned": n.to_string() }),
        Value::Symbol(symbol) => json!({ "symbol": symbol.to_string() }),
        other => panic!("not captured: {other:?}"),
    }
}

fn facts(statement: impl Statement) -> Json {
    let mut changes = Changes::new();
    statement.assert(&mut changes);
    let mut facts: Vec<Json> = changes
        .into_instructions()
        .into_iter()
        .map(|instruction| match instruction {
            Instruction::Assert(fact, _) => json!({
                "the": fact.the.to_string(),
                "of": fact.of.to_string(),
                "is": value(&fact.is),
            }),
            Instruction::Retract(_) => panic!("an install retracts nothing"),
        })
        .collect();
    facts.sort_by_key(|fact| fact.to_string());
    Json::Array(facts)
}

fn attribute(spec: Json) -> AttributeDescriptor {
    serde_json::from_value(spec).unwrap()
}

fn deductive(spec: Json) -> Json {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(spec).unwrap();
    let rule = descriptor.compile().unwrap();
    json!({ "entity": rule.this().to_string(), "facts": facts(&rule) })
}

fn main() {
    let salary = json!({ "the": "org/salary", "as": "natural:" });
    let tag = json!({ "the": "org/tag", "as": "text:", "pick": "all:" });
    let state = json!({ "the": "job/state", "as": ["todo", "done"], "pick": "last:" });
    let ranked = json!({ "the": "job/state", "as": ["todo", "done"] });
    let top_salary = json!({ "the": "org/salary", "as": "natural:", "pick": "max:" });
    let contact = json!({ "the": ["user/email", "user/phone"], "as": "text:" });

    let concept: ConceptDescriptor =
        serde_json::from_value(json!({ "with": { "salary": salary, "tag": tag } })).unwrap();
    let stage: ConceptDescriptor = serde_json::from_value(json!({
        "with": { "target": { "the": "cmd.stage/target", "as": "entity:" } }
    }))
    .unwrap();

    // org/salary(x) := bonus :- org/bonus(x) = bonus
    let salary_from_bonus = deductive(json!({
        "deduce": { "with": { "salary": salary } },
        "when": [{
            "assert": { "with": { "bonus": { "the": "org/bonus", "as": "natural:" } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "bonus": { "?": { "name": "salary" } }
            }
        }]
    }));

    // org/tag(x) := t :- doc/label(x) = t, every tag kept
    let tag_from_label = deductive(json!({
        "deduce": { "with": { "tag": tag } },
        "when": [{
            "assert": { "with": { "label": { "the": "doc/label", "as": "text:", "pick": "all:" } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "label": { "?": { "name": "tag" } }
            }
        }]
    }));

    // job/state(x) := s :- job/raw(x) = s, read as the newest of a listed domain
    let state_from_raw = deductive(json!({
        "deduce": { "with": { "state": state } },
        "when": [{
            "assert": { "with": { "raw": { "the": "job/raw", "as": "text:" } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "raw": { "?": { "name": "state" } }
            }
        }]
    }));

    // org/top(x) := s :- org/salary(x) read under max = s
    let top_from_salary = deductive(json!({
        "deduce": { "with": { "top": { "the": "org/top", "as": "natural:" } } },
        "when": [{
            "assert": { "with": { "salary": top_salary } },
            "where": {
                "this": { "?": { "name": "this" } },
                "salary": { "?": { "name": "top" } }
            }
        }]
    }));

    // job/flag(x) := s :- job/state(x) read under top = s
    let flag_from_ranked_state = deductive(json!({
        "deduce": { "with": { "flag": { "the": "job/flag", "as": "text:" } } },
        "when": [{
            "assert": { "with": { "state": ranked } },
            "where": {
                "this": { "?": { "name": "this" } },
                "state": { "?": { "name": "flag" } }
            }
        }]
    }));

    // user/reach(x) := c :- the first of user/email, user/phone = c
    let reach_from_contact = deductive(json!({
        "deduce": { "with": { "reach": { "the": "user/reach", "as": "text:" } } },
        "when": [{
            "assert": { "with": { "contact": contact } },
            "where": {
                "this": { "?": { "name": "this" } },
                "contact": { "?": { "name": "reach" } }
            }
        }]
    }));

    // assert! derived/tag(x) := t when doc/title(x) = t
    let tagger: InductiveRule = serde_json::from_value(json!({
        "assert!": {
            "with": { "tag": { "the": "derived/tag", "as": "text:", "pick": "all:" } }
        },
        "when": [{
            "assert": {
                "with": { "title": { "the": "doc/title", "as": "text:" } }
            },
            "where": {
                "this": { "?": { "name": "this" } },
                "title": { "?": { "name": "tag" } }
            }
        }]
    }))
    .unwrap();

    let out = json!({
        "release": "v0.4.0",
        "attributes": {
            "org/salary last natural": attribute(salary).to_uri(),
            "org/tag all text": attribute(tag).to_uri(),
            "job/state last [todo, done]": attribute(state).to_uri(),
        },
        "concepts": {
            "{salary: org/salary last natural, tag: org/tag all text}": concept.this().to_string(),
            "{target: cmd.stage/target entity}": stage.this().to_string(),
        },
        "rules": {
            "salary_from_bonus": salary_from_bonus,
            "tag_from_label": tag_from_label,
            "state_from_raw": state_from_raw,
            "top_from_salary": top_from_salary,
            "flag_from_ranked_state": flag_from_ranked_state,
            "reach_from_contact": reach_from_contact,
            "tagger": {
                "entity": tagger.this().to_string(),
                "facts": facts(&tagger),
            },
        },
    });
    println!("{}", serde_json::to_string_pretty(&out).unwrap());
}
```

`main-f8f2655.json` is what `main` at `f8f2655` stores for a deductive
rule whose head field is declared `integer:` and whose body reads it
from a `text:` field: a rule this release refuses when it compiles. The
tests in `../../head_type_tests.rs` install these facts as that release
did, past the check, and pin that the rule is inert and listed as
invalid. It was produced by the program below, added as a workspace
member `rust/capture` of a checkout of `f8f2655`.

```rust
use dialog_corpus::{Changes, Instruction, Value};
use dialog_query::Statement;
use dialog_query::rule::DeductiveRuleDescriptor;
use serde_json::{Value as Json, json};

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn value(value: &Value) -> Json {
    match value {
        Value::Bytes(bytes) => json!({ "bytes": hex(bytes) }),
        Value::Entity(entity) => json!({ "entity": entity.to_string() }),
        Value::Symbol(symbol) => json!({ "symbol": symbol.to_string() }),
        Value::String(text) => json!({ "string": text }),
        other => panic!("not captured: {other:?}"),
    }
}

fn main() {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "value": { "the": "note/body", "as": "integer:", "cardinality": "many" } } },
        "when": [{
            "assert": { "with": { "value": { "the": "source/body", "as": "text:", "cardinality": "many" } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "value": { "?": { "name": "value" } }
            }
        }]
    }))
    .unwrap();
    let rule = descriptor.compile().unwrap();
    let mut changes = Changes::new();
    (&rule).assert(&mut changes);
    let mut facts: Vec<Json> = changes
        .into_instructions()
        .into_iter()
        .map(|instruction| match instruction {
            Instruction::Assert(fact, _) => json!({
                "the": fact.the.to_string(),
                "of": fact.of.to_string(),
                "is": value(&fact.is),
            }),
            Instruction::Retract(_) => panic!("an install retracts nothing"),
        })
        .collect();
    facts.sort_by_key(|fact| fact.to_string());
    let out = json!({
        "rules": {
            "text-into-integer": { "entity": rule.this().to_string(), "facts": facts }
        }
    });
    println!("{}", serde_json::to_string_pretty(&out).unwrap());
}
```

# Fixtures of rules binding an optional field

`v0.5.0-optional.json` is what the `v0.5.0` release stores for three
rules over an account, a required `account/name` and an optional
`account/retired-at`: a deductive rule binding `retired-at` to a
variable used once (`optional_bound_once`), one whose head reads that
variable again (`optional_bound_again`), and an inductive rule binding it
once (`optional_bound_once_induced`). `main-853c04c-optional.json` is
what `main` at `853c04c`, after #893 and before the optional-field fix,
stores for the first and the third: a body that blanks the variable.
`../optional_field_tests.rs` replays both through `Branch::migrate`.

Each was produced by a test added to `rust/dialog-query/src` of a
checkout of that revision, with `facts` and `value` as above (an
instruction there is `Instruction::Assert(fact, _)`) and the rules below,
writing the JSON with `serde_json::to_string_pretty`.

```rust
fn account() -> Json {
    json!({ "with": {
        "name": { "the": "account/name", "as": "text:" },
        "retired-at": { "the": "account/retired-at", "as": "text:", "optional": true }
    } })
}

let once: DeductiveRuleDescriptor = serde_json::from_value(json!({
    "deduce": { "with": { "name": { "the": "account.view/name", "as": "text:" } } },
    "when": [{ "assert": account(), "where": {
        "this": { "?": { "name": "this" } },
        "name": { "?": { "name": "name" } },
        "retired-at": { "?": { "name": "retired" } } } }]
})).unwrap();
let again: DeductiveRuleDescriptor = serde_json::from_value(json!({
    "deduce": { "with": {
        "name": { "the": "account.view/name", "as": "text:" },
        "at": { "the": "account.view/retired-at", "as": "text:", "optional": true } } },
    "when": [{ "assert": account(), "where": {
        "this": { "?": { "name": "this" } },
        "name": { "?": { "name": "name" } },
        "retired-at": { "?": { "name": "at" } } } }]
})).unwrap();
let induced: InductiveRule = serde_json::from_value(json!({
    "assert!": { "with": { "name": { "the": "account.copy/name", "as": "text:" } } },
    "when": [{ "assert": account(), "where": {
        "this": { "?": { "name": "this" } },
        "name": { "?": { "name": "name" } },
        "retired-at": { "?": { "name": "retired" } } } }]
})).unwrap();
let out = json!({
    "release": "v0.5.0 875cc7f",
    "rules": {
        "optional_bound_once": { "entity": once.compile().unwrap().this().to_string(), "facts": facts(&once.compile().unwrap()) },
        "optional_bound_again": { "entity": again.compile().unwrap().this().to_string(), "facts": facts(&again.compile().unwrap()) },
        "optional_bound_once_induced": { "entity": induced.this().to_string(), "facts": facts(&induced) },
    },
});
```

`v0.5.0-optional-blank.json` is what the `v0.5.0` release stores for the
same account with `retired-at` left blank by its author
(`"retired-at": { "?": {} }` in the premise's `where`), as a deductive
rule concluding `account.view/name` (`optional_left_blank`) and an
inductive rule asserting `account.copy/name`
(`optional_left_blank_induced`), captured the same way.

# Fixtures of rules typed with bit masks

`main-625cb31-types.json` is a sample of what `main` at `625cb31`, the
release before named types, stores for rules over one attribute,
`demo.t/value`, concluding `demo.t/kept`. The rules are a `type`
constraint, a typed premise, and a `type` constraint under `unless`, over
every single type, sets of types, sized views, numeric intervals (whole,
fractional, wide and infinite bounds, in and out of order), text and
symbol intervals, prefixes, name shapes and conformance. Beside them sit
the comparisons and equalities `main` reads untyped, and a
`boolean/not`. Each record holds the body `main` stored, the entity it
stored it under, and the rows (each value's `Debug`, sorted) the rule
derived on `main` from the values `../../rule_type_corpus_tests.rs`
lists. Each record also has a `class`: what `Branch::migrate` on this
release does with it (`moved` under its identity, `kept` where it is,
or `undecodable`). The conclusion entity is the same for every rule, as
are its indexes (`dialog.rule/derives` `on:demo.t/kept`,
`dialog.rule/reads` `on:demo.t/value`).

The full corpus, 2039 rules, was captured from a checkout of `625cb31`.
A test there compiled every rule shape with `main`'s own
`Type` constructors (`with_interval`, `with_prefix`, `with_name_shape`,
`with_conformance`, serialized in their derived form), installed it with
the values, and wrote one JSON line per rule. A run of this
release over all 2039 moved 1858, kept 37 and listed 144 as
undecodable, and no upgrade failed; every rule moved or kept derived
the rows it derived on `main`. Of the 108 bounded by an infinity, the
54 bounded by the infinity at the end of their side (`<= inf`,
`< inf`) moved, as the type without that bound, and the 54 bounded at
or past it from below (`>= inf`, `> inf`) are undecodable. The sample keeps one rule per
class, rule kind and refinement kind, and per named type or comparison
operator, plus the rules a review found failing the upgrade
(`uint < SignedInt(0)`, `uint < Float(0.0)`) and the infinite bounds
of each kind (`int <= inf`, `float < inf`, `uint? <= inf`, which move,
and `float >= inf`, `float > inf`, which do not), 111 in all.

# Replicas `v0.5.0` wrote

`v0.5.0-devices.json.zst`, `v0.5.0-layered.json.zst`, `v0.5.0-counted.json.zst`
and `v0.5.0-crossed.json.zst` are each a replica on disk: every file of its directory by its path, in hex, as JSON,
zstd-compressed. An unmodified `v0.5.0` (`875cc7f15`) wrote them, through the
filesystem provider: a peer kept at `Location` `peer` of the directory, its
keys in a `CredentialStore` there, and its space `replica`. They hold what no
fact on a branch does: the cell in which 0.5.0 kept how far its rules had run.
`../../migrate_once_tests.rs` migrates them.

The rules in them, each over text:

| name | what it says |
|---|---|
| `labels` | asserts `app.out/label` from `app.user/name` |
| `later` | asserts `app.out/later` from `app.user/name` |
| `noted` | asserts `app.out/noted` from `app.user/name` |
| `titled` | asserts `app.out/label` from `app.user/title` |
| `forgets` | withdraws `app.user/nick` of whoever has a name |
| `alias` | derives `app.user/alias` from `app.user/name` |
| `echoes` | asserts `app.out/echo` from `app.user/alias` |
| `sees-names` | derives `app.see/name` from `app.user/name` |
| `tags`, `tag` | assert `app.out/tag` and `app.out/last` from `app.user/tag`, read and written as many values and as one |
| `sees-tags`, `sees-tag` | derive `app.see/tag` and `app.see/last` from it, the same two ways |

## `v0.5.0-devices.json.zst`

One branch for each device of a space. Each step is a commit or a pull.

1. `main` writes a note. `third` and `fourth` pull it, and nothing after it
   from `main`.
2. `main` installs `labels`, `later`, `forgets`, `alias` and `echoes`, and
   names `user:ann` `Ann`. `other` pulls it and writes a note.
3. On `main` a person writes `user:ann`'s label `Edited`, later `Kept`, echo
   `Mine` and a nick, and a view of their own, `id:view`, that names the
   concept `alias` concludes.
4. `other` pulls that and writes another note.
5. `third` names `user:bob` `Bob`, with a nick, and `main` pulls it. No rule of
   `main` ran over it.
6. `late` pulls `main`, names `user:dan` `Dan`, drops `labels` and installs
   `titled`, `noted` and `sees-names`.
7. `fourth` names `user:eve` `Eve`, and `late` pulls it. No rule of `late` ran
   over it.

## `v0.5.0-layered.json.zst`

1. `main` names `user:ann` `Ann`.
2. The layer `memory:notes`, which `main` points at, takes `alias` and
   `labels`.
3. The stack of the two names `user:bob` `Bob`.
4. `main` installs `later`.

## `v0.5.0-counted.json.zst`

1. `main` and `apart` each name `user:ann`, unknown to each other, `Ann` and
   `Anna`, and `apart` names `user:bob` `Bob`. `main` pulls `apart`.
2. `main` installs `tags`, `tag`, `sees-tags`, `sees-tag` and `sees-names`.
3. It tags `user:ann` `red` and `blue` and `user:bob` `green`, and in a second
   commit `user:ann` `amber`, all as one of many values.
4. `apart` tags `user:bob` `gold`, and `main` pulls it. No rule of `main` ran
   over it.

## `v0.5.0-crossed.json.zst`

1. `main` installs `alias` and names `user:ann` `Ann`. `other` pulls it and
   writes three notes.
2. On `main` a person writes a view of their own, `id:view`, that names the
   concept `alias` concludes. On `other`, which has not seen it, another writes
   the text `mine` in the same cell, at a later edition.
3. `main` pulls `other`. It holds both, and a read of one value gives `mine`.

`../../migrate_once_tests/passed_on.rs` migrates it.

## `v0.5.1-replaced.json.zst`

A replica on disk as those are, by an unmodified `v0.5.1` (`fae15ac10`). Two
pairs of devices, each device a branch: `main` and `other`, `alone` and
`third`. In each pair:

1. The first names `user:ann` `Ann`, installs `labels` and writes a note. The
   second pulls it and writes a note.
2. The first names `user:bob` `Bob`, takes back the label `labels` wrote for
   it, and writes a title, `Dr`, of `user:ivy`, who has no name.
3. The second drops `labels`. `other` installs `titled`, which labels by title,
   and `both`, which writes the label and `later` by name. `third` installs
   `again`, which writes what `labels` does by another body.
4. The first pulls that, and commits nothing.

At the next commit of `main` 0.5.1 labels `user:bob` `Bob` and `user:ivy` `Dr`,
and writes `later` of `user:ann` and `user:bob`. At the next of `alone` it
labels `user:bob` `Bob` again.

## `v0.5.0-returned.json.zst`

The one store that `v0.5.0` wrote, this release migrated, and `v0.5.0` opened and
wrote again. All on `main`:

1. 0.5.0 writes a note, installs `labels` and `alias`, and names `user:ann`
   `Ann`.
2. This release, with the rule names of #1630, migrates the branch, installs
   `later`, which has an `unless` for its own answer, and writes
   `app.kept/list` `["a", "b"]` and `app.kept/map` `{"k": "v"}` of `id:one`.
3. 0.5.0 installs `noted`, which fires for Ann, and names `user:bob` `Bob`.

## `tonk-v0.6.17-v0.9.5.json.zst` and `tonk-v0.7.0-v0.9.5.json.zst`

Two spaces an application wrote with one release and went on with in the next:
tonk v0.6.17 or v0.7.0, and then v0.9.5, which holds dialog `v0.5.0`. No later
release opened them. Each is a device's home directory of which the space, the
peer's own space and the peer's key are kept, under the paths the stores above
have; no content is changed. The names and items were made up for this and the
keys were made for it alone.

1. The first release writes the concepts, the rules `big-item` (derived, of an
   item over ten) and `rename`, and the items Alpha, Beta and Gamma.
2. The rule that an item starts "open" is installed, and a person sets Alpha to
   "done": both by v0.6.17 in the first store, and by v0.9.5 in the second.
3. v0.9.5 writes the item Delta.

In the first store v0.9.5's own upgrade has put Alpha back to "open".
`../../migrate_once_tests/chained.rs` migrates them.

## `tonk-v0.6.17.json.zst`

A space tonk v0.6.17 wrote and no later release opened, in the format above. Its
27 rules, 24 of the application's library and 3 a person wrote, have a body with
no `format` key and types named `Text` and `Entity`. v0.9.5 installed each anew
at its first read. The names and items were made up for this. The space's key
was not kept: the one here, and the peer beside it, are those of
`tonk-v0.6.17-v0.9.5.json.zst`.

It holds the items Alpha (4, red), Beta (12.5, blue) and Gamma (40, blue), and
the rules `big-item` (derived, of an item over ten), `loud` (derived, of an item
that is not big) and `rename` (an effect on a command). The same file of tests
migrates it.

## `v0.5.0-shared-20.json.zst` and `v0.5.0-shared-1000.json.zst`

The directory a space is shared in, as `v0.5.0` pushed to it
through its filesystem remote. The key of the space is the Ed25519 key of 32
bytes `7`. One device wrote it:

1. It holds `app.in/r0` `zero`, `app.in/r1` `one` and `plain/note` `first`, of
   `id:one`.
2. It installs a library of 20 rules, or of 1000, in one commit. The rule `n`
   takes `app.in/r<n>` to `app.out/r<n>`: an even one derives it, an odd one
   asserts it.
3. It writes `app.out/r1` `Edited`, and pushes.

The files under `site/` are that directory. The fixture of 20 rules holds beside
it, by their own paths, the files of the device that wrote it.

`../../migrate_once_tests/joined.rs` joins it and migrates it.

# Fixtures of rules over a sized float

`v0.5.0-sized-floats.json` is what 0.5.0 stores for rules that read or
conclude a `float:32` or a `float:64`, and what it answered from them. For
each of the two types there are nine cases: a value copied, a join of two
relations, one concept naming both, a constant, a comparison, a sum, a
cardinality-many read, an optional field, and a rule over what another
derives, whose concept is transient. A case holds the facts 0.5.0 wrote in
`dialog.rule/` and `dialog.concept/` (`installed`), the facts committed after
(`facts`), the concepts asked for (`ask`, as 0.5.0 spells them) and the rows
of each (`answers`). It was captured on a checkout of `v0.5.0`, by a test
that installs each case's rules on a branch, commits its facts and reads
both back.

# Fixtures of rules over the entries of a collection

`v0.5.1-collections.json` is what 0.5.1 (`fae15ac10`) stores for rules that
read or write the entries of a collection, and what it answered from them. For
a dictionary and a sequence, each of one value and of many, there are five
cases, by where the rule names the collection: a premise, the head of a
deduction, an `unless`, the trigger of an effect, and what an effect writes. A
case holds the rule as it was written (`rule`), its `dialog.rule/` facts
(`installed`), the facts committed after it, one a commit (`facts`), what the
rule writes (`writes`) and the rows of that (`answers`). It was captured on a
checkout of `v0.5.1`, by a test that commits both and reads the rows back.

# Fixtures of rules that conclude one entry of a collection

`v0.5.1-named-keys.json` is eleven small programs of rules over the entries of
one dictionary, as 0.5.1 (`fae15ac10`) stores them: the rules as they were
written (`rules`), the facts beside them (`facts`), the `dialog.rule/` facts of
each rule (`installed`), what 0.5.1 answered (`answered`), and what the rules
conclude with the facts (`answers`). They are eleven of 3,000 random programs
that a test on a checkout of `v0.5.1` saved and read back.

# Fixtures of rules whose head names a layer

`v0.5.0-layer-heads.json` is what 0.5.0 (`875cc7f15`) stores for eight
deductive rules that derive `x/v` from `x/s`, by what the head says of a
layer: nothing, `memory:`, `session:`, `memory:b`, `mail:box`, `control:`, the
variable its premise reads under (`:in ?l` on both), and a variable a fact
names. 0.5.0 gives the first six one entity. Each was committed there and its
`dialog.rule/` facts read back from the branch. `../layer_head_migration.rs`
lands each as a peer's facts.

# Fixtures of two rules under one entity, one of them retracted

`v0.5.0-one-of-two-retracted.json` is what 0.5.0 (`875cc7f15`) stores of two
rules that differ only in the layer they read, once as deductions and once as
effects: `x/v` from `x/s`, in any layer and in `session:tab`. 0.5.0 gives both
one entity and one set of index facts. They were committed there on a branch
(`installed`), then the rule reading in any layer was retracted with
`Transaction::retract` (`facts`): the other's body is left with no index. Both
states are the facts of the entity read back from the branch, by a program added
to a checkout of `v0.5.0`. `../../../../stack/layer_names_tests.rs` lands the
second as a peer's facts.

# Fixtures of rules typed by the order of their premises

`notation-f678185cd.json` is what `feat/notation-integration` at
`f678185cd` stores for two deductive rules concluding `x/v`, which that
revision typed in the order their premises are written (#1718):

- `length-read-as-integer` concludes the length of the text a thing holds
  under `x/t` where `x/n`, read as an integer, is that number. It was
  accepted with the read of `x/n` written last, and the body it stored, with
  the reads first, was refused.
- `three-by-one-and-a-half` concludes `1 + 2`, times `1.5`, of each thing
  with a natural under `x/n`. It was accepted in every order and answered
  nothing.

Each was compiled there from its JSON, and its facts are the instructions
`Statement::assert` made of it. `../../stored_premise_order_tests.rs` lands
both as a peer's facts.

# A file of the exporter of 0.5.0

`v0.5.0-export.csv` is what `Branch::export` of `v0.5.0` (`875cc7f15`) wrote
through its `CsvExporter`, with a `cause` column, run by a test added to a
checkout of it. The branch held one commit: a deductive rule concluding `doc/label` from `doc/title`, and 14
facts under `doc/`, one or two of every type 0.5.0 had, among them a text with
quotes and line ends, an empty text, the greatest natural number, an infinity and
1,000 bytes. `../../import_tests.rs` imports it and lists the facts.
