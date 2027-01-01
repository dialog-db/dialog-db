//! A rule built in Rust and the same rule written in the notation are one
//! definition (#1665).
//!
//! Each case holds a rule built with the Rust interface and its primitive
//! form as text. The rule's definition is compared with that of the rule the
//! notation compiles the text to, and with the text itself, read as a value.
//! They are compared by their canonical values, since two authors name the
//! variables their own way.

use std::slice::from_ref;

use dialog_corpus::Composite;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Step, Syntax, parse};
use dialog_query::constraint::{Coalesce, TypeOf};
use dialog_query::definition::{BuildError, Definition, Unsayable};
use dialog_query::error::TypeError;
use dialog_query::proposition::shaped::{Read, Selected, Shaped};
use dialog_query::resolver::{ResolverQuery, TreeEntryQuery};
use dialog_query::rule::canonical::Label;
use dialog_query::rule::write::{Fold, Write, Writes};
use dialog_query::selective::Selective;
use dialog_query::type_system::Type as Kind;
use dialog_query::types::Any;
use dialog_query::{
    AttributeDescriptor, AttributeQuery, Cardinality, Concept, ConceptDescriptor,
    ConceptFieldDescriptor, ConceptQuery, Constraint, DeductiveRule, Entity, InductiveRule, Keyed,
    ListPattern, MapPattern, OptionalAttributeQuery, Parameters, Pattern, Premise, Proposition,
    Query, Relation, SetPart, Term, The, Type, Value, When, the,
};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

fn symbol(name: &str) -> Value {
    let name = match name.contains('/') {
        true => name.to_string(),
        false => format!("/{name}"),
    };
    Value::Symbol(name.parse().expect("a symbol"))
}

/// The value `tree` is as data: a list, a tuple, a set or a map of the parts
/// written, and a symbol for every name.
fn value(tree: &Syntax) -> Value {
    let all = |items: &[Syntax]| items.iter().map(value).collect::<Vec<_>>();
    match tree {
        Syntax::Variable(name) => symbol(&format!("?{name}")),
        Syntax::Reference(name) => symbol(name),
        Syntax::Blank => symbol("_"),
        Syntax::Constant(held) => held.clone(),
        // `...` before a part is an item of its own.
        Syntax::Tuple(items) => {
            let items = items.iter().flat_map(|item| match item.operand() {
                Some(operand) if item.applies() == Some("...") => {
                    [vec![symbol("...")], all(&operand.items)].concat()
                }
                _ => vec![value(item)],
            });
            Composite::tuple(items).expect("a tuple").into()
        }
        Syntax::Application(operator, operand) => {
            let mut items = vec![value(operator)];
            items.extend(all(&operand.items));
            // A struct at the end is held by its keys.
            if !operand.terms.is_empty() {
                let terms = operand.terms.iter();
                let struct_ = terms.map(|(key, held)| (Value::String(key.clone()), value(held)));
                items.push(Composite::map(struct_).expect("a map").into());
            }
            Composite::list(items).expect("a list").into()
        }
        Syntax::Map(entries) if is_set(entries) => {
            Composite::set(entries.iter().map(|(_, held)| value(held)))
                .expect("a set")
                .into()
        }
        Syntax::Map(entries) => Composite::map(entries.iter().map(|(key, held)| {
            // A key is text, however the parser holds its name.
            let key = match key {
                Syntax::Reference(name) if name != "..." => Value::String(name.clone()),
                Syntax::Constant(Value::Entity(name)) => {
                    Value::String(name.as_str().trim_end_matches(':').into())
                }
                key => value(key),
            };
            (key, value(held))
        }))
        .expect("a map")
        .into(),
        Syntax::Said(..) => panic!("nothing is said of a primitive form: {tree}"),
    }
}

fn is_set(entries: &[(Syntax, Syntax)]) -> bool {
    !entries.is_empty()
        && entries
            .iter()
            .all(|(key, _)| matches!(key, Syntax::Reference(name) if name.is_empty()))
}

/// The definition of the one rule `text` is.
fn written(text: &str) -> Definition {
    let analyzer = Analyzer::new().expect("an analyzer");
    let checked = check(&analyzer, text);
    let [step] = checked.steps() else {
        let refused: Vec<_> = checked.diagnostics().iter().map(|it| &it.message).collect();
        panic!("one rule: {refused:?}");
    };
    match step {
        Step::Deduce(rule) => Definition::try_from(&rule.rule),
        Step::Induce(rule) => Definition::try_from(&rule.rule),
        other => panic!("a rule: {other:?}"),
    }
    .expect("a definition")
}

/// Check that `built` is the rule whose primitive form is `text`, and that
/// the notation's rule of it is too.
#[track_caller]
fn agrees(built: Result<Definition, BuildError>, text: &str) {
    agree(built, &[form(text), written(text)]);
}

/// The definition `text` is, read as a value.
fn form(text: &str) -> Definition {
    let trees = parse(text).expect("a form");
    Definition::read(&value(&trees[0])).expect("a primitive form")
}

#[track_caller]
fn agree(built: Result<Definition, BuildError>, others: &[Definition]) {
    let canonical = |definition: &Definition| definition.canonical().expect("a canonical value");
    let built = canonical(&built.expect("a definition"));
    let shown = |value: &Value| Syntax::try_from(value).expect("a form").to_string();
    for other in others {
        let other = canonical(other);
        assert_eq!(shown(&built), shown(&other));
        assert_eq!(built, other);
    }
}

fn deduced(conclusion: ConceptDescriptor, when: Vec<Premise>) -> Result<Definition, BuildError> {
    said(DeductiveRule::new(conclusion, when))
}

/// The definition of `rule`, or why there is none, for which it does not
/// compile.
#[track_caller]
fn said(rule: Result<DeductiveRule, TypeError>) -> Result<Definition, BuildError> {
    match rule {
        Ok(rule) => Definition::try_from(&rule),
        Err(TypeError::NoDefinition { why, .. }) => Err(*why),
        Err(other) => panic!("a rule: {other}"),
    }
}

fn var(name: &str) -> Term<Any> {
    Term::var(name)
}

fn attribute(the: Relation, cardinality: Cardinality, kind: Option<Type>) -> AttributeDescriptor {
    AttributeDescriptor::new(the, "", cardinality, kind)
}

/// `demo.probe/out`, of text, read into `out`.
fn out() -> ConceptDescriptor {
    concluding(Some(Type::String))
}

fn concluding(kind: Option<Type>) -> ConceptDescriptor {
    ConceptDescriptor::try_from([(
        "out",
        attribute(the!("demo.probe/out"), Cardinality::One, kind),
    )])
    .expect("a concept")
}

/// `the` of `of` is `is`, one or many.
fn read(the: Relation, of: &str, is: Term<Any>, cardinality: Cardinality) -> AttributeQuery {
    AttributeQuery::new(
        Term::from(the),
        Term::var(of),
        is,
        Term::blank(),
        Some(cardinality),
    )
}

fn text(name: &str) -> Term<Any> {
    Term::<String>::var(name).into()
}

fn natural(name: &str) -> Term<Any> {
    Term::typed_var(name, Kind::from(Type::UnsignedInt))
}

/// `demo.probe/name` of `?this` is the text `?out`.
fn named() -> Premise {
    read(
        the!("demo.probe/name"),
        "this",
        text("out"),
        Cardinality::One,
    )
    .into()
}

const NAMED: &str = "(_ dialog/claim-one {:the :demo.probe/name :of ?e :is (text ?out)})";
const OUT: &str = "#{(_ dialog/claim-one {:the :demo.probe/out :of ?e :is (text ?out)})}";

/// A rule of `named` and `premise`, against `text` beside its form.
#[track_caller]
fn beside(premise: impl Into<Premise>, text: &str) {
    agrees(
        deduced(out(), vec![named(), premise.into()]),
        &format!("(deduce {{:when #{{{NAMED} {text}}} :assert {OUT}}})"),
    );
}

/// [`beside`], of a premise the notation compiles to another spelling, or has
/// none of yet: against the form alone.
#[track_caller]
fn beside_form(premises: Vec<Premise>, text: &str) {
    let when = [vec![named()], premises].concat();
    let text = format!("(deduce {{:when #{{{NAMED} {text}}} :assert {OUT}}})");
    agree(deduced(out(), when), &[form(&text)]);
}

/// Why the definition of a rule of `named` and `premise` is refused.
#[track_caller]
fn refused(premise: impl Into<Premise>) -> Unsayable {
    let premise = premise.into();
    match deduced(out(), vec![named(), premise]) {
        Err(BuildError::Premise { why, .. }) => why,
        other => panic!("a refusal: {other:?}"),
    }
}

#[dialog_common::test]
fn it_builds_reads_of_a_relation() {
    beside(
        read(
            the!("demo.probe/age"),
            "this",
            natural("age"),
            Cardinality::One,
        ),
        "(_ dialog/claim-one {:the :demo.probe/age :of ?e :is (natural ?age)})",
    );
    beside(
        read(
            the!("demo.probe/tag"),
            "this",
            text("tag"),
            Cardinality::Many,
        ),
        "(_ dialog/claim-many {:the :demo.probe/tag :of ?e :is (text ?tag)})",
    );
    beside(
        read(
            the!("demo.probe/any"),
            "this",
            var("any"),
            Cardinality::Many,
        ),
        "(_ dialog/claim-many {:the :demo.probe/any :of ?e :is ?any})",
    );
    beside(
        read(
            the!("demo.probe/age"),
            "this",
            Term::Constant(Value::UnsignedInt(4)),
            Cardinality::One,
        ),
        "(_ dialog/claim-one {:the :demo.probe/age :of ?e :is 4})",
    );
    beside(
        read(
            the!("demo.probe/tag"),
            "this",
            Term::blank(),
            Cardinality::Many,
        ),
        "(_ dialog/claim-many {:the :demo.probe/tag :of ?e :is _})",
    );
}

#[dialog_common::test]
fn it_builds_an_attribute_expression() {
    beside(
        person::Tag::of(Term::<Entity>::var("this")).is(Term::<String>::var("tag")),
        "(_ dialog/claim-many {:the :demo.person/tag :of ?e :is (text ?tag)})",
    );
}

/// A type that lists the entities a value is one of.
#[dialog_common::test]
fn it_builds_a_listing() {
    let entity = |name: &str| name.parse::<Entity>().expect("an entity");
    let state = Kind::from(Type::Entity).with_among([entity("open:"), entity("done:")]);
    // The notation writes one in a claim and not in a rule.
    beside_form(
        vec![
            read(
                the!("demo.probe/state"),
                "this",
                Term::typed_var("state", state.expect("a listing")),
                Cardinality::One,
            )
            .into(),
        ],
        "(_ dialog/claim-one {:the :demo.probe/state :of ?e :is (#[:done :open] ?state)})",
    );
}

#[dialog_common::test]
fn it_builds_reads_of_a_keyed_collection() {
    let items = |keyed: Keyed, key: Option<Term<Any>>| {
        let the = The::collection("demo.list".parse().expect("a domain"), keyed);
        Premise::Assert(
            Shaped::read(Read {
                the: Selected::Collection(the),
                cardinality: Cardinality::One,
                pick: None,
                optional: false,
                of: Term::var("this"),
                is: Pattern::Term(text("item")),
                key,
                cause: Term::blank(),
                layer: Term::blank(),
                deduced: Term::blank(),
            })
            .expect("a read"),
        )
    };
    beside_form(
        vec![items(Keyed::Dictionary, Some(var("key")))],
        "(_ dialog/claim-one {:the {:domain :demo.list :name ?key} :of ?e :is (text ?item)})",
    );
    beside_form(
        vec![items(Keyed::Sequence, Some(var("key")))],
        "(_ dialog/claim-one {:the {:domain :demo.list :name ?key :by :position}
                       :of ?e :is (text ?item)})",
    );
}

#[dialog_common::test]
fn it_builds_the_greatest_and_the_least() {
    for (pick, word) in [
        (Selective::Max, "dialog/claim-max"),
        (Selective::Min, "dialog/claim-min"),
        (Selective::Last, "dialog/claim-one"),
    ] {
        let field = ConceptFieldDescriptor::required(attribute(
            the!("demo.probe/score"),
            Cardinality::Many,
            Some(Type::UnsignedInt),
        ))
        .picking(pick)
        .expect("a field");
        let mut terms = Parameters::new();
        terms.insert("this".into(), var("this"));
        terms.insert("score".into(), var("score"));
        beside(
            Premise::Assert(Proposition::Concept(ConceptQuery {
                predicate: ConceptDescriptor::try_from(vec![("score".to_string(), field)])
                    .expect("a concept"),
                terms,
            })),
            &format!("(_ {word} {{:the :demo.probe/score :of ?e :is (natural ?score)}})"),
        );
    }
}

#[dialog_common::test]
fn it_builds_a_read_that_may_find_nothing() {
    beside(
        OptionalAttributeQuery::new(
            Term::from(the!("demo.probe/age")),
            Term::var("this"),
            natural("age"),
            Term::blank(),
            Some(Cardinality::One),
        ),
        "(_ dialog/claim-one {:the :demo.probe/age :of ?e :is (option (natural ?age))})",
    );
}

#[dialog_common::test]
fn it_builds_the_layer_and_the_origin_of_a_read() {
    let age = || {
        read(
            the!("demo.probe/age"),
            "this",
            natural("age"),
            Cardinality::One,
        )
    };
    beside(
        age().with_layer(Term::Constant(Value::Entity("memory:".parse().unwrap()))),
        "(:memory dialog/claim-one {:the :demo.probe/age :of ?e :is (natural ?age)})",
    );
    beside(
        age().with_layer(Term::var("layer")),
        "(?layer dialog/claim-one {:the :demo.probe/age :of ?e :is (natural ?age)})",
    );
    beside(
        age().with_layer(Term::blank()),
        "(_ dialog/claim-one {:the :demo.probe/age :of ?e :is (natural ?age)})",
    );
    beside(
        age().with_deduced(Term::from(true)),
        "(_ dialog/claim-one {:the :demo.probe/age :of ?e :is (natural ?age) :deduced true})",
    );
    beside(
        age().with_deduced(Term::var("deduced")),
        "(_ dialog/claim-one {:the :demo.probe/age :of ?e :is (natural ?age) :deduced ?d})",
    );
}

#[dialog_common::test]
fn it_builds_what_must_not_hold() {
    beside(
        !read(
            the!("demo.probe/gone"),
            "this",
            Term::blank(),
            Cardinality::Many,
        ),
        "(unless (_ dialog/claim-many {:the :demo.probe/gone :of ?e :is _}))",
    );
    beside_form(
        vec![!text("out").starts_with("Draft")],
        "(unless (?out dialog/starts-with \"Draft\"))",
    );
}

#[dialog_common::test]
fn it_builds_every_constraint() {
    let age = || {
        Premise::from(read(
            the!("demo.probe/age"),
            "this",
            natural("age"),
            Cardinality::One,
        ))
    };
    let old = || {
        read(
            the!("demo.probe/old"),
            "this",
            natural("old"),
            Cardinality::One,
        )
        .into()
    };
    let numbers = "(_ dialog/claim-one {:the :demo.probe/age :of ?e :is (natural ?age)})
                   (_ dialog/claim-one {:the :demo.probe/old :of ?e :is (natural ?old)})";
    use dialog_query::constraint::{AtLeast, AtMost, GreaterThan, LessThan};
    let compared: [(Constraint, &str); 4] = [
        (
            LessThan::new(natural("age"), natural("old")).into(),
            "dialog/<",
        ),
        (
            AtMost::new(natural("age"), natural("old")).into(),
            "dialog/<=",
        ),
        (
            GreaterThan::new(natural("age"), natural("old")).into(),
            "dialog/>",
        ),
        (
            AtLeast::new(natural("age"), natural("old")).into(),
            "dialog/>=",
        ),
    ];
    for (constraint, name) in compared {
        agrees(
            deduced(out(), vec![named(), age(), old(), constraint.into()]),
            &format!("(deduce {{:when #{{{NAMED} {numbers} (?age {name} ?old)}} :assert {OUT}}})"),
        );
    }
    // The notation has no spelling of this one in a rule yet.
    beside_form(
        vec![text("out").starts_with("a")],
        "(?out dialog/starts-with \"a\")",
    );
    // The notation stores a rule of two variables tied as the rule of one.
    let tied = "(?made dialog/= ?out)";
    beside_form(vec![Pattern::from(var("made")).is(text("out"))], tied);
    let tied = format!("(deduce {{:when #{{{NAMED} {tied}}} :assert {OUT}}})");
    agree(deduced(out(), vec![named()]), &[written(&tied)]);
}

#[dialog_common::test]
fn it_builds_a_type_said_of_a_variable() {
    let any = read(the!("demo.probe/any"), "this", var("any"), Cardinality::One);
    agrees(
        deduced(out(), vec![named(), any.into(), var("any").entity()]),
        &format!(
            "(deduce {{:when #{{{NAMED} (_ dialog/claim-one {{:the :demo.probe/any :of ?e :is ?any}})
                                (entity ?any)}} :assert {OUT}}})"
        ),
    );
}

#[dialog_common::test]
fn it_builds_formulas() {
    use dialog_query::formula::{math::Sum, string::Length};
    beside(
        Query::<Length> {
            of: Term::var("out"),
            is: Term::var("length"),
        },
        "(?out dialog/text-length ?length)",
    );
    let age = read(
        the!("demo.probe/age"),
        "this",
        natural("age"),
        Cardinality::One,
    );
    let sum = Query::<Sum> {
        of: Term::var("age"),
        with: Term::Constant(Value::UnsignedInt(1)),
        is: Term::var("next"),
    };
    // The notation's compile sets what arithmetic makes equal to `?next` in a
    // premise beside it.
    beside_form(
        vec![age.into(), sum.into()],
        "(_ dialog/claim-one {:the :demo.probe/age :of ?e :is (natural ?age)})
         ({:of ?age :with 1} dialog/math-sum ?next)",
    );
    // How a decimal is rounded is given to the formula too, though it can do
    // without, and is left out where nothing says it.
    let quotient = |cells: &str| {
        let premise = format!(
            r#"{{"assert": "decimal/quotient",
                "where": {{"of": 1, "by": 4, "is": {{"?": {{"name": "share"}}}} {cells}}}}}"#
        );
        let premise: Proposition = serde_json::from_str(&premise).expect("a premise");
        Premise::Assert(premise)
    };
    beside_form(
        vec![quotient(r#", "places": 2, "round": "nearest""#)],
        "({:of 1 :by 4 :places 2 :round \"nearest\"} dialog/decimal-quotient ?share)",
    );
    beside_form(
        vec![quotient("")],
        "({:of 1 :by 4} dialog/decimal-quotient ?share)",
    );
}

#[dialog_common::test]
fn it_builds_patterns() {
    let holding = |is: Pattern| {
        let mut terms = Parameters::new();
        terms.insert("this".into(), var("this"));
        terms.set("payload".into(), is);
        Premise::Assert(Proposition::Concept(ConceptQuery {
            predicate: ConceptDescriptor::try_from([(
                "payload",
                attribute(the!("demo.probe/payload"), Cardinality::One, None),
            )])
            .expect("a concept"),
            terms,
        }))
    };
    let title = || {
        (
            Value::from("title".to_string()),
            Pattern::Term(var("title")),
        )
    };
    // With no rest it is the map of its entries alone, which the notation has
    // no spelling of: its struct matches one that holds more.
    beside_form(
        vec![holding(Pattern::Map(
            MapPattern::new([title()]).expect("a pattern"),
        ))],
        "(_ dialog/claim-one {:the :demo.probe/payload :of ?e :is {:title ?title}})",
    );
    beside(
        holding(Pattern::Map(
            MapPattern::new([title()])
                .expect("a pattern")
                .with_rest(Term::blank()),
        )),
        "(_ dialog/claim-one {:the :demo.probe/payload :of ?e :is {:title ?title ... _}})",
    );
    beside(
        holding(Pattern::Map(
            MapPattern::new([title()])
                .expect("a pattern")
                .with_rest(var("rest")),
        )),
        "(_ dialog/claim-one {:the :demo.probe/payload :of ?e :is {:title ?title ... ?rest}})",
    );
    beside(
        holding(Pattern::tuple([var("first"), var("second")])),
        "(_ dialog/claim-one {:the :demo.probe/payload :of ?e :is [?first ?second]})",
    );
}

/// A premise that `demo.probe/payload` of `?this` is `is`.
fn payload(is: Pattern) -> Premise {
    let payload = attribute(the!("demo.probe/payload"), Cardinality::One, None);
    let mut terms = Parameters::new();
    terms.insert("this".into(), var("this"));
    terms.set("payload".into(), is);
    Premise::Assert(Proposition::Concept(ConceptQuery {
        predicate: ConceptDescriptor::try_from([("payload", payload)]).expect("a concept"),
        terms,
    }))
}

/// What stands in a list is data, so the type of a part is a premise beside
/// the list, once, and none where a fact gives the variable that type.
#[dialog_common::test]
fn it_builds_the_type_of_a_part_of_a_list_beside_it() {
    let list = |is: &str| {
        format!("(_ dialog/claim-one {{:the :demo.probe/payload :of ?e :is (quasiquote {is})}})")
    };
    let typed = |is: Pattern, is_text: &str, types: &str| {
        beside_form(vec![payload(is)], &format!("{} {types}", list(is_text)));
    };
    typed(
        Pattern::list([var("first"), var("second")]),
        "(?first ?second)",
        "",
    );
    typed(
        Pattern::list([text("first"), var("second")]),
        "(?first ?second)",
        "(text ?first)",
    );
    typed(
        Pattern::list([text("first"), text("first"), natural("second")]),
        "(?first ?first ?second)",
        "(text ?first) (natural ?second)",
    );
    // A blank gets a name, for the premise to say.
    typed(
        Pattern::list([Term::<String>::blank().into(), var("second")]),
        "(?item ?second)",
        "(text ?item)",
    );
    // `?out` is a text by the fact beside.
    typed(
        Pattern::list([text("out"), var("second")]),
        "(?out ?second)",
        "",
    );
    // At any depth, also of a list in a tuple. In a tuple alone it stays.
    typed(
        Pattern::list([
            Pattern::tuple([text("first"), var("second")]),
            Pattern::list([natural("third")]),
        ]),
        "([?first ?second] (?third))",
        "(text ?first) (natural ?third)",
    );
    beside_form(
        vec![payload(Pattern::tuple([
            Pattern::from(text("first")),
            Pattern::list([natural("second")]),
        ]))],
        "(_ dialog/claim-one {:the :demo.probe/payload :of ?e
                       :is [(text ?first) (quasiquote (?second))]})
         (natural ?second)",
    );
}

/// The engine builds what a write holds by a premise of the body, so the type
/// of a part is one of the body too.
#[dialog_common::test]
fn it_builds_the_type_of_a_part_of_a_written_list_in_the_body() {
    let write = Write::new(
        attribute(the!("demo.probe/pair"), Cardinality::One, None),
        var("this"),
        Pattern::list([text("out"), text("age"), var("age")]),
    );
    let age = read(the!("demo.probe/age"), "this", var("age"), Cardinality::One);
    let rule = DeductiveRule::deduce(vec![write], vec![named(), age.into()]).expect("a rule");
    agree(
        Definition::try_from(&rule),
        &[form(&format!(
            "(deduce {{:when #{{{NAMED} (text ?age)
                               (_ dialog/claim-one {{:the :demo.probe/age :of ?e :is ?age}})}}
                      :assert #{{(_ dialog/claim-one {{:the :demo.probe/pair :of ?e
                                                :is (quasiquote (?out ?age ?age))}})}}}})"
        ))],
    );
}

/// Under `unless` a premise beside the list has no room, so the type of a part
/// has to be one its variable has already.
#[dialog_common::test]
fn it_refuses_the_type_of_a_part_of_a_list_that_must_not_hold() {
    // What binds `?first` and `?second` says no type of them.
    let bound = |name| {
        let the = the!("demo.probe/part");
        Premise::from(read(the, "this", var(name), Cardinality::Many))
    };
    for (part, found) in [
        (text("first"), "(text ?first)"),
        (Term::<String>::blank().into(), "(text _)"),
    ] {
        let absent = !payload(Pattern::list([part, var("second")]));
        let when = vec![named(), bound("first"), bound("second"), absent];
        assert!(
            matches!(
                deduced(out(), when),
                Err(BuildError::Premise { why: Unsayable::TypeInList(part), .. }) if part == found
            ),
            "{found}"
        );
    }
    beside_form(
        vec![!payload(Pattern::list([text("out")]))],
        "(unless (_ dialog/claim-one {:the :demo.probe/payload :of ?e :is (quasiquote (?out))}))",
    );
}

/// `?x` as data reads as a variable in a list that holds one, so it stands
/// beside the list.
#[dialog_common::test]
fn it_builds_a_mark_as_data_beside_its_list() {
    let mark = Term::<Any>::Constant(symbol("?x"));
    let built = |mark: Term<Any>| {
        let premise = payload(Pattern::list([mark, var("second")]));
        let built = deduced(out(), vec![named(), premise]).expect("a definition");
        built.canonical().expect("a canonical value")
    };
    let marked = built(mark);
    assert_ne!(marked, built(var("x")), "it is no variable");
    let back = Definition::read_canonical(&marked).expect("a definition");
    assert_eq!(back.canonical().expect("a canonical value"), marked);
}

mod person {
    use dialog_query::{Attribute, Entity};

    #[derive(Attribute, Clone, PartialEq)]
    #[domain("demo.person")]
    pub struct Name(pub String);

    #[derive(Attribute, Clone, PartialEq)]
    #[domain("demo.person")]
    pub struct Age(pub u32);

    #[derive(Attribute, Clone, PartialEq)]
    #[domain("demo.person")]
    #[cardinality(many)]
    pub struct Tag(pub String);

    #[derive(Attribute, Clone, PartialEq)]
    #[domain("demo.person")]
    pub struct Manager(pub Entity);
}

/// Two fields that have to be there, and one that may not be.
#[derive(Concept, Debug, Clone, PartialEq)]
pub struct Person {
    pub this: Entity,
    pub name: person::Name,
    pub age: person::Age,
    pub tag: Option<person::Tag>,
}

/// One field.
#[derive(Concept, Debug, Clone, PartialEq)]
pub struct Named {
    pub this: Entity,
    pub name: person::Name,
}

/// One field, whose value is a [`Person`].
#[derive(Concept, Debug, Clone, PartialEq)]
pub struct Managed {
    pub this: Entity,
    #[dialog(conforms = Person)]
    pub manager: person::Manager,
}

fn rule(concept: &ConceptDescriptor, when: impl When) -> Result<Definition, BuildError> {
    deduced(concept.clone(), when.into_premises().into_vec())
}

#[dialog_common::test]
fn it_builds_a_rule_of_the_derived_types() {
    fn greeted(named: Query<Named>) -> impl When {
        (Query::<Person> {
            this: named.this,
            name: named.name,
            age: Term::blank(),
            tag: Term::blank(),
        },)
    }
    // Every required field is read, the one left blank too, and the optional
    // one only where it is bound.
    agrees(
        rule(Named::descriptor(), greeted(Query::<Named>::default())),
        "(deduce {:when #{(_ dialog/claim-one {:the :demo.person/name :of ?e :is (text ?name)})
                          (_ dialog/claim-one {:the :demo.person/age :of ?e :is (natural32 _)})}
                  :assert #{(_ dialog/claim-one {:the :demo.person/name :of ?e :is (text ?name)})}})",
    );
}

#[dialog_common::test]
fn it_builds_a_concept_as_its_facts() {
    let person = |this: Term<Entity>, tag: Term<Option<String>>| Query::<Person> {
        this,
        name: Term::from("Ann".to_string()),
        age: Term::var("age"),
        tag,
    };
    // An optional field is read where something else reads its variable.
    beside_form(
        vec![
            person(Term::var("who"), Term::var("tag")).into(),
            Premise::from(Constraint::from(Coalesce::new(
                var("tag"),
                Term::Constant(Value::from("none".to_string())),
                var("known"),
            ))),
        ],
        "(_ dialog/claim-one {:the :demo.person/name :of ?who :is \"Ann\"})
         (_ dialog/claim-one {:the :demo.person/age :of ?who :is (natural32 ?age)})
         (_ dialog/claim-many {:the :demo.person/tag :of ?who :is (option (text ?tag))})
         ({:source ?tag :fallback \"none\"} dialog/coalesce ?known)",
    );
    // Its facts are of one entity, whether the premise names it or not.
    beside(
        person(Term::blank(), Term::blank()),
        "(_ dialog/claim-one {:the :demo.person/name :of ?who :is \"Ann\"})
         (_ dialog/claim-one {:the :demo.person/age :of ?who :is (natural32 ?age)})",
    );
}

#[dialog_common::test]
fn it_builds_a_field_of_a_concept_as_the_facts_of_both() {
    beside(
        Query::<Managed> {
            this: Term::var("this"),
            manager: Term::blank(),
        },
        "(_ dialog/claim-one {:the :demo.person/manager :of ?e :is (entity ?m)})
         (_ dialog/claim-one {:the :demo.person/name :of ?m :is (text _)})
         (_ dialog/claim-one {:the :demo.person/age :of ?m :is (natural32 _)})",
    );
}

/// A field is read through the type it is declared as. Another type its term
/// carries is said beside the read.
#[dialog_common::test]
fn it_builds_a_field_under_the_type_it_is_declared_as() {
    let aged = |age: Term<Any>| {
        let mut terms = Parameters::new();
        terms.insert("this".into(), var("this"));
        terms.insert("age".into(), age);
        Premise::Assert(Proposition::Concept(ConceptQuery {
            predicate: ConceptDescriptor::try_from([(
                "age",
                attribute(the!("demo.probe/age"), Cardinality::One, Some(Type::U8)),
            )])
            .expect("a concept"),
            terms,
        }))
    };
    let read = "(_ dialog/claim-one {:the :demo.probe/age :of ?e :is (natural8 ?age)})";
    beside(aged(var("age")), read);
    beside(aged(natural("age")), read);
    // The notation reads `(natural16 ?age)` standing alone as `natural`.
    beside_form(
        vec![aged(Term::typed_var("age", Kind::from(Type::U16)))],
        &format!("{read} (natural16 ?age)"),
    );
    assert_eq!(
        refused(aged(Term::<Any>::blank().with_kind(Kind::from(Type::U16)))),
        Unsayable::TwoTypes("age".into())
    );
}

#[dialog_common::test]
fn it_builds_a_concept_of_one_field_that_must_not_hold() {
    beside(
        !Premise::from(Query::<Named> {
            this: Term::var("this"),
            name: Term::blank(),
        }),
        "(unless (_ dialog/claim-one {:the :demo.person/name :of ?e :is (text _)}))",
    );
}

#[dialog_common::test]
fn it_builds_a_concept_of_several_facts_that_must_not_hold_together() {
    beside_form(
        vec![!Premise::from(Query::<Person> {
            this: Term::var("this"),
            name: Term::blank(),
            age: Term::blank(),
            tag: Term::blank(),
        })],
        "(unless #{(_ dialog/claim-one {:the :demo.person/age :of ?e :is (natural32 _)}) \
                   (_ dialog/claim-one {:the :demo.person/name :of ?e :is (text _)})})",
    );
}

/// One `unless` is of facts of one entity. Those of a field's own concept are of
/// another.
#[dialog_common::test]
fn it_refuses_a_concept_of_several_entities_that_must_not_hold() {
    let managed = Query::<Managed> {
        this: Term::var("this"),
        manager: Term::blank(),
    };
    assert_eq!(
        refused(!Premise::from(managed)),
        Unsayable::Together(vec![
            "demo.person/age".into(),
            "demo.person/manager".into(),
            "demo.person/name".into(),
        ])
    );
}

/// A read of a concept whose field is in the layer a slot names, left blank.
fn in_a_blank_layer() -> Premise {
    let layered = ConceptDescriptor::try_from([(
        "age",
        attribute(the!("demo.probe/age"), Cardinality::One, None).in_layer(Term::var("layer")),
    )])
    .expect("a concept");
    let mut terms = Parameters::new();
    terms.insert("this".into(), var("this"));
    Premise::Assert(Proposition::Concept(ConceptQuery {
        predicate: layered,
        terms,
    }))
}

/// It reads the facts of each layer, and none that rules conclude, so it is a
/// variable no other part names.
#[dialog_common::test]
fn it_builds_a_read_in_a_layer_nothing_names() {
    beside_form(
        vec![in_a_blank_layer()],
        "(?l dialog/claim-one {:the :demo.probe/age :of ?e :is _})",
    );
}

/// The fields a concept reads in one slot are read in one layer, also where
/// nothing binds the slot, and those of another slot in one of their own.
#[dialog_common::test]
fn it_builds_the_reads_in_one_slot_in_one_layer() {
    let read = |the, slot: &str| attribute(the, Cardinality::One, None).in_layer(Term::var(slot));
    let predicate = ConceptDescriptor::try_from([
        ("age", read(the!("demo.probe/age"), "layer")),
        ("tag", read(the!("demo.probe/tag"), "layer")),
        ("other", read(the!("demo.probe/other"), "beside")),
    ])
    .expect("a concept");
    let mut terms = Parameters::new();
    terms.insert("this".into(), var("this"));
    beside_form(
        vec![Premise::Assert(Proposition::Concept(ConceptQuery {
            predicate,
            terms,
        }))],
        "(?l dialog/claim-one {:the :demo.probe/age :of ?e :is _}) \
         (?l dialog/claim-one {:the :demo.probe/tag :of ?e :is _}) \
         (?m dialog/claim-one {:the :demo.probe/other :of ?e :is _})",
    );
}

#[dialog_common::test]
fn it_refuses_a_read_the_grammar_does_not_have() {
    assert!(matches!(
        refused(AttributeQuery::new(
            Term::from(the!("demo.probe/age")),
            Term::var("this"),
            natural("age"),
            Term::var("cause"),
            Some(Cardinality::One),
        )),
        Unsayable::Cause
    ));
    assert!(matches!(
        refused(AttributeQuery::new(
            Term::var("relation"),
            Term::var("this"),
            Term::blank(),
            Term::blank(),
            Some(Cardinality::One),
        )),
        Unsayable::VariableRelation
    ));
    // An `unless` over a concept whose field is read in the layer a slot names,
    // left blank.
    let premise = !in_a_blank_layer();
    assert!(matches!(refused(premise), Unsayable::UnboundLayer));
    assert!(matches!(refused(var("out").textual()), Unsayable::Type(_)));
    assert!(matches!(
        refused(read(
            the!("demo.probe/any"),
            "this",
            Term::typed_var(
                "any",
                Kind::from(Type::Float).union(&Kind::from(Type::String))
            ),
            Cardinality::One,
        )),
        Unsayable::Type(_)
    ));
}

#[dialog_common::test]
fn it_builds_an_inductive_rule() {
    let rule = InductiveRule::new(out(), vec![named()]).expect("a rule");
    // A write that names no layer is one of the memory layer.
    agrees(
        Definition::try_from(&rule),
        &format!(
            "(induce {{:when #{{{NAMED}}}
                      :assert #{{(:memory dialog/claim-one {{:the :demo.probe/out :of ?e :is (text ?out)}})}}}})"
        ),
    );
    let rule = InductiveRule::retracting(out(), vec![named()]).expect("a rule");
    agrees(
        Definition::try_from(&rule),
        &format!(
            "(induce {{:when #{{{NAMED}}}
                      :retract #{{(:memory dialog/claim-one {{:the :demo.probe/out :of ?e :is (text ?out)}})}}}})"
        ),
    );
}

#[dialog_common::test]
fn it_builds_an_inductive_rule_of_several_writes() {
    let channel = Term::Constant(Value::Entity("channel:".parse().unwrap()));
    let writes = Writes {
        assert: vec![
            Write::new(
                attribute(the!("demo.probe/out"), Cardinality::One, Some(Type::String)),
                var("this"),
                var("out"),
            ),
            Write::new(
                attribute(the!("demo.probe/sent"), Cardinality::Many, None).in_layer(channel),
                var("this"),
                Term::<Any>::Constant(Value::Boolean(true)),
            ),
        ],
        retract: vec![Write::new(
            attribute(
                the!("demo.probe/name"),
                Cardinality::One,
                Some(Type::String),
            ),
            var("this"),
            Term::<Any>::blank(),
        )],
    };
    let rule = InductiveRule::induce(writes, vec![named()]).expect("a rule");
    agrees(
        Definition::try_from(&rule),
        &format!(
            "(induce {{:when #{{{NAMED}}}
                      :assert #{{(:memory dialog/claim-one {{:the :demo.probe/out :of ?e :is (text ?out)}})
                                 (:channel dialog/claim-many {{:the :demo.probe/sent :of ?e :is true}})}}
                      :retract #{{(:memory dialog/claim-one {{:the :demo.probe/name :of ?e :is _}})}}}})"
        ),
    );
}

#[dialog_common::test]
fn it_builds_a_write_that_folds() {
    let tagged = read(
        the!("demo.probe/tag"),
        "this",
        text("tag"),
        Cardinality::Many,
    );
    let count = Write::new(
        attribute(
            the!("demo.probe/tags"),
            Cardinality::One,
            Some(Type::UnsignedInt),
        ),
        var("this"),
        var("tag"),
    )
    .folded(Fold::count());
    let rule = DeductiveRule::deduce(vec![count], vec![tagged.clone().into()]).expect("a rule");
    // The notation compiles a `count` as one that gives 0, which no fold does.
    agree(
        Definition::try_from(&rule),
        &[form(
            "(deduce {:when #{(_ dialog/claim-many {:the :demo.probe/tag :of ?e :is (text ?tag)})}
                      :assert #{(_ dialog/claim-one {:the :demo.probe/tags :of ?e :is (count ?tag)})}})",
        )],
    );
    let tags = Write::new(
        attribute(the!("demo.probe/tags"), Cardinality::One, None),
        var("this"),
        var("tag"),
    )
    .folded(Fold::distinct());
    let rule = DeductiveRule::deduce(vec![tags], vec![tagged.into()]).expect("a rule");
    // The notation compiles a `distinct` as a write of many, whichever is said.
    agree(
        Definition::try_from(&rule),
        &[form(
            "(deduce {:when #{(_ dialog/claim-many {:the :demo.probe/tag :of ?e :is (text ?tag)})}
                      :assert #{(_ dialog/claim-one {:the :demo.probe/tags :of ?e :is (distinct ?tag)})}})",
        )],
    );
}

/// The relation whose change fires an effect is part of it.
#[dialog_common::test]
fn it_builds_an_effect() {
    let channel = Term::Constant(Value::Entity("channel:".parse().unwrap()));
    let asked = read(
        the!("demo.probe/ask"),
        "_",
        Term::var("this"),
        Cardinality::One,
    );
    let asked = asked.with_layer(channel);
    let rule = InductiveRule::new(out(), vec![named(), asked.into()])
        .expect("a rule")
        .labeled(Label {
            trigger: Some("demo.probe/ask".into()),
        })
        .expect("a label");
    agree(
        Definition::try_from(&rule),
        &[form(&format!(
            "(induce {{:when #{{{NAMED} (:channel dialog/claim-one {{:the :demo.probe/ask :of ?c :is ?e}})}}
                      :assert #{{(:memory dialog/claim-one {{:the :demo.probe/out :of ?e :is (text ?out)}})}}
                      :on :demo.probe/ask}})"
        ))],
    );
}

/// A resolver reads by its cells, those it needs before its name and those it
/// gives after.
#[dialog_common::test]
fn it_builds_a_resolver() {
    let blank: TreeEntryQuery = serde_json::from_str("{}").expect("a resolver");
    let entry = ResolverQuery::TreeEntry(TreeEntryQuery {
        of: var("node"),
        key: var("key"),
        ..blank
    });
    let node = read(
        the!("demo.probe/node"),
        "this",
        Term::<Entity>::var("node").into(),
        Cardinality::One,
    );
    beside_form(
        vec![
            node.into(),
            Premise::Assert(Proposition::Resolver(Box::new(entry))),
        ],
        "(_ dialog/claim-one {:the :demo.probe/node :of ?e :is (entity ?node)})
         ({:of ?node} dialog/tree-entry {:key ?key})",
    );
}

#[dialog_common::test]
fn it_refuses_a_rule_the_grammar_does_not_have() {
    let layered = Write::new(
        attribute(the!("demo.probe/out"), Cardinality::One, Some(Type::String))
            .in_layer(Term::Constant(Value::Entity("channel:".parse().unwrap()))),
        var("this"),
        var("out"),
    );
    assert_eq!(
        said(DeductiveRule::deduce(vec![layered], vec![named()])),
        Err(BuildError::Write {
            the: "demo.probe/out".into(),
            why: Unsayable::ChannelConclusion,
        })
    );
    let rule = DeductiveRule::new(out(), vec![named()])
        .and_then(|rule| rule.needing(vec!["demo.probe/name".into()]));
    assert!(matches!(
        said(rule),
        Err(BuildError::Rule(Unsayable::Needs(_)))
    ));
    // No premise of it says that it needs this one.
    let rule = DeductiveRule::new(out(), vec![named()])
        .and_then(|rule| rule.needing(vec!["dialog.n.f.abc/count".into()]));
    assert_eq!(
        said(rule),
        Err(BuildError::Rule(Unsayable::Needs(
            "dialog.n.f.abc/count".into()
        )))
    );
}

/// The relation of a fold is derived by one rule, which its name is made of,
/// so a rule that reads it needs it and the form has no more to say.
#[dialog_common::test]
fn it_builds_a_rule_that_needs_the_fold_it_reads() {
    let count = read(
        "dialog.n.f.abc/count".parse().expect("a relation"),
        "this",
        natural("count"),
        Cardinality::One,
    );
    let rule = DeductiveRule::new(out(), vec![named(), count.into()]).expect("a rule");
    let needing = rule.clone().needing(vec!["dialog.n.f.abc/count".into()]);
    let form = form(&format!(
        "(deduce {{:when #{{{NAMED}
                          (_ dialog/claim-one {{:the :dialog.n.f.abc/count :of ?e
                                         :is (natural ?count)}})}}
                  :assert {OUT}}})"
    ));
    for rule in [rule, needing.expect("a rule")] {
        agree(Definition::try_from(&rule), from_ref(&form));
    }
}

/// A premise over a concept of one field, `score`, bound to `is`.
fn scored(field: ConceptFieldDescriptor, is: impl Into<Pattern>) -> Premise {
    let mut terms = Parameters::new();
    terms.insert("this".into(), var("this"));
    terms.set("score".into(), is.into());
    Premise::Assert(Proposition::Concept(ConceptQuery {
        predicate: ConceptDescriptor::try_from(vec![("score".to_string(), field)])
            .expect("a concept"),
        terms,
    }))
}

#[dialog_common::test]
fn it_builds_a_read_that_ranks_by_a_listing() {
    let score = attribute(
        the!("demo.probe/score"),
        Cardinality::Many,
        Some(Type::String),
    );
    let ranked = score.with_domain(
        ["low", "high"]
            .map(|name| Value::from(name.to_string()))
            .to_vec(),
    );
    let ranked = ConceptFieldDescriptor::required(ranked)
        .picking(Selective::Max)
        .expect("a field");
    let rule = DeductiveRule::new(out(), vec![named(), scored(ranked, var("score"))]);
    let form = form(&format!(
        "(deduce {{:when #{{{NAMED}
                          (_ dialog/claim-max {{:the :demo.probe/score :of ?e
                                         :is (text ?score) :among [\"low\" \"high\"]}})}}
                  :assert {OUT}}})"
    ));
    agree(
        Definition::try_from(&rule.expect("a rule")),
        from_ref(&form),
    );
}

/// Each member of a list, what stands after a run, and the members of a set
/// that fit.
#[dialog_common::test]
fn it_builds_every_pattern_over_the_members_of_a_collection() {
    let member = || Pattern::Term(var("member"));
    let each = Pattern::List(ListPattern::new([]).with_each(Pattern::tuple([member()])));
    let last = Pattern::List(
        ListPattern::new([])
            .with_run(var("before"))
            .with_after([member()]),
    );
    let set = Pattern::set([SetPart::run(member())]).expect("a set pattern");
    for (pattern, is) in [
        (each, "`(... [?member])"),
        (last, "`(... ?before ?member)"),
        (set, "`#{... ?member}"),
    ] {
        beside_form(
            vec![payload(pattern)],
            &format!("(_ dialog/claim-one {{:the :demo.probe/payload :of ?e :is {is}}})"),
        );
    }
}

/// `demo.probe/amount` of `?this`, declared of `kind`, is `amount`.
fn amount(kind: Type, amount: Value) -> Premise {
    let field = attribute(the!("demo.probe/amount"), Cardinality::One, Some(kind));
    scored(
        ConceptFieldDescriptor::required(field),
        Term::Constant(amount),
    )
}

/// A number is seen through the type of the relation it is read from, and
/// says so. No other constant does, and a relation of no type gives none.
#[dialog_common::test]
fn it_builds_a_number_with_the_type_of_its_relation() {
    let four = || Value::UnsignedInt(4);
    for (kind, number, text) in [
        (Type::UnsignedInt, four(), "(natural 4)"),
        (Type::SignedInt, four(), "(integer 4)"),
        (Type::SignedInt, Value::SignedInt(-4), "(integer -4)"),
        (Type::U8, four(), "(natural8 4)"),
        (Type::Float, Value::Float(4.5), "(float 4.5)"),
        (Type::String, Value::from("four".to_string()), "\"four\""),
    ] {
        beside_form(
            vec![amount(kind, number)],
            &format!("(_ dialog/claim-one {{:the :demo.probe/amount :of ?e :is {text}}})"),
        );
    }
    beside(
        read(
            the!("demo.probe/any"),
            "this",
            Term::Constant(four()),
            Cardinality::One,
        ),
        "(_ dialog/claim-one {:the :demo.probe/any :of ?e :is 4})",
    );
}

/// A number written is of the type of its relation, as a variable written is.
#[dialog_common::test]
fn it_builds_a_written_number_with_the_type_of_its_relation() {
    let write = |kind| {
        let amount = attribute(the!("demo.probe/amount"), Cardinality::One, kind);
        let write = Write::new(amount, var("this"), Term::Constant(Value::UnsignedInt(4)));
        let rule = DeductiveRule::deduce(vec![write], vec![named()]).expect("a rule");
        Definition::try_from(&rule)
    };
    let form = |is: &str| {
        form(&format!(
            "(deduce {{:when #{{{NAMED}}}
                      :assert #{{(_ dialog/claim-one {{:the :demo.probe/amount :of ?e :is {is}}})}}}})"
        ))
    };
    agree(write(Some(Type::SignedInt)), &[form("(integer 4)")]);
    agree(write(None), &[form("4")]);
}

/// The canonical value of a number built in is that of a variable of the
/// type tied to the number.
#[dialog_common::test]
fn it_names_a_number_as_the_variable_tied_to_it() {
    let field = || {
        let amount = attribute(
            the!("demo.probe/amount"),
            Cardinality::One,
            Some(Type::SignedInt),
        );
        ConceptFieldDescriptor::required(amount)
    };
    let four = || Term::Constant(Value::UnsignedInt(4));
    let canonical = |when: Vec<Premise>| {
        let definition = deduced(out(), [vec![named()], when].concat()).expect("a definition");
        definition.canonical().expect("a canonical value")
    };
    assert_eq!(
        canonical(vec![scored(field(), four())]),
        canonical(vec![
            scored(field(), var("amount")),
            Pattern::from(var("amount")).is(four()),
        ])
    );
}

/// A constant its relation's type does not have is refused in a read, under
/// `unless` and in a write, by an error that names both. A deduction that
/// concludes a number its relation does not hold is refused as it compiles,
/// since no read of that relation could be made of it.
#[dialog_common::test]
fn it_refuses_a_constant_its_relation_does_not_have() {
    let four = || Value::from("four".to_string());
    for (kind, constant, shown, word) in [
        (Type::UnsignedInt, Value::SignedInt(-4), "-4", "natural"),
        (Type::SignedInt, Value::Float(4.5), "4.5", "integer"),
        (Type::U8, Value::UnsignedInt(300), "300", "natural8"),
        (Type::UnsignedInt, four(), "\"four\"", "natural"),
        (Type::String, Value::UnsignedInt(4), "4", "text"),
        (Type::Entity, four(), "\"four\"", "entity"),
    ] {
        let wants = Unsayable::NotOfType(shown.into(), word.into());
        assert_eq!(
            wants.to_string(),
            format!("{shown} is not of the type {word}")
        );
        let read = amount(kind, constant.clone());
        let Premise::Assert(held) = read.clone() else {
            panic!("a premise that must hold");
        };
        assert_eq!(refused(held.not()), wants);
        assert_eq!(refused(read), wants);
        let field = attribute(the!("demo.probe/amount"), Cardinality::One, Some(kind));
        let write = Write::new(field, var("this"), Term::Constant(constant.clone()));
        let deduced = DeductiveRule::deduce(vec![write.clone()], vec![named()]);
        let built = if constant.data_type().is_number() && kind.is_number() {
            assert!(
                matches!(
                    &deduced,
                    Err(TypeError::TypeInference { reason })
                        if reason.contains(&format!("which holds no {shown}"))
                ),
                "{shown} for a {word}: {deduced:?}"
            );
            let writes = Writes {
                assert: vec![write],
                retract: Vec::new(),
            };
            match InductiveRule::induce(writes, vec![named()]) {
                Err(TypeError::NoDefinition { why, .. }) => Err(*why),
                other => panic!("no definition says it: {other:?}"),
            }
        } else {
            said(deduced)
        };
        match built {
            Err(BuildError::Write { why, .. }) => assert_eq!(why, wants),
            other => panic!("a refusal: {other:?}"),
        }
    }
}

/// A type said of a constant says nothing where the constant is of it, and is
/// refused where it is not. Under `unless` it is refused either way.
#[dialog_common::test]
fn it_builds_a_type_said_of_a_constant() {
    let said = |kind: Type| {
        Constraint::from(TypeOf::new(
            Term::Constant(Value::UnsignedInt(4)),
            Kind::from(kind),
        ))
    };
    for kind in [Type::UnsignedInt, Type::SignedInt, Type::Float] {
        beside_form(vec![said(kind).into()], "");
    }
    assert!(matches!(
        refused(said(Type::String)),
        Unsayable::NotOfType(constant, _) if constant == "4"
    ));
    let Premise::Assert(four) = Premise::from(said(Type::UnsignedInt)) else {
        panic!("a premise that must hold");
    };
    assert_eq!(refused(four.not()), Unsayable::Always);
}
