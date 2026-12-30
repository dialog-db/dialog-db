//! Spaces an application wrote with one release before this one and went on
//! with in the next, 0.5.0: each holds what two releases stored, and is
//! migrated as one 0.5.0 alone wrote. The application is tonk, whose releases
//! name the stores.

use super::*;

const ALPHA: &str = "Alpha 4 red";
const BETA: &str = "Beta 12.5 blue";
const GAMMA: &str = "Gamma 40 blue";
const DELTA: &str = "Delta 77 green";

/// A store, and where Alpha stood as 0.5.0 left it. A person had set it to
/// "done" over the "open" a rule begins it at. The upgrade in 0.5.0 of what
/// the release before stored had put it back in the first already.
const STORES: [(&str, &[u8], &str); 2] = [
    (
        "0.6.17, then 0.9.5",
        include_bytes!("../transaction/fixtures/tonk-v0.6.17-v0.9.5.json.zst"),
        "open",
    ),
    (
        "0.7.0, then 0.9.5",
        include_bytes!("../transaction/fixtures/tonk-v0.7.0-v0.9.5.json.zst"),
        "done",
    ),
];

/// A space tonk v0.6.17 wrote and nothing opened since.
const OLDER: &[u8] = include_bytes!("../transaction/fixtures/tonk-v0.6.17.json.zst");

/// The rows of the concept of `fields`, each its values by their titles.
async fn rows(
    store: &Store,
    branch: &Branch,
    fields: &[(&str, &str, &str)],
) -> Result<Vec<(Entity, String)>> {
    let mut with = serde_json::Map::new();
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    for (name, the, of) in fields {
        let held = if *name == "label" { "many" } else { "one" };
        let field = json!({ "the": the, "as": of, "cardinality": held });
        with.insert(name.to_string(), field);
        terms.insert(name.to_string(), Term::var(*name));
    }
    let predicate = serde_json::from_value(json!({ "with": with }))?;
    let found = branch.select(ConceptQuery { predicate, terms });
    let found = found.perform(&store.session).try_vec().await?;
    found
        .iter()
        .map(|row| {
            let said = fields.iter().map(|(name, _, of)| match *of {
                "float:" => Ok(row.get::<f64>(name)?.to_string()),
                _ => Ok(row.get::<String>(name)?),
            });
            let said = said.collect::<Result<Vec<_>>>()?.join(" ");
            Ok((row.get::<Entity>("this")?, said))
        })
        .collect()
}

/// Asserts the items of `branch`, each as `title size label` with its state.
async fn items(store: &Store, branch: &Branch, are: &[(&str, &str)], when: &str) -> Result<()> {
    let title = ("title", "my.item/title", "text:");
    let size = ("size", "my.item/size", "float:");
    let label = ("label", "my.item/label", "text:");
    let names: BTreeMap<_, _> = rows(store, branch, &[title]).await?.into_iter().collect();
    assert_eq!(names.len(), are.len(), "{when}: titled {names:?}");
    let named = |found: Vec<(Entity, String)>| {
        let mut found: Vec<_> = found
            .into_iter()
            .map(|(of, said)| (names.get(&of).cloned().unwrap_or_default(), said))
            .collect();
        found.sort();
        found
    };
    let mut items = Vec::new();
    let mut big = Vec::new();
    let mut states = Vec::new();
    for (item, state) in are {
        let parts: Vec<&str> = item.split(' ').collect();
        items.push((parts[0].to_string(), item.to_string()));
        states.push((parts[0].to_string(), state.to_string()));
        if parts[1].parse::<f64>()? > 10.0 {
            big.push((parts[0].to_string(), parts[1].to_string()));
        }
    }
    for expected in [&mut items, &mut big, &mut states] {
        expected.sort();
    }
    let found = rows(store, branch, &[title, size, label]).await?;
    assert_eq!(named(found), items, "{when}: items");
    let found = rows(store, branch, &[("size-of", "my.big/size", "float:")]).await?;
    assert_eq!(named(found), big, "{when}: derived");
    let found = rows(store, branch, &[("state", "my.item/state", "text:")]).await?;
    assert_eq!(named(found), states, "{when}: states");
    Ok(())
}

/// The rows are those 0.5.0 answered: what was stored, what a rule derives,
/// and a person's edit where a rule wrote before. The rules both releases
/// stored run for what is written then.
#[dialog_common::test]
async fn it_migrates_a_space_two_releases_wrote_in_turn() -> Result<()> {
    for (name, packed, alpha) in STORES {
        let store = Store::open(packed).await?;
        let main = store.branch("main").await?;
        let left = [
            (ALPHA, alpha),
            (BETA, "open"),
            (GAMMA, "open"),
            (DELTA, "open"),
        ];
        assert!(main.needs_migration(&store.session).await?, "{name}");
        let migrated = main.migrate().perform(&store.session).await?;
        assert!(migrated.set_aside.is_empty(), "{name}: {migrated:?}");
        main.refresh(&store.session).await?;
        assert!(!main.needs_migration(&store.session).await?, "{name}");
        items(&store, &main, &left, name).await?;

        let mut changes = Changes::new();
        for (the, is) in [
            ("my.item/title", text("Epsilon")),
            ("my.item/size", Value::Float(11.0)),
            ("my.item/label", text("red")),
        ] {
            changes.associate(the.parse()?, "id:epsilon".parse()?, is, Cardinality::One);
        }
        let written = main.transaction().assert(changes).commit().publish();
        written.perform(&store.session).await?;
        let again = store.branch("main").await?;
        assert!(!again.needs_migration(&store.session).await?, "{name}");
        let mut all = left.to_vec();
        all.push(("Epsilon 11 red", "open"));
        items(&store, &again, &all, &format!("{name}, saved")).await?;
    }
    Ok(())
}

/// A space no release since tonk v0.6.17 opened, whose rules are in a format
/// 0.5.0 wrote no more. It answers what 0.5.0 made of it, whose first read
/// installed them anew, and they run for what is written then.
#[dialog_common::test]
async fn it_migrates_a_space_0_5_0_never_opened() -> Result<()> {
    let store = Store::open(OLDER).await?;
    let main = store.branch("main").await?;
    assert!(main.needs_migration(&store.session).await?);
    let migrated = main.migrate().perform(&store.session).await?;
    let rules = &migrated.rules;
    assert_eq!(rules.reinstalled.len(), 27, "{rules:?}");
    assert!(rules.unmapped.is_empty(), "{rules:?}");
    assert!(migrated.set_aside.is_empty(), "{:?}", migrated.set_aside);
    main.refresh(&store.session).await?;
    assert!(!main.needs_migration(&store.session).await?);

    let title = ("title", "my.item/title", "text:");
    let size = ("size", "my.item/size", "float:");
    let label = ("label", "my.item/label", "text:");
    let big = ("size-of", "my.big/size", "float:");
    let loud = ("title", "my.loud/title", "text:");
    let read = async |fields: &[(&str, &str, &str)]| {
        let found = rows(&store, &main, fields).await?.into_iter();
        let mut found: Vec<_> = found.map(|(_, said)| said).collect();
        found.sort();
        Ok::<_, anyhow::Error>(found)
    };
    assert_eq!(read(&[title]).await?, ["Alpha", "Beta", "Gamma"]);
    let items = ["Alpha 4 red", "Beta 12.5 blue", "Gamma 40 blue"];
    assert_eq!(read(&[title, size, label]).await?, items);
    assert_eq!(read(&[big]).await?, ["12.5", "40"]);
    assert_eq!(read(&[loud]).await?, ["Alpha"]);

    let mut changes = Changes::new();
    for (the, is) in [
        ("my.item/title", text("Epsilon")),
        ("my.item/size", Value::Float(11.0)),
        ("my.item/label", text("red")),
    ] {
        changes.associate(the.parse()?, "id:epsilon".parse()?, is, Cardinality::One);
    }
    let written = main.transaction().assert(changes).commit().publish();
    written.perform(&store.session).await?;
    main.refresh(&store.session).await?;
    assert_eq!(read(&[big]).await?, ["11", "12.5", "40"]);
    assert_eq!(read(&[loud]).await?, ["Alpha"]);

    // The rule of a command a person wrote then runs too.
    let beta = rows(&store, &main, &[title]).await?;
    let beta = beta.into_iter().find(|(_, title)| title == "Beta");
    let (beta, _) = beta.expect("it is there");
    let mut rename = Changes::new();
    let command: Entity = "id:rename".parse()?;
    let of = Value::Entity(beta);
    for (the, is) in [("my.rename/item", of), ("my.rename/name", text("Renamed"))] {
        rename.associate(the.parse()?, command.clone(), is, Cardinality::One);
    }
    let sent = main.transaction().dispatch(rename).commit().publish();
    sent.perform(&store.session).await?;
    main.refresh(&store.session).await?;
    let titles = ["Alpha", "Epsilon", "Gamma", "Renamed"];
    assert_eq!(read(&[title]).await?, titles);
    Ok(())
}
