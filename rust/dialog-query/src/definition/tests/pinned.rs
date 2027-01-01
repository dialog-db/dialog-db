//! The name each construct of the grammar gives a rule that holds it.
//!
//! A definition is stored under its name, so a construct whose name moves is a
//! rule every replica holds twice. The sums over random rules say that some
//! name moved, and this says which construct moved it.

use super::{concluding, holding, reading, value};
use crate::definition::Definition;
use dialog_corpus::Value;

/// Where a construct stands in the rule named.
enum At {
    /// It is the premises.
    Premise,
    /// It is what the one premise reads.
    Read,
    /// It is what the rule concludes, of no premise.
    Concluded,
    /// It is the rule.
    Whole,
}

/// The rule of `text` standing at `at`.
fn rule(at: &At, text: &str) -> Value {
    match at {
        At::Premise => holding(text),
        At::Read => reading(text),
        At::Concluded => concluding(text),
        At::Whole => value(text),
    }
}

const NAMES: &[(At, &str, &str)] = &[
    (
        At::Read,
        "(natural ?1)",
        "9acc48f73d0855c12348fac35d65bc3fbae62cdcaa90579a36c4a63c97cdf6d9",
    ),
    (
        At::Read,
        "(natural8 ?1)",
        "acc7e40ac9230e0114c916a067774387fe021d3faebea54b2bbd40b9b72c38e0",
    ),
    (
        At::Read,
        "(natural16 ?1)",
        "d2f855425c5ca071909d20f71651be1fa8cf8a9a88fe5c70f549639cb0b715f7",
    ),
    (
        At::Read,
        "(natural32 ?1)",
        "31654e6c6f10f42e841d209a4de416594139af7c3082f2d6e681270b4e6b86c1",
    ),
    (
        At::Read,
        "(natural64 ?1)",
        "18f7b92ced2e4701429ff9c626807588d81440b26f9a8f48402243584b167d80",
    ),
    (
        At::Read,
        "(natural128 ?1)",
        "74aecf2a1720ca6698115a09d2dfff0d904e9254b716a42f48346ae14817c3a4",
    ),
    (
        At::Read,
        "(integer ?1)",
        "b851ea7ef2ea3f320a386e2521b2f36e52e1bce867c4ddf9183bb35bb7b3dca3",
    ),
    (
        At::Read,
        "(integer8 ?1)",
        "209643fe521428df896050984927fd25691f5e5edbc9e8f78e2c711d2273995e",
    ),
    (
        At::Read,
        "(integer16 ?1)",
        "efbb448c6d985d42f5b9928efb9223f266e41f31e96bbbd5be038e41ae4e8af5",
    ),
    (
        At::Read,
        "(integer32 ?1)",
        "1d6301028868f95b262c8fa230da01185231492477d233a632f2f8d7cc4e604d",
    ),
    (
        At::Read,
        "(integer64 ?1)",
        "02ee9d70d6ad7fcf5e7cdd5c1c9bde34f794403f9998c1347570be63ca739f12",
    ),
    (
        At::Read,
        "(integer128 ?1)",
        "71bd78393aca10bb4b2a605c0cf5a9af605363da01e671d774bbbbb23f9bc6f1",
    ),
    (
        At::Read,
        "(float ?1)",
        "d9a148d7b8e0d6e86a898f7ac87ea3c003c2dcaf4dbcc6d600e3bf78d917c76a",
    ),
    (
        At::Read,
        "(decimal ?1)",
        "f9e540de425cde5ccbeff7c82319de2d654b59dadd1d830232aee4254adedd66",
    ),
    (
        At::Read,
        "(decimal0 ?1)",
        "0401fd9b87c848ec870f6803225edb3755cabcc134883e046f019e4446bc2b63",
    ),
    (
        At::Read,
        "(decimal2 ?1)",
        "68e222ca0f715234c4239da308fb54786b9a3b903ce424bb2000f0f98061c17a",
    ),
    (
        At::Read,
        "(decimal28 ?1)",
        "07dee3d611e7faf935d73603f12faa376572611446632140523679075571e877",
    ),
    (
        At::Read,
        "(number ?1)",
        "6169bfbf2889ec67d775456fa7559d806a554c99383a4c11501be5e85ef3ddf8",
    ),
    (
        At::Read,
        "(bytes ?1)",
        "a49daf205f7488ef72cc755b41af75085276d7dfcaf7f96b995f11258092fae4",
    ),
    (
        At::Read,
        "(entity ?1)",
        "e7225e4f9753b1223978c2bdc0ea87fd8d41221cf8af080ddf5c0f5d07df5b4f",
    ),
    (
        At::Read,
        "(boolean ?1)",
        "8c90a439b062ca99fba0b0196a1e9c56ffc98f690d67bee2360db2cca17bc850",
    ),
    (
        At::Read,
        "(text ?1)",
        "c8ab08d4089af8411296b78c626123b9e1c98711c8d37208d4a3a2e06d7a0786",
    ),
    (
        At::Read,
        "(symbol ?1)",
        "e2a753bda6bdd0ec6c9e5ca224b694a996ca4a25c854985ce68812770db1f772",
    ),
    (
        At::Read,
        "(record ?1)",
        "b7d01fef97cf7d5f5aa5c18acb5d3ef272cdd478409cc4cdc6106a15cb696524",
    ),
    (
        At::Read,
        "([:done :todo] ?1)",
        "0fb79ddf183ba46456b42ab2d2bd0858788522857489d5e6b6f6432752238cf2",
    ),
    (
        At::Read,
        "(decimal2 4)",
        "97af0169eef7fd8b167e46eef4d7ba37e4a8f3a642916d65f6faa781226ed03c",
    ),
    (
        At::Read,
        "(natural8 4)",
        "1b4663d8b768c45ce640f08f516dab994ac8ae7a6a48bd4656484cd5dd5f7a4b",
    ),
    (
        At::Read,
        "(float 4)",
        "ab45f399553d0d01633ac82e6d0b68d1f0f7a3f8e8fb425c207d6335490f2bdc",
    ),
    (
        At::Read,
        "(option (text ?1))",
        "9dbf8fa4c98334d467cace0d03410dfc95c37437394617bfd677f60997df1bd5",
    ),
    (
        At::Read,
        "{:a ?1 ... _}",
        "847246a369a6550211df71f386f60a7cc1b9ec16f7cf0021032d38daec86ce69",
    ),
    (
        At::Read,
        "{:a ?1 ... ?2}",
        "847246a369a6550211df71f386f60a7cc1b9ec16f7cf0021032d38daec86ce69",
    ),
    (
        At::Read,
        "[?1 ... ?2]",
        "d3ece90bd99c457c30bc637194a4d4a51dc834991007a86ed3bd0b152624165a",
    ),
    (
        At::Read,
        "[1 ... _ ?1]",
        "a7b3a4215c0dbb92980e09d2b2d5c527cccde00e9180e9e3771a052dede9a476",
    ),
    (
        At::Read,
        "`(app/go ?1)",
        "d082dd03adfda2208e81b67505fe4245b178babbf9c12a39680f7d07e20a4157",
    ),
    (
        At::Read,
        "`(1 ... ?1)",
        "edd98647179eabc782bb6604921a8139bc6c2f16444683045adad668ba4cb998",
    ),
    (
        At::Read,
        "`(1 (... ?1) ... _)",
        "0a8448019b4205e4e217ae8887b48227cd1ea72ba2bf57aa09dc4901111154e2",
    ),
    (
        At::Read,
        "`#{1 ?1}",
        "897704b2fb0c6c596c654968508799b962236b186564669a399b10472bf0f27c",
    ),
    (
        At::Read,
        "`#{(a ?1) (... ?2)}",
        "bed9ef13746da962a15dccd4f387125a7e95b5a19277f32e288524968034480a",
    ),
    (
        At::Read,
        "`(a {?1 ?2})",
        "5485a4a078f0e852d8d43d54de164b459d7b8e499dd2b25381c1443620ef1503",
    ),
    (
        At::Read,
        "`(a {:b 1 ... {?1 ?2}})",
        "30dd1432c164954bd4fd0f0897ea1c62fff25f0379609500ad5e5bbe654da42d",
    ),
    (
        At::Read,
        "'[1 2]",
        "f0ea9c07c301d48c42751123981e5c85ab148efa785fb7d3563187d1dd93f5ac",
    ),
    (
        At::Read,
        "'#{1 2}",
        "72606e6f2ba7fb7639a0c986d82761a95779e24bf721c8c52c8edece130edaf4",
    ),
    (
        At::Read,
        "'(1 2)",
        "4fad8581b0dd025e5331ffa6410f8e610bf43d6228eb6dba0abc5dfb162016ba",
    ),
    (
        At::Premise,
        "(_ dialog/claim-many {:the :a/b :of ?0 :is ?1})",
        "ea91c3dad6ed1ad5f9ff17d068b61ba95bcea780d5cdc5cfcdeb6a9a5305ecda",
    ),
    (
        At::Premise,
        "(_ dialog/claim-max {:the :a/b :of ?0 :is ?1})",
        "8bd47a35696ed195a28cc0d4cf865dda7ba84041376e6b531ad565e1a1731209",
    ),
    (
        At::Premise,
        "(_ dialog/claim-min {:the :a/b :of ?0 :is ?1})",
        "67458e2a08ebb9c5af3eaf76f7484e1252725f87a69cc3b4197eca9d377ab23a",
    ),
    (
        At::Premise,
        "(_ dialog/claim-max {:the :a/b :of ?0 :is ?1 :among [\"low\" \"high\"]})",
        "a4259d2448c0b18f9e30a45ed2b14ee65053c058c38f5cf3ead84937b0236d4b",
    ),
    (
        At::Premise,
        "(_ dialog/claim-min {:the :a/b :of ?0 :is ?1 :among [\"low\" \"high\"]})",
        "6a2eee81ed53add724f82d427ce56d3a36507c9f48d88c7b61a0c31dbddca107",
    ),
    (
        At::Premise,
        "(?1 dialog/claim-one {:the :a/b :of ?0 :is ?2})",
        "62a80ff58cc3d7826f4104b7a9139000da478375ea72d05d92180e7ab8af6d6f",
    ),
    (
        At::Premise,
        "(session:draft dialog/claim-one {:the :a/b :of ?0 :is ?1})",
        "ae6cb5a873cd4bb68d65c2082278e5c033754a6b67a8aa5724632b1a6cffd5ca",
    ),
    (
        At::Premise,
        "(_ dialog/claim-one {:the :a/b :of ?0 :is ?1 :deduced true})",
        "9040313debf19c5a904e1d9dccbb5812835de3fb9c59bdd187465f2a73cf85eb",
    ),
    (
        At::Premise,
        "(_ dialog/claim-one {:the :a/b :of ?0 :is ?1 :deduced ?2})",
        "7725ba14a4c96d7e704b8013e13e4fe5ff0d931a9ab919745e267780086c6f39",
    ),
    (
        At::Premise,
        "(_ dialog/claim-one {:the {:domain :a.list :name ?1} :of ?0 :is ?2})",
        "6ba6f2faeb046db6c657b17b6a8e01dbf380d2aed2b2dcac489ac515caefd47d",
    ),
    (
        At::Premise,
        "(_ dialog/claim-one {:the {:domain :a.list :name ?1 :by :position} :of ?0 :is ?2})",
        "d8bffe5ba9cd3a909073c33f29ea27b6245c1520fb70a5fe819144937674a1b8",
    ),
    (
        At::Premise,
        "(_ dialog/claim-many {:the :a/b :of ?0 :is (count ?1)})",
        "78de9003223af727b82d77448fb8dc4a9f438e0a0203049b80185fbf23fae3f3",
    ),
    (
        At::Premise,
        "(_ dialog/claim-many {:the :a/b :of ?0 :is (distinct ?1)})",
        "8459742896a7ab523f081c51f3775787c41e56b15b057c1abeefec213da311aa",
    ),
    (
        At::Premise,
        "(_ dialog/claim-one {:the :a/b :of ?0 :is ?1}) (unless (_ dialog/claim-one {:the :x/y :of ?0 :is _}))",
        "ce3108d9cd2d59bd19ab28bea6e89de5ce29f9764a12aec5e13ea693be042470",
    ),
    (
        At::Premise,
        "(_ dialog/claim-one {:the :a/b :of ?0 :is ?1}) (unless #{(_ dialog/claim-one {:the :x/y :of ?0 :is _}) (_ dialog/claim-one {:the :x/z :of ?0 :is _})})",
        "6c5bd1880d2177eb80ebfec5e0ecb1a294850584dbd93978518227dc9674b041",
    ),
    (
        At::Premise,
        "(_ dialog/claim-one {:the :a/b :of ?0 :is ?1}) (?1 dialog/= 3)",
        "1627bfbf13b12ed0d832a91b0e4478c27c55aac920a91a1bc7f57c5982ae6d42",
    ),
    (
        At::Premise,
        "(_ dialog/claim-one {:the :a/b :of ?0 :is ?1}) (?1 dialog/< 3)",
        "c4bacac5278616fcb56072ed8dc370d09fc17c8a8308280870d54a1fe822d00a",
    ),
    (
        At::Premise,
        "(_ dialog/claim-one {:the :a/b :of ?0 :is ?1}) (?1 dialog/<= 3)",
        "ee3d9a92f1b59e80f75f823dc3c08d80c613a5cb969907822b9d6cb48c92e407",
    ),
    (
        At::Premise,
        "(_ dialog/claim-one {:the :a/b :of ?0 :is ?1}) (?1 dialog/> 3)",
        "0b1639c4d0de89f870d9015e93bfd7b1c21c1060d2e7934f23d05083d3dd060c",
    ),
    (
        At::Premise,
        "(_ dialog/claim-one {:the :a/b :of ?0 :is ?1}) (?1 dialog/>= 3)",
        "5c7c74f3b5a75002de0d761f899391e138595bff23530ae78b4cdaac92505f56",
    ),
    (
        At::Premise,
        "(_ dialog/claim-one {:the :a/b :of ?0 :is ?1}) (?1 dialog/starts-with \"a\")",
        "fe4ae6e87c45f7c138c728da4232b612f0804781e699a4aa450d03a609c659ef",
    ),
    (
        At::Premise,
        "(_ dialog/claim-one {:the :a/b :of ?0 :is ?1}) ({:source ?1 :fallback :none} dialog/coalesce ?2)",
        "6a8f1debc694ac26fec5d18cdf504308d67a50675777ca9068c64ca01e0f31ff",
    ),
    (
        At::Premise,
        "(_ dialog/claim-one {:the :a/b :of ?0 :is ?1}) ({:of ?1 :with 1} dialog/math-sum ?2)",
        "acbc17424d1809c2622473dc918251c677ba178601fe1ebed3a0bb18b4057f11",
    ),
    (
        At::Premise,
        "(_ dialog/claim-one {:the :a/b :of ?0 :is ?1}) (text ?1)",
        "84b0e491b07c78ee78eefe7b09243b111f2b3314cd0402f9e464b9db42bfefa5",
    ),
    (
        At::Premise,
        "(_ dialog/claim-one {:the :a/b :of ?0 :is ?1}) ([:done :todo] ?1)",
        "693b4d7a7f217b0cf29fdb47b5d3cadf2b6743dc27601cfba413b40555711883",
    ),
    (
        At::Concluded,
        "(count ?1)",
        "15f3d5784a045cd59000a9ee9b3d86e08b0eeebfec07ef4b6906a28d5e33af3b",
    ),
    (
        At::Concluded,
        "(distinct ?1)",
        "6c3ffb393fb94d2b65422f3ce0a291c9663e2be6447568121fcd1c41b43dea28",
    ),
    (
        At::Concluded,
        "(list ?1 by ?2)",
        "f4e75307e76deb2f06fe16e4fa6122df7d982c9faeb1e40dfa5fd1eece1527d3",
    ),
    (
        At::Concluded,
        "(max ?1)",
        "18cd197869d3d79721ab7e8641b8fae599b6eb1a43901dc6c38b7927fc77bc0a",
    ),
    (
        At::Concluded,
        "(min ?1)",
        "1df7a6fe7a025091f61f6db6c3a1cb8308d06fd938b1ca1530c8b317f8ea1529",
    ),
    (
        At::Concluded,
        "(max ?1 by ?2)",
        "e1d36b1fc4201df2fc569ab156c3b0e08ed2aa9b9d753c45b9f91348bb625fdf",
    ),
    (
        At::Concluded,
        "(min ?1 by ?2)",
        "50b0a36580bb0cd576d001f61a1ce12f228bb4bfb910710ae8dfc5287f8b212c",
    ),
    (
        At::Concluded,
        "(max ?1 as (natural8 _))",
        "5a788f3930fa0e30cc8030539c5770e803b10cd713b7903861983a0f4a646bd9",
    ),
    (
        At::Concluded,
        "(max ?1 by ?2 as ([:done :todo] _))",
        "c7853e7811844f779b95d9cd0eab322537d83a0005add6a127e509016ee6fc70",
    ),
    (
        At::Concluded,
        "{:a ?1}",
        "6838f2f2fd84a58e51ebe43a9d6d8438a58ef75263a25b92c218fc4b6f8c739f",
    ),
    (
        At::Concluded,
        "(option ?1)",
        "e52bda2fab7ca9eca600041d1912ff3ba303cacbdb3db90d19a66236b05e5e9a",
    ),
    (
        At::Concluded,
        "`(app/say ?1)",
        "4566de52de045a710d98592f3b8e8b10bb409bb30b4287a2556b13b9a5d3eaf1",
    ),
    (
        At::Whole,
        "(deduce {:when #{(_ dialog/claim-one {:the :a/b :of ?0 :is ?1})} :assert #{(session:draft dialog/claim-many {:the :c/d :of ?0 :is ?1})}})",
        "b1773aa12cda535eab94343ae6ff5d5ee053e96a436f266862da7874e23314ef",
    ),
    (
        At::Whole,
        "(deduce {:when #{(_ dialog/claim-one {:the :a/b :of ?0 :is ?1})} :assert #{(_ dialog/claim-one {:the {:domain :c.d :name ?1} :of ?0 :is true})}})",
        "2312e04aff960a6e9ef5e3889cbbc16bcde8d82e69cd35c946a5379e34693ae9",
    ),
    (
        At::Whole,
        "(deduce {:when #{(_ dialog/claim-one {:the :a/b :of ?0 :is ?1})} :assert #{(_ dialog/claim-one {:the :c/d :of ?0 :is `(a :app/say ?1)})} :names {:app/say #{{:the demo.app/say :many false :type text}}}})",
        "64acd092fbad77d83c415afb7f63215e0c8115e38bd305272bb85786a30fadd7",
    ),
    (
        At::Whole,
        "(induce {:when #{(_ dialog/claim-one {:the :a/b :of ?0 :is ?1})} :assert #{(:memory dialog/claim-one {:the :c/d :of ?0 :is ?1})} :retract #{(:memory dialog/claim-many {:the :c/e :of ?0 :is _})} :on :a/b})",
        "b4c89d5515d434d345dda4e75767b856adfdd4ea53acb53e98df54ae2e36d525",
    ),
    (
        At::Whole,
        "(induce {:when #{(_ dialog/claim-one {:the :a/b :of ?0 :is ?1})} :assert #{(:memory dialog/claim-one {:the :c/d :of ?0 :is ?1 :among [\"low\" \"high\"]})}})",
        "ae48be38466a4e622bbe79d66486366374114bf4f3e07a9e9ec5b81a9a034593",
    ),
];

/// A name here is of what replicas store. One that moves takes a migration
/// with it, and an entry of the changelog.
#[dialog_common::test]
fn it_names_a_rule_of_each_construct_as_it_did() {
    let moved: Vec<_> = (NAMES.iter())
        .filter_map(|(at, text, name)| {
            let named = Definition::read(&rule(at, text))
                .map_err(|error| error.to_string())
                .and_then(|read| read.canonical().map_err(|error| error.to_string()))
                .map_or_else(|error| error, |value| value.reference().to_string());
            (named != *name).then(|| format!("{text}\t{named}"))
        })
        .collect();
    assert!(moved.is_empty(), "these moved:\n{}", moved.join("\n"));
}
