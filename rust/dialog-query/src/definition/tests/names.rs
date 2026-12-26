use super::*;

/// What stands between two shapes and picks a value is named in full: short,
/// or as the engine spells it, it is refused as another spelling, and a name
/// under `dialog/` that no release has yet is read and written back (#1871).
#[dialog_common::test]
fn it_takes_a_name_of_dialogs_in_full_alone() {
    let premise = |premise: &str| Definition::read(&holding(premise));
    for name in [
        "math-sum",
        "math/sum",
        "=",
        "starts-with",
        "coalesce",
        "position",
        "math-new",
    ] {
        let refused = premise(&format!("({{:of ?0 :with 1}} {name} ?1)"));
        assert!(
            matches!(&refused, Err(ReadError::Spelling { .. })),
            "{name}: {refused:?}"
        );
    }
    for pick in ["claim/one", "claim-one", "claim-max"] {
        let refused = premise(&format!("(_ {pick} {{:the :a/b :of ?0 :is ?1}})"));
        assert!(
            matches!(&refused, Err(ReadError::Spelling { .. })),
            "{pick}: {refused:?}"
        );
    }
    for name in ["app/slug", "dialog/a/b", "?2", "_"] {
        let refused = premise(&format!("(?0 {name} ?1)"));
        let expected = matches!(
            &refused,
            Err(ReadError::Expected {
                expected: Part::Premise,
                ..
            })
        );
        assert!(expected, "{name}: {refused:?}");
    }
    for name in ["dialog/math-sum", "dialog/=", "dialog/math-new"] {
        let form = holding(&format!("(?0 {name} ?1)"));
        let read = Definition::read(&form).expect("a definition");
        assert_eq!(read.write(), Ok(form), "{name}");
    }
}
