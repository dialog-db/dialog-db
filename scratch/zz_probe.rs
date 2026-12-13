use dialog_notation::{Analyzer, Step, check};

#[test]
fn probe() {
    for text in [
        include_str!("fixtures/grocery.clj").to_string(),
        format!(
            "{}\n{}",
            include_str!("fixtures/haiku-todo.clj"),
            include_str!("fixtures/haiku-list.clj")
        ),
        format!(
            "{}\n{}",
            include_str!("fixtures/chat.clj"),
            include_str!("fixtures/chat-list.clj")
        ),
        include_str!("fixtures/layered-todo.clj").to_string(),
    ] {
        let mut analyzer = Analyzer::new().unwrap().with_policies(dialog_html::policies());
        let checked = check(&mut analyzer, &text); for r in checked.refusals() { println!("REFUSED {}", r.message); }
        for step in checked.steps() {
            if let Step::Shaped(shaped) = step {
                println!("== {}", shaped.name);
                for (at, part) in shaped.parts.iter().enumerate() {
                    println!("  part {at} order {:?} identity {:?} holes {:?}", part.order, part.identity, part.holes);
                    for premise in &part.premises {
                        println!("     {premise}");
                    }
                }
            }
        }
    }
}
