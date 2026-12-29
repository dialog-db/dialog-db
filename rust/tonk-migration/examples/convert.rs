//! `convert < space.json`: what a space says, as JSON, and what becomes of
//! each thing in it.

use std::io::{Read, stdin};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut text = String::new();
    stdin().read_to_string(&mut text)?;
    let space = serde_json::from_str(&text)?;
    println!(
        "{}",
        serde_json::to_string_pretty(&tonk_migration::convert(&space))?
    );
    Ok(())
}
