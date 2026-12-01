use dialog_capability::identity::{Entity, Uri};
use std::hint::black_box;
use std::str::FromStr;
#[unsafe(no_mangle)]
#[inline(never)]
pub extern "C" fn er_parse(s: &str, n: usize) -> usize {
    let mut kept = 0;
    for _ in 0..n { kept += Entity::from_str(black_box(s)).map(|e| e.as_str().len()).unwrap_or(0); }
    kept
}
#[unsafe(no_mangle)]
#[inline(never)]
pub extern "C" fn er_stored(s: &str, n: usize) -> usize {
    let mut kept = 0;
    for _ in 0..n { kept += Entity::from_stored(black_box(s)).map(|e| e.as_str().len()).unwrap_or(0); }
    kept
}
#[unsafe(no_mangle)]
#[inline(never)]
pub extern "C" fn er_check(s: &str, n: usize) -> usize {
    let mut kept = 0;
    for _ in 0..n { kept += Uri::check_stored(black_box(s)).map(|c| c.as_str().len()).unwrap_or(0); }
    kept
}
fn main() {
    let shape = std::env::args().nth(1).expect("a shape");
    let s = match shape.as_str() {
        "id" => "id:stuff-1234".to_string(),
        "didkey" => Entity::new().unwrap().as_str().to_string(),
        "revision" => "revision:5HueCGU8rMjxEXxiPuD5BDku4MkFqeZyd4dZ1jvhTVqvbTLvyTJ".to_string(),
        "https" => "https://example.com/people/alice".to_string(),
        "didweb" => "did:web:example.com:people:alice".to_string(),
        "urnuuid" => "urn:uuid:f81d4fae-7dec-11d0-a765-00a0c91e6bf6".to_string(),
        other => panic!("{other}"),
    };
    let which = std::env::args().nth(2).expect("parse|stored|check");
    let n = 1000;
    let kept = match which.as_str() { "parse" => er_parse(&s, n), "stored" => er_stored(&s, n), _ => er_check(&s, n) };
    println!("{shape} {} bytes {which} kept {kept}", s.len());
}
