use dialog_notation::*;
struct Rng(u64);
impl Rng { fn next(&mut self, n: usize) -> usize { self.0 ^= self.0 << 13; self.0 ^= self.0 >> 7; self.0 ^= self.0 << 17; (self.0 % n as u64) as usize } }
// Every text of the corpus with no `@` and no comma outside texts, broken in small ways.
#[test]
fn zz_break() {
    let base = std::env::var("ZZ").unwrap();
    let corpus: Vec<(String, String)> = serde_json::from_str(&std::fs::read_to_string(format!("{base}/corp/corpus.json")).unwrap()).unwrap();
    let mut r = Rng(0x9E3779B97F4A7C15);
    let mut out = String::new();
    for (name, text) in corpus.iter().filter(|(_, t)| !t.contains('@') && !t.contains(',') && t.len() < 1500) {
        for round in 0..3 {
            let mut c: Vec<char> = text.chars().collect();
            for _ in 0..1 + r.next(3) {
                if c.is_empty() { break }
                let at = r.next(c.len());
                match r.next(3) { 0 => { c.remove(at); } 1 => c.insert(at, ['\'', '(', ')', '[', ']', '{', '}', '#', ':', '"', ' '][r.next(11)]), _ => { let to = r.next(c.len()); c.swap(at, to) } }
            }
            let text: String = c.into_iter().collect();
            let p = parse_document(&text);
            let trees: Vec<_> = p.trees.iter().map(|t| format!("{:?}", t.encode())).collect();
            let said: Vec<_> = p.diagnostics.iter().map(|d| format!("{} {:?}", d.message, d.span)).collect();
            let hash = { use std::hash::{Hash, Hasher}; let mut h = std::collections::hash_map::DefaultHasher::new(); trees.join("|").hash(&mut h); h.finish() };
            out += &serde_json::to_string(&(name, round, &text, trees.len(), hash, said)).unwrap();
            out.push('\n');
        }
    }
    std::fs::write(format!("{base}/corp/{}-broken.jsonl", std::env::var("ZZOUT").unwrap()), out).unwrap();
}
