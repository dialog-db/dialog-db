
mod zz_fuzz {
    use super::*;
    struct R(u64);
    impl R { fn n(&mut self, m: usize) -> usize { self.0 ^= self.0 << 13; self.0 ^= self.0 >> 7; self.0 ^= self.0 << 17; (self.0 >> 11) as usize % m } }
    #[derive(Clone, Debug)]
    enum T { V(usize), K(i64), L(Vec<T>, Option<usize>), M(Vec<(usize, T)>), S(Vec<(bool, T)>) }
    fn make(r: &mut R, depth: usize, sets: bool) -> T {
        match if depth == 0 { r.n(5) } else { r.n(12) } {
            0..=3 => T::V(r.n(4)),
            4 => T::K(r.n(2) as i64),
            5..=6 => T::L((0..1 + r.n(3)).map(|_| make(r, depth - 1, sets)).collect(), (r.n(4) == 0).then(|| r.n(4))),
            7 => T::M((0..1 + r.n(2)).map(|k| (k, make(r, depth - 1, sets))).collect()),
            _ if sets => T::S((0..1 + r.n(4)).map(|_| if r.n(4) == 0 { (true, T::V(r.n(4))) } else { (false, make(r, depth - 1, sets)) }).collect()),
            _ => T::L((0..2).map(|_| make(r, depth - 1, sets)).collect(), None),
        }
    }
    fn pat(t: &T, n: &[&str]) -> Pattern {
        match t {
            T::V(v) => var(n[*v]),
            T::K(k) => constant(Value::from(*k as u64)),
            T::L(i, None) => Pattern::list(i.iter().map(|t| pat(t, n)).collect::<Vec<_>>()),
            T::L(i, Some(_)) => Pattern::list(i.iter().rev().map(|t| pat(t, n)).collect::<Vec<_>>()),
            T::M(e) => { let e: Vec<(&str, Pattern)> = e.iter().map(|(k, t)| (["k", "l"][*k], pat(t, n))).collect(); closed_map(&e) }
            T::S(p) => Pattern::set_of(p.iter().map(|(run, t)| if *run { SetPart::run(pat(t, n)) } else { SetPart::one(pat(t, n)) }).collect::<Vec<_>>()),
        }
    }
    fn rule(head: &T, reads: &[(usize, usize)], pairs: &[(usize, usize)], n: &[&str]) -> Result<DeductiveRule, String> {
        let attribute: AttributeDescriptor = serde_json::from_value(serde_json::json!({ "the": "order/both", "cardinality": "many" })).unwrap();
        let rel = ["order/first", "order/second"];
        let mut premises: Vec<_> = reads.iter().map(|(v, r)| read(rel[*r], "composite:list", var(n[*v]))).collect();
        premises.extend(pairs.iter().map(|(a, b)| read("order/pair", "composite:list", Pattern::list([var(n[*a]), var(n[*b])]))));
        DeductiveRule::deduce(vec![Write::new(attribute, Term::<Any>::var("this"), pat(head, n))], premises).map_err(|e| e.to_string().chars().take(150).collect())
    }
    fn built(t: &T) -> bool { match t { T::S(_) => true, T::L(i, _) => i.iter().any(built), T::M(e) => e.iter().any(|(_, t)| built(t)), _ => false } }
    #[test]
    fn zz_names() {
        let mut r = R(0x9E3779B97F4A7C15);
        let perms = orders(&["a", "b", "c", "d"]);
        let (mut ok, mut bad, mut refused, mut asym) = (0, 0, 0, 0);
        for case in 0..2500 {
            let head = make(&mut r, 3, true);
            let mut reads: Vec<(usize, usize)> = (0..4).map(|v| (v, r.n(2) * r.n(2))).collect();
            if r.n(2) == 0 { reads.iter_mut().for_each(|x| x.1 = 0); }
            let pairs: Vec<(usize, usize)> = (0..r.n(3)).map(|_| (r.n(4), r.n(4))).collect();
            if !built(&head) { continue }
            let made: Vec<_> = perms.iter().map(|p| rule(&head, &reads, &pairs, p)).collect();
            let errs = made.iter().filter(|m| m.is_err()).count();
            if errs > 0 { refused += 1; if errs < made.len() { asym += 1; println!("## {case} refused under some namings: {head:?} {:?}", made.iter().find_map(|m| m.as_ref().err())); } continue }
            let made: Vec<_> = made.into_iter().map(Result::unwrap).collect();
            let same = made.iter().all(|m| m.this() == made[0].this() && m.encode() == made[0].encode());
            let back = made.iter().all(|m| DeductiveRule::decode(&m.encode()).is_ok_and(|d| d.this() == m.this()));
            if same && back { ok += 1 } else { bad += 1; if bad < 8 { println!("## {case} same={same} back={back} {head:?} {reads:?} {pairs:?}"); } }
        }
        println!("## ok {ok} bad {bad} refused {refused} asymmetric {asym}");
    }
    #[test]
    fn zz_unmoved() {
        let mut r = R(0xD1B54A32D192ED03);
        let mut all = String::new(); let mut n = 0;
        for _ in 0..3000 {
            let head = make(&mut r, 3, false);
            let reads: Vec<(usize, usize)> = (0..4).map(|v| (v, r.n(2))).collect();
            let pairs: Vec<(usize, usize)> = (0..r.n(3)).map(|_| (r.n(4), r.n(4))).collect();
            if let Ok(m) = rule(&head, &reads, &pairs, &["a", "b", "c", "d"]) { all.push_str(&m.this().to_string()); n += 1; }
        }
        println!("## unmoved {n} {}", blake3::hash(all.as_bytes()).to_hex());
    }
    #[test]
    fn zz_many() {
        for n in [4usize, 5, 6, 7, 8, 9, 10, 12, 16, 24] { for shape in ["flat", "path", "ring", "pairs", "path read apart"] {
            let go = |flip: bool| { let names: Vec<String> = (0..n).map(|i| format!("v{:02}", if flip { (i * 7 + 3) % n.max(1) + if n % 7 == 0 { i * 100 } else { 0 } } else { i })).collect();
            let attribute: AttributeDescriptor = serde_json::from_value(serde_json::json!({ "the": "order/both", "cardinality": "many" })).unwrap();
            let two = |a: usize, b: usize| SetPart::one(Pattern::list([var(&names[a]), var(&names[b])]));
            let parts: Vec<SetPart> = match shape { "flat" => names.iter().map(|v| SetPart::one(var(v))).collect(), "ring" => (0..n).map(|i| two(i, (i + 1) % n)).collect(), "pairs" => (0..n / 2).map(|i| two(2 * i, 2 * i + 1)).collect(), _ => (0..n - 1).map(|i| two(i, i + 1)).collect() };
            let rels: Vec<String> = (0..n).map(|i| if shape == "path read apart" { format!("order/r{i}") } else { "order/first".into() }).collect();
            let at = std::time::Instant::now();
            let made = DeductiveRule::deduce(vec![Write::new(attribute, Term::<Any>::var("this"), Pattern::set_of(parts))], names.iter().zip(&rels).map(|(v, rel)| read(rel, "composite:list", var(v))).collect::<Vec<_>>()).map(|m| m.this().to_string()).map_err(|e| e.to_string());
            (made, at.elapsed()) };
            let (a, t) = go(false); let (b, _) = go(true);
            println!("## {shape} {n}: {t:?} {} {}", a == b, a.map(|s| s[..12].to_string()).unwrap_or_else(|e| e.chars().take(200).collect()));
            if t.as_secs() > 8 { return }
        } }
    }
}
