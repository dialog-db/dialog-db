W='/home/user/probe-main/rust/dialog-repository/src/repository/branch/'
p=W+'transaction/ahead.rs'; s=open(p).read()
s=s.replace("        let _ = join!(rules, record, count, cells);","""        #[cfg(target_arch = "wasm32")]
        let _ = join!(rules, record, count, cells);
        #[cfg(not(target_arch = "wasm32"))]
        {
            let _ = rules;
            let on = |bit: u32| std::env::var("ZZA").map(|m| m.parse::<u32>().unwrap() & bit != 0).unwrap_or(true);
            let a = async { if on(1) { let _ = dispatch.look_up(Trigger::Reads, &keys, env).await; } };
            let b = async { if on(2) { let _ = dispatch.look_up(Trigger::On, &keys, env).await; } };
            let c = async { if on(4) { let _ = derives(&self.view, &elected, env).await; } };
            let d = async { if on(8) { let _ = record.await; } };
            let e = async { if on(16) { count.await; } };
            let f = async { if on(32) { cells.await; } };
            join!(a, b, c, d, e, f);
        }""")
open(p,'w').write(s)
p=W+'unused_rules_tests/zzw.rs'; s=open(p).read()
s=s.replace("            replica.0.reset();\n            Operation::Merge.prepare","            #[cfg(not(target_arch = \"wasm32\"))]\n            let replica = (replica.0.in_rounds(), replica.1, replica.2);\n            replica.0.reset();\n            Operation::Merge.prepare")
s=s.replace("for round in 0..4","for round in 0..1")
open(p,'w').write(s)
