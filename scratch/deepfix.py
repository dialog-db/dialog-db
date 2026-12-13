p = "rust/dialog-repository/src/repository/branch/subscription/fold/deep.rs"
s = open(p).read()
for name in ["recomputes", "maintenances", "projection"]:
    s = s.replace(f"each!(self, level => FoldInput::{name}(level))",
                  f"""match self {{
            DeepSubscription::One(level) => FoldInput::{name}(level),
            DeepSubscription::More(level) => FoldInput::{name}(&**level),
        }}""")
open(p, "w").write(s)
