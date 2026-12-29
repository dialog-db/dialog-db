import sys
p=sys.argv[1]+'/rust/dialog-remote-fs/src/fs/simulation.rs'; s=open(p).read()
if 'EV_TRACE' not in s:
    a="    let mut issued = Issued {\n        bucket,\n        reading,\n        round,\n    };\n"
    assert s.count(a)==1
    s=s.replace(a,'''    if std::env::var("EV_TRACE").is_ok() {
        let trace = std::backtrace::Backtrace::force_capture().to_string();
        let mut frames: Vec<&str> = trace.lines().map(str::trim).filter(|l| !l.starts_with("at ") && l.contains("dialog_") && !l.contains("remote_fs") && !l.contains("dialog_soak") && !l.contains("dialog_capability")).map(|l| l.split_once(": ").map_or(l, |x| x.1)).collect();
        frames.dedup();
        frames.truncate(40);
        eprintln!("T\\t{depth}\\t{}\\t{}", bucket.label(), frames.join(" < "));
    }
'''+a)
    open(p,'w').write(s)
