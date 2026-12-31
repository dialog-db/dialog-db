B='rust/dialog-repository/src/repository/branch/'
f=B+'migrate/met.rs'; t=open(f).read()
a='''    let line = Entity::new()?;
'''
assert a in t
t=t.replace(a,'''    if let Ok(seed) = std::env::var("W_SEED") {
        let at = crate::W_AT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let id = dialog_common::Blake3Hash::hash(format!("{seed}/{at}").as_bytes());
        return Ok(format!("{LINE}{id}").replace("b3#", "").parse()?);
    }
'''+a)
open(f,'w').write(t)
f='rust/dialog-repository/src/lib.rs'; t=open(f).read()
t+='\npub(crate) static W_AT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);\npub(crate) static W_OFF: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);\n'
open(f,'w').write(t)
f=B+'pull.rs'; t=open(f).read()
a='.filter(|local| twins.is_some() &&'
assert a in t
t=t.replace(a,a+' !crate::W_OFF.load(std::sync::atomic::Ordering::SeqCst) &&')
open(f,'w').write(t)
f=B+'migrate_once_tests/joined.rs'; t=open(f).read()
t=t.replace('''    other.branch.push().perform(&other.env).await?;
    let (branch, env) = (&device.branch, &device.env);
    env.reset();
''','''    let many = std::env::var("W_MANY").ok().and_then(|is| is.parse::<usize>().ok()).unwrap_or(0);
    if many > 0 {
        let mut changes = Changes::new();
        for at in (0..cells).step_by(many) {
            if at == 1 { continue; }
            for attribute in [TEXT, VIEW.0, LABEL] {
                let is = match attribute == VIEW.0 { true => entity("page:else"), false => text(&format!("more{at}")) };
                changes.associate(attribute.parse()?, cell(at)?, is, one);
            }
        }
        let saved = other.branch.transaction().assert(changes).commit();
        saved.publish().perform(&other.env).await?;
        other.branch.refresh(&other.env).await?;
    }
    other.branch.push().perform(&other.env).await?;
    let (branch, env) = (&device.branch, &device.env);
    env.reset();
    println!("HEAD {}", crate::W_AT.load(std::sync::atomic::Ordering::SeqCst));
''')
open(f,'w').write(t)
