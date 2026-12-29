"""Give each guard #2156 adds a number, and take guard N out where ZZ_OUT=N.
   python3 mutate.py <checkout>"""
import sys
R=sys.argv[1]+'/rust/dialog-repository/src/'
B=R+'repository/branch/'
done=[]
def sub(f,pairs):
    s=open(f).read()
    for n,what,a,b in pairs:
        assert s.count(a)==1,(n,f,s.count(a),a)
        s=s.replace(a,b.replace('OUT','crate::zz_out(%d)'%n))
        done.append((n,what))
    open(f,'w').write(s)
s=open(R+'lib.rs').read()
s+=r'''
/// Whether the guard `at` is taken out (`tools/2156-2/mutate.py`).
pub(crate) fn zz_out(at: u32) -> bool {
    static OUT: std::sync::OnceLock<Option<u32>> = std::sync::OnceLock::new();
    static HIT: [std::sync::atomic::AtomicBool; 60] = [const { std::sync::atomic::AtomicBool::new(false) }; 60];
    if !HIT[at as usize].swap(true, std::sync::atomic::Ordering::Relaxed)
        && let Ok(file) = std::env::var("ZZ_HITS")
        && let Ok(mut file) = std::fs::OpenOptions::new().create(true).append(true).open(file)
    {
        let _ = std::io::Write::write_all(&mut file, format!("{at}\n").as_bytes());
    }
    *OUT.get_or_init(|| std::env::var("ZZ_OUT").ok()?.parse().ok()) == Some(at)
}
'''
open(R+'lib.rs','w').write(s)
sub(B+'commit.rs',[(1,'a migration leaves a head that waits no more','if source.migrates() {','if source.migrates() && !OUT {')])
sub(R+'repository/remote/branch/publish.rs',[(4,'publish of a waiting head is refused','if self.revision.format.await_migration() {','if !OUT && self.revision.format.await_migration() {')])
sub(B+'transaction/induce/lag.rs',[(10,'by the head','    head.format.await_migration() || mark.is_some_and(stored_before)','    (!OUT && head.format.await_migration()) || (!crate::zz_out(11) && mark.is_some_and(stored_before))')])
sub(B+'transaction/induce.rs',[(13,'undoes asks what a read returns','            _ => Some(&from),\n        };\n        let held = held_by(view, &instruction, from)','            _ if OUT => layer.as_ref(),\n            _ => Some(&from),\n        };\n        let held = held_by(view, &instruction, from)')])
sub(B+'migrate.rs',[
 (6,'it goes on from the head another left','for _ in 1..ATTEMPTS {','for _ in 1..(if OUT { 1 } else { ATTEMPTS }) {'),
 (38,"a rule's own facts are no arrivals",'rows.retain(|row| !needed || !is_rule_attribute(','rows.retain(|row| OUT || !needed || !is_rule_attribute('),
])
sub(R+'repository/error.rs',[(14,'publish of a waiting head reads as waiting','            PushError::NeedsMigration { .. }\n            | PushError::PublishRemoteBranch(PublishRemoteBranchError::NeedsMigration) => true,','            PushError::NeedsMigration { .. } => true,\n            PushError::PublishRemoteBranch(PublishRemoteBranchError::NeedsMigration) => !OUT,')])
C=sys.argv[1]+'/rust/dialog-capability/src/identity/format.rs'
s=open(C).read()
a='awaits |= fields.await_migration();'
assert s.count(a)==1
s=s.replace(a,'awaits |= fields.await_migration() && !std::env::var("ZZ_OUT").is_ok_and(|out| out == "2");')
open(C,'w').write(s); done.append((2,'a head minted over one that waits waits'))
sub(B+'push.rs',[(7,'a push is refused','if branch.rules_await_migration(&revision, env).await? {','if !OUT && branch.rules_await_migration(&revision, env).await? {')])
sub(B+'transaction/batch.rs',[
 (8,'NeedsMigration is said before a read that fails','&& branch.rules_await_migration(head, env).await?','&& !OUT && branch.rules_await_migration(head, env).await?'),
 (21,'a migration is not published by publish','if migrating.is_some() {','if migrating.is_some() && !OUT {'),
 (22,'a head a migration landed is named','owing.woke = true;\n        let entries','owing.woke = !OUT;\n        let entries'),
 (23,'no rule runs in the links of a migration','(None, Some(_)) => Firing::Held,','(None, Some(_)) if OUT => Firing::Lag,\n            (None, Some(_)) => Firing::Held,'),
 (24,'the cells the links write are noted','migrating.touched.insert((the.clone(), of.clone()));','if !OUT { migrating.touched.insert((the.clone(), of.clone())); }'),
])
sub(B+'transaction/induce/lag.rs',[
 (9,'a commit is refused','if !migrating && awaits_migration(','if !OUT && !migrating && awaits_migration('),
])
done.append((11,'by the mark'))
sub(B+'transaction/induce.rs',[
 (25,'a rule without a trigger undoes nothing','if emits.catches_up {\n            let loops','if emits.catches_up && !OUT {\n            let loops'),
 (26,'it takes nothing back','Polarity::Retract => true,\n            Polarity::Assert if *cardinality','Polarity::Retract => !OUT,\n            Polarity::Assert if *cardinality'),
 (27,'one of many values is written beside others','Polarity::Assert if *cardinality == dialog_corpus::Cardinality::Many => false,\n            Polarity::Assert => {\n                let from','Polarity::Assert if !OUT && *cardinality == dialog_corpus::Cardinality::Many => false,\n            Polarity::Assert => {\n                let from'),
 (28,'a write that is there already is none','if !is_novel(&instruction, held.as_ref()) {\n            continue;\n        }\n        let undone','if !OUT && !is_novel(&instruction, held.as_ref()) {\n            continue;\n        }\n        let undone'),
 (29,'a cell of a channel holds nothing','if loops(layer.as_ref()) {\n            continue;\n        }\n        let fact = Fact {\n            the: the.clone(),','if !OUT && loops(layer.as_ref()) {\n            continue;\n        }\n        let fact = Fact {\n            the: the.clone(),'),
 (30,'an effect with a trigger is not held to it','catches_up: catches_up && rule.fires_on().is_empty(),','catches_up: catches_up && (OUT || rule.fires_on().is_empty()),'),
 (31,'a match that is left is reported','note(emits.aside, reason);\n                continue;\n            }\n        }\n        // The cells bound','if !OUT { note(emits.aside, reason); }\n                continue;\n            }\n        }\n        // The cells bound'),
])
sub(B+'migrate.rs',[
 (32,'a chain that is no migration is refused','if batch.migrating.is_none() {','if batch.migrating.is_none() && !OUT {'),
 (33,'the persona is moved','if !persona.is_empty() {','if !persona.is_empty() && !OUT {'),
 (34,'a name that was two rules names none','same.count() == 1','same.count() == 1 || OUT'),
 (35,'a reference under a later value is left','if own == latest {','if own == latest || OUT {'),
 (36,'unless the attribute holds many','&& read.attribute.cardinality() == Cardinality::Many','&& !OUT && read.attribute.cardinality() == Cardinality::Many'),
 (37,'what Dialog keeps is not carried','facts.filter(|fact| !is_reserved(fact.the.as_str()));','facts.filter(|fact| OUT || !is_reserved(fact.the.as_str()));'),
 (41,'a value met before fires nothing','facts.retain(|fact| came.contains(&fact.is));','facts.retain(|fact| OUT || came.contains(&fact.is));'),
 (42,'a value carried fires under its new name','came.push(Value::Entity(to.clone()));','if !OUT { came.push(Value::Entity(to.clone())); }'),
 (43,'a migration of nothing leaves a head','let empty = needed && batch.is_unchanged();','let empty = !OUT && needed && batch.is_unchanged();'),
 (44,"the application's own come first",'set_aside.sort_by_key(|aside| !aside.installed);','if !OUT { set_aside.sort_by_key(|aside| !aside.installed); }'),
 (45,'and are marked','installed: own.contains(&rule),','installed: !OUT && own.contains(&rule),'),
 (46,'a layer that does not read stops nothing','(Ok(_), Err(error)) => rules = Err(error.to_string()),','(Ok(_), Err(error)) if OUT => return Err(error),\n                (Ok(_), Err(error)) => rules = Err(error.to_string()),'),
 (47,'withdrawing an old rule leaves the one under its entity','if let Some(kept) = kept.get(&rule.entity) {','if let Some(kept) = kept.get(&rule.entity).filter(|_| !OUT) {'),
 (48,'withdrawing a rule leaves what else is said of it','facts.retain(|fact| fact.the == name || is_rule_attribute(&fact.the));','facts.retain(|fact| OUT || fact.the == name || is_rule_attribute(&fact.the));'),
 (49,'a tree of an older layout needs a migration','.is_some_and(|encoding| encoding != NUMBER_BAND))','.is_some_and(|encoding| !OUT && encoding != NUMBER_BAND))'),
 (50,'and is laid out anew in it','if manifest.value_encoding != NUMBER_BAND {\n            let target = Manifest {\n                value_encoding: NUMBER_BAND,\n                ..manifest\n            };\n            let mut delta = ArchiveDelta::zero();\n            let rewritten = rekey_tree(&tree, &store, &mut delta, target).await?;\n            persist(&subject, &mut delta, env).await?;\n            Box::pin(','if !OUT && manifest.value_encoding != NUMBER_BAND {\n            let target = Manifest {\n                value_encoding: NUMBER_BAND,\n                ..manifest\n            };\n            let mut delta = ArchiveDelta::zero();\n            let rewritten = rekey_tree(&tree, &store, &mut delta, target).await?;\n            persist(&subject, &mut delta, env).await?;\n            Box::pin('),
 (51,'a vault that is no DID stops nothing','Ok(()) | Err(SecretError::Encoding(_)) => Ok(changes.into_instructions()),','Err(SecretError::Encoding(error)) if OUT => panic!("{error:?}"),\n        Ok(()) | Err(SecretError::Encoding(_)) => Ok(changes.into_instructions()),'),
])
done += [(39,"no rule's, where one was needed"),(40,"nor a converted one's")]
sub(B+'upgrade.rs',[
 (52,'a value no commit writes stops no rule','if refuse_unwritable([&again].into_iter()).is_err() {','if !OUT && refuse_unwritable([&again].into_iter()).is_err() {'),
 (53,'an uninstalled rule stays so','!installed && !found','!OUT && !installed && !found'),
 (54,'what machinery writes is written by it','is_source_storage(the) || is_reserved(the) && !is_engine_written(the)','!OUT && (is_source_storage(the) || is_reserved(the) && !is_engine_written(the))'),
 (55,'a fact that does not read stops no rule','let Ok(stored) = view.to_owned() else {\n            continue;\n        };\n        let Value::Bytes(bytes) = &stored.is','let read = view.to_owned();\n        if OUT { read.as_ref().expect("a fact"); }\n        let Ok(stored) = read else {\n            continue;\n        };\n        let Value::Bytes(bytes) = &stored.is'),
 (56,'what a rule was named moves as its name','said.push((stored.of.clone(), META_NAME.parse()?, name));','if !OUT { said.push((stored.of.clone(), META_NAME.parse()?, name)); }'),
])
sub(B+'replicate.rs',[
 (57,'the stream says once that the branch waits','!(awaits && replace(&mut self.waits, true))','!(awaits && replace(&mut self.waits, true) && !OUT)'),
 (58,'and again after it was migrated','self.waits &= !done.iter().any(moved);','self.waits &= OUT || !done.iter().any(moved);'),
])
sub(R+'stack/subscribe.rs',[
 (59,'a poll that reports something else delivers','if delta.is_empty() && !first && !reported {','if delta.is_empty() && !first && (OUT || !reported) {'),
])
T=sys.argv[1]+'/rust/dialog-search-tree/src/'
for n,what in sorted(done): print(n,what)
