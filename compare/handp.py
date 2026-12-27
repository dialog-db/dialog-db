import re as _re
_t=open('/tmp/port-2085/port/draft.py').read()
_H=dict(HAND); _g={'re':_re}; exec(_t[_t.index('HAND={'):_t.index('lines=open(SRC)')],_g); _H=_g['HAND']
for a,b in ((11221,3211),(11228,3218),(11237,3227),(11246,3236),(11255,3245),(11264,3254)): HAND[a]=_H[b]
def case(rec,rank,name,desc,*ps):
    return f"; {desc}\n(assert (?this :{rec}-case* {{:rank {rank} :case case:{name}}})\n"+'\n'.join('  '+p for p in ps)+')'
SP='(?this :space/subject ?subject)'; ME='(_ :session/profile ?profile :in :session)'
REP='(?replica :replica/subject ?subject :replica/profile ?profile)'
HAND[5879]="""; A space provided by the account registered on this branch is owned.
(assert (?this :space/owner ?owner)
  (?this :space/provider ?owner)
  (?owner :account/registered _))"""
def ranked(rec,what):
    return f"""; {what}
; The YAML lists the cases in the attribute's type and the first a rule derives
; is read. An enum here is of keywords, and tonk's cases are entities, so a rule
; gives each case its rank and the lowest is the value.
(claim :{rec}-case* :the xyz.tonk.{rec}-case :as {{:rank natural :case entity}})
(claim :{rec}-first :the xyz.tonk.{rec}-first :as {{:rank natural :case entity}})
(assert (?this :{rec}-first {{:rank (min ?rank) :case ?case}})
  (?this :{rec}-case* {{:rank ?rank :case ?case}}))
(assert (?this :{rec} ?case)
  (?this :{rec}-first {{:case ?case}}))

"""
HAND[5908]=ranked('space/presence','Where a space stands on this device.')+case('space/presence',3,'remote','A space with a session is remote until a better-ranked case says otherwise.',SP,ME)
HAND[5929]=case('space/presence',1,'replicating','A space being pulled onto this device is replicating.',SP,ME,'(?replica :replica/subject ?subject :in :session)','(?replica :space/replicating _ :in :session)')
HAND[5948]=case('space/presence',0,'seeding','A replica still seeding its content branch.',SP,ME,REP,'(?replica :replica/status tonk:blank)')
HAND[5975]=case('space/presence',2,'replicated','A replica held on this device is replicated.',SP,ME,REP)
HAND[5997]=ranked('account/status',"The account's status, from its registration facts.")+case('account/status',4,'onboarding','A locally custodied account is onboarding.','(?this :account/onboarding _)')
HAND[6009]=case('account/status',3,'retired','An onboarding account a real one replaced is retired.','(?this :account/onboarding _)','(?this :account/onboarding-retired-at _)')
HAND[6019]=case('account/status',2,'registered','An enrolled account is registered.','(?this :account/registered _)')
HAND[6030]=case('account/status',1,'active','An activated account is active.','(?this :account/active _)')
HAND[6040]=case('account/status',0,'suspended','A suspended account is suspended.','(?this :account/suspended _)')
HAND[10207]=ranked('space/sync','How a space syncs from this device.')+case('space/sync',2,'local','A space with no upstream lives only on this device.',SP)
HAND[10219]=case('space/sync',1,'synced','A space whose main branch syncs through an upstream is synced.','(?this :space/home-address _)')
HAND[10231]=case('space/sync',0,'paused','A synced space whose replica is paused on this device is paused.',SP,'(?this :space/home-address _)',ME,REP,'(?replica :sync/enabled false)')
def named(rel,the,cmd,desc,*ps):
    return f"; {desc}\n(assert (?intent :{rel}* ?named)\n  (?intent :tonk/intent {{:command :{cmd}}})\n"+'\n'.join('  '+p for p in ps)+')'
N='(?named :space/subject _)'; Y='(?named :space/home-address _)'
HAND[10137]=named('pause-sync/space','','xyz.tonk/pause-sync','A space on this account is one "pause sync" from the palette can name.',N)
HAND[10146]=named('publish/space','','xyz.tonk.space/publish','A space on this account is one "make space public" from the palette can name.',N)
HAND[10155]=named('unpublish/space','','xyz.tonk.space/unpublish','A space on this account is one "make space private" from the palette can name.',N)
HAND[10259]=named('invite-agent/space','','xyz.tonk.space/invite-agent','A space on this account that syncs is one "invite" from the palette can let an agent into.',N,Y)
HAND[10270]=named('invite-email/space','','xyz.tonk.space/invite-email','A space on this account that syncs is one "invite" from the palette can let an account into.',N,Y)
HAND[10309]="""; A marked space on this account is an agent, named by its space.
(assert (?this :agent/name ?name)
  (?this :repo/kind case:agent)
  (?this :space/subject _)
  (?this :space/name (option ?named))
  ({:source ?named :fallback "Unnamed agent"} coalesce ?name))"""
HAND[10329]=named('invite-agent/agent','','xyz.tonk.space/invite-agent','An agent of this account is one "invite" from the palette can name.','(?named :agent/name _)')
HAND[10338]=named('rename-space/space','','xyz.tonk/rename-repository','A space on this account is one "rename space" from the palette can name.',N)
for ln,this,path,concept in ((1897,'home','/','hub'),(1905,'account','/account','hub'),(4317,'settings','/settings','hub'),(4324,'settings/link','/settings/link','hub'),(4332,'settings/agent','/settings/agent','hub'),(4350,'join','/join','join/route'),(4362,'join-link','/join/{*url}','join/route'),(4455,'inspector','/inspector','inspector/route'),(4506,'seed','/seed/{*url}','seed/route'),(4586,'space-root','/space/{id}','space/chrome'),(4591,'space-sub','/space/{id}/{*rest}','space/chrome'),(5477,'not-found','/{*rest}','not-found')):
    HAND[ln]=f'(assert (id:tonk:route/{this} :route/path "{path}" :route/concept :xyz.tonk{"." if "/" in concept else "/"}{concept}))'
SESSION_OWN=_re.compile(r'xyz\.tonk\.(ceremony/|roster/|join/|link/|account/linking|space/replicating)')
