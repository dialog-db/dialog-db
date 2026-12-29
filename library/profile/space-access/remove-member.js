async (self, s) => {
  const target = s.members.find(m => m.id === s.target);
  if (!s.admin || !s.account || !target || target.id === s.account || target.role === 'Owner') return;
  s.message = 'Removing access…';
  self.draw();
  await window.tonk.invoke(':member/expel', { member: target.id }, { with: 'main@' + s.subject });
  for (let attempt=0; attempt<30 && self._session === s; attempt++) {
    const remaining = await s.query({member:['xyz.tonk.membership/member','Entity']},{member:target.id});
    if (!remaining.length) {
      await self.roster(s);
      s.message = target.name + ' left the roster. Access changes may take a moment.';
      s.panel = 'people';
      return;
    }
    await new Promise(resolve => setTimeout(resolve,500));
  }
  throw new Error();
}
