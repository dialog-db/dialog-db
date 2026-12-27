(self, page) => {
  let target = page;
  // A page that is not a place of its own goes to its first subpage.
  while (target && !target.route && target.kids?.length) target = target.kids[0];
  const key = target?.key ?? '/';
  return `/space/${self.getAttribute('space') ?? ''}${key === '/' ? '' : key}`;
}
