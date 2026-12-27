(self, callback) => {
  let target;
  try { target = new URL(callback); } catch { return null; }
  const deliverable = target.protocol === 'https:' && !!target.hostname
    && !target.username && !target.password && !target.hash;
  return deliverable ? target.origin : null;
}
