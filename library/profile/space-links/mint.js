async (self, replaces, options = {}) => {
  const subject = self.dataset.space;
  const base = `/api/repository/${encodeURIComponent(subject)}`;
  let settle;
  const pending = new Promise((resolve, reject) => { settle = { resolve, reject }; });
  pending.catch(() => {});
  let copied = false;
  try {
    const item = new ClipboardItem({ 'text/plain': pending.then((url) => new Blob([url], { type: 'text/plain' })) });
    copied = navigator.clipboard.write([item]).then(() => true, () => false);
  } catch (_) { copied = Promise.resolve(false); }
  try {
    const minted = await self.api(`${base}/invite`, replaces ? { replaces } : options);
    if (minted.targetCid) self.made().set(minted.targetCid, minted.url);
    settle.resolve(minted.url);
    return { url: minted.url, target: minted.targetCid, copied: await copied };
  } catch (error) {
    settle.reject(error);
    throw error;
  }
}
