async (self) => {
  const images = [...self.querySelectorAll('img[data-space-thumbnail]')];
  const pending = images.filter(image => image.dataset.previewRequested !== image.dataset.spaceThumbnail);
  if (!pending.length || !window.tonk?.preview) return;
  for (const image of pending) {
    image.dataset.previewRequested = image.dataset.spaceThumbnail;
    image.setAttribute('data-preview-pending', '');
    image.removeAttribute('src');
  }
  try {
    const repos = [...new Set(pending.map(image => image.dataset.spaceThumbnail))];
    for (let offset = 0; offset < repos.length; offset += 200) {
      const thumbnails = await window.tonk.preview({ action: 'get', repos: repos.slice(offset, offset + 200) });
      if (!self.isConnected) return;
      for (const image of pending) {
        const src = thumbnails?.[image.dataset.spaceThumbnail];
        if (!src || !image.isConnected) continue;
        image.onload = () => { image.removeAttribute('data-preview-pending'); };
        image.onerror = () => { image.setAttribute('data-preview-pending', ''); };
        image.src = src;
      }
    }
  } catch (_) { /* The decorative preview remains when storage is unavailable. */ }
}
