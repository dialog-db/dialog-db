export const pictures = async (b) => {
  const out = [];
  for (const f of b.page.frames()) for (const i of await f.$$('img')) {
    const it = await i.evaluate(async (e) => {
      const upload = !!e.closest('tonk-upload') || e.getRootNode().host?.localName === 'tonk-upload';
      if (!e.naturalWidth) return { upload, w: 0 };
      const c = document.createElement('canvas'); c.width = c.height = 1;
      const x = c.getContext('2d'); let rgb = '';
      try { x.drawImage(e, 0, 0, 1, 1); rgb = [...x.getImageData(0, 0, 1, 1).data].join(); } catch (error) { rgb = String(error).slice(0, 40); }
      return { upload, w: e.naturalWidth, rgb };
    }).catch(() => null);
    if (it && it.w !== 1024 && it.w) out.push(it);
  }
  return JSON.stringify(out);
};
export const upload = async (b, file) => {
  const up = await b.find('tonk-upload');
  if (!up) return 'no upload field';
  const input = await up.evaluateHandle((e) => (e.shadowRoot || e).querySelector('input[type=file]'));
  await input.asElement().setInputFiles(file); await b.page.waitForTimeout(6000); return 'uploaded ' + file;
};
