(self, url) => {
  const cut = url.length - 12;
  return `<p class="hub-link-url" data-whole="${self.esc(url)}"><span>${self.esc(url.slice(0, cut))}</span><span>${self.esc(url.slice(cut))}</span></p>`;
}
