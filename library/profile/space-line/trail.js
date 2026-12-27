(self, page) => { const out = []; for (let p = page; p; p = p.parent) out.unshift(p); return out; }
