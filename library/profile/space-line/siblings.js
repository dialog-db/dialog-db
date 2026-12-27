(self, page) => page.alone ? [page] : page.parent ? page.parent.kids : self._pages.top
