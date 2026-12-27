(self) => self._role === undefined ? '' : self._role === 'admin' ? 'share' : self._role || 'read'
