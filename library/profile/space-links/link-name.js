(self, row) => row.kind === 'agent' ? 'agent link'
  : row.kind === 'scoped' ? `invitation for ${row.who}`
  : row.default ? 'default passlink' : 'passlink'
