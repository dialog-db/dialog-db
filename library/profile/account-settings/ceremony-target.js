(self) => {
  const request = self.linkRequest();
  return request ? self.approvalEntity(request) : 'state:ceremony';
}
