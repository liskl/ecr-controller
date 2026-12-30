	if rejected, err := rm.checkRegistry(ctx, r, resp); err != nil {
		return rejected, err
	}
	ko.Status.RegistryID = nil
	if rm.tracksRegistry(r) {
		ko.Status.RegistryID = resp.RegistryId
	}
