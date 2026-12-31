	if rejected, err := rm.checkRegistry(ctx, r, &resource{ko}, aws.ToString(resp.RegistryId)); err != nil {
		return rejected, err
	}
	ko.Status.RegistryID = nil
	if rm.tracksRegistry(r, &resource{ko}) {
		ko.Status.RegistryID = resp.RegistryId
	}
