	// Status.RegistryID records that this resource's rules reached the registry.
	// Adoption annotations can set it too, so clear it until the call succeeds.
	desired.ko.Status.RegistryID = nil
