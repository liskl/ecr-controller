	if replicationConfigurationAbsent(r, resp.ReplicationConfiguration) {
		return nil, ackerr.NotFound
	}
