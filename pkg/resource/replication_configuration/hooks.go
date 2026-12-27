// Copyright Amazon.com Inc. or its affiliates. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"). You may
// not use this file except in compliance with the License. A copy of the
// License is located at
//
//     http://aws.amazon.com/apache2.0/
//
// or in the "license" file accompanying this file. This file is distributed
// on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either
// express or implied. See the License for the specific language governing
// permissions and limitations under the License.

package replication_configuration

import (
	"context"

	ackrtlog "github.com/aws-controllers-k8s/runtime/pkg/runtime/log"
	svcsdk "github.com/aws/aws-sdk-go-v2/service/ecr"
	svcsdktypes "github.com/aws/aws-sdk-go-v2/service/ecr/types"
)

// replicationConfigurationAbsent reports whether the registry should be treated
// as having no replication configuration.
//
// ECR has no "not found" for this singleton: DescribeRegistry always succeeds
// and an unconfigured registry simply has no rules. Without mapping that to
// NotFound, the reconciler would refuse to create the resource because it
// "already exists but is not managed by ACK".
//
// The exception is a managed resource that declares no rules. There, an empty
// registry is the desired state, not a missing resource.
func replicationConfigurationAbsent(
	r *resource,
	observed *svcsdktypes.ReplicationConfiguration,
) bool {
	if observed != nil && len(observed.Rules) > 0 {
		return false
	}
	desired := r.ko.Spec.ReplicationConfiguration
	wantsNoRules := desired != nil && len(desired.Rules) == 0
	managed := (&resourceDescriptor{}).IsManaged(r)
	return !wantsNoRules || !managed || r.IsBeingDeleted()
}

// customDeleteReplicationConfiguration clears the registry's replication rules.
// ECR has no DeleteReplicationConfiguration API, an empty rule set is how
// replication gets turned off.
func (rm *resourceManager) customDeleteReplicationConfiguration(
	ctx context.Context,
	r *resource,
) (latest *resource, err error) {
	rlog := ackrtlog.FromContext(ctx)
	exit := rlog.Trace("rm.customDeleteReplicationConfiguration")
	defer func() {
		exit(err)
	}()

	_, err = rm.sdkapi.PutReplicationConfiguration(ctx, &svcsdk.PutReplicationConfigurationInput{
		ReplicationConfiguration: &svcsdktypes.ReplicationConfiguration{
			Rules: []svcsdktypes.ReplicationRule{},
		},
	})
	rm.metrics.RecordAPICall("DELETE", "PutReplicationConfiguration", err)
	return nil, err
}
