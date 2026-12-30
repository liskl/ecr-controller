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
	"fmt"
	"sync"

	ackerr "github.com/aws-controllers-k8s/runtime/pkg/errors"
	"github.com/aws-controllers-k8s/runtime/pkg/featuregate"
	ackrt "github.com/aws-controllers-k8s/runtime/pkg/runtime"
	ackrtlog "github.com/aws-controllers-k8s/runtime/pkg/runtime/log"
	"github.com/aws/aws-sdk-go-v2/aws"
	svcsdk "github.com/aws/aws-sdk-go-v2/service/ecr"
	svcsdktypes "github.com/aws/aws-sdk-go-v2/service/ecr/types"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	ctrlrt "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	svcapitypes "github.com/aws-controllers-k8s/ecr-controller/apis/v1alpha1"
)

// newReader returns a client for listing ReplicationConfigurations. The ACK
// runtime only hands its own reader to resources that have reference fields.
var newReader = sync.OnceValues(func() (client.Reader, error) {
	scheme := k8sruntime.NewScheme()
	if err := svcapitypes.AddToScheme(scheme); err != nil {
		return nil, err
	}
	cfg, err := ctrlrt.GetConfig()
	if err != nil {
		return nil, err
	}
	return client.New(cfg, client.Options{Scheme: scheme})
})

// hasApplied reports whether r's rules have reached the registry, by creating
// or adopting them. The finalizer alone does not show this: the runtime keeps it
// when a create fails before it gets to AWS.
func hasApplied(r *resource) bool {
	return (&resourceDescriptor{}).IsManaged(r) && r.ko.Status.RegistryID != nil
}

// tracksRegistry reports whether r's status should name the registry. A resource
// that is about to be rejected must not, because Status.RegistryID marks a
// managed resource as the registry's owner.
func (rm *resourceManager) tracksRegistry(r *resource) bool {
	adopting := rm.cfg.FeatureGates.IsEnabled(featuregate.ResourceAdoption) &&
		ackrt.NeedAdoption(r) && !(&resourceDescriptor{}).IsManaged(r)
	return hasApplied(r) || adopting || rm.isReadOnly(r)
}

func (rm *resourceManager) isReadOnly(r *resource) bool {
	return rm.cfg.FeatureGates.IsEnabled(featuregate.ReadOnlyResources) && ackrt.IsReadOnly(r)
}

// checkRegistry decides whether r may go on with the registry that AWS returned.
// It returns NotFound if there is nothing for r to update or delete, and a
// terminal error if the registry is not r's to change.
func (rm *resourceManager) checkRegistry(
	ctx context.Context,
	r *resource,
	resp *svcsdk.DescribeRegistryOutput,
) (*resource, error) {
	if rm.isReadOnly(r) {
		return nil, nil
	}
	others, err := rm.listReplicationConfigurations(ctx)
	if err != nil {
		return nil, fmt.Errorf("listing ReplicationConfigurations: %w", err)
	}
	registryID := aws.ToString(resp.RegistryId)
	owner := findOwner(r, others, registryID, string(rm.awsRegion))
	err = evaluateRegistry(r, owner, registryID, len(resp.ReplicationConfiguration.Rules) > 0)
	if err == nil || err == ackerr.NotFound {
		return nil, err
	}
	rejected := &resource{r.ko.DeepCopy()}
	rejected.ko.Status.RegistryID = nil
	return rejected, err
}

// evaluateRegistry holds the rules behind checkRegistry. ECR has one replication
// configuration per account and region, which always exists and is merely empty
// when unused, so "exists" alone says nothing about who it belongs to.
func evaluateRegistry(
	r *resource,
	owner *svcapitypes.ReplicationConfiguration,
	registryID string,
	hasRules bool,
) error {
	applied := hasApplied(r)
	if r.IsBeingDeleted() {
		if applied && owner == nil && hasRules {
			return nil
		}
		return ackerr.NotFound
	}
	if owner != nil {
		return ackerr.NewTerminalError(fmt.Errorf(
			"registry %s is already managed by ReplicationConfiguration %s/%s; only one is allowed per registry and region",
			registryID, owner.Namespace, owner.Name,
		))
	}
	managed := (&resourceDescriptor{}).IsManaged(r)
	if want := r.ko.Status.RegistryID; !managed && want != nil && *want != registryID {
		return ackerr.NewTerminalError(fmt.Errorf(
			"cannot adopt registry %s: the controller's credentials are for registry %s",
			*want, registryID,
		))
	}
	if managed && !applied && hasRules {
		return ackerr.NewTerminalError(fmt.Errorf(
			"registry %s has replication rules that this resource did not apply; "+
				"to manage them, delete this resource and create it again with the services.k8s.aws/adoption-policy annotation",
			registryID,
		))
	}
	if !applied && !hasRules {
		return ackerr.NotFound
	}
	return nil
}

// findOwner returns the resource among others that has a better claim than r to
// the registry, or nil if there is none.
func findOwner(
	r *resource,
	others []svcapitypes.ReplicationConfiguration,
	registryID string,
	region string,
) *svcapitypes.ReplicationConfiguration {
	for i := range others {
		other := &others[i]
		if other.UID == r.ko.UID || !hasApplied(&resource{other}) {
			continue
		}
		meta := other.Status.ACKResourceMetadata
		if *other.Status.RegistryID != registryID ||
			meta == nil || meta.Region == nil || string(*meta.Region) != region {
			continue
		}
		if r.IsBeingDeleted() {
			// Two owners deleted together must not each leave the rules to the other.
			if other.DeletionTimestamp.IsZero() {
				return other
			}
			continue
		}
		if !hasApplied(r) || isOlder(other, r.ko) {
			return other
		}
	}
	return nil
}

func isOlder(a, b *svcapitypes.ReplicationConfiguration) bool {
	if a.CreationTimestamp.Equal(&b.CreationTimestamp) {
		return a.UID < b.UID
	}
	return a.CreationTimestamp.Before(&b.CreationTimestamp)
}

// listReplicationConfigurations reads from the API server and not from a cache,
// so that a claim made by the previous reconcile is always seen. It covers the
// namespaces the controller watches, the only ones it is sure to have access to.
func (rm *resourceManager) listReplicationConfigurations(
	ctx context.Context,
) ([]svcapitypes.ReplicationConfiguration, error) {
	reader, err := newReader()
	if err != nil {
		return nil, err
	}
	namespaces, err := rm.cfg.GetWatchNamespaces()
	if err != nil {
		return nil, err
	}
	if len(namespaces) == 0 {
		namespaces = []string{""}
	}
	var items []svcapitypes.ReplicationConfiguration
	for _, namespace := range namespaces {
		list := &svcapitypes.ReplicationConfigurationList{}
		if err := reader.List(ctx, list, client.InNamespace(namespace)); err != nil {
			return nil, err
		}
		items = append(items, list.Items...)
	}
	return items, nil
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
