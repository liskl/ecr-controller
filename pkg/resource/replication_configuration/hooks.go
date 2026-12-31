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
	"errors"
	"fmt"
	"sync"
	"time"

	ackv1alpha1 "github.com/aws-controllers-k8s/runtime/apis/core/v1alpha1"
	ackcondition "github.com/aws-controllers-k8s/runtime/pkg/condition"
	ackerr "github.com/aws-controllers-k8s/runtime/pkg/errors"
	"github.com/aws-controllers-k8s/runtime/pkg/featuregate"
	ackrequeue "github.com/aws-controllers-k8s/runtime/pkg/requeue"
	ackrt "github.com/aws-controllers-k8s/runtime/pkg/runtime"
	ackrtlog "github.com/aws-controllers-k8s/runtime/pkg/runtime/log"
	svcsdk "github.com/aws/aws-sdk-go-v2/service/ecr"
	svcsdktypes "github.com/aws/aws-sdk-go-v2/service/ecr/types"
	corev1 "k8s.io/api/core/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	ctrlrt "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	svcapitypes "github.com/aws-controllers-k8s/ecr-controller/apis/v1alpha1"
)

// registryInUseRetry is how often a resource that was turned away checks again.
// Nothing else wakes it up when the registry becomes free or it gets an annotation.
const registryInUseRetry = 30 * time.Second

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

func isManaged(r *resource) bool {
	return (&resourceDescriptor{}).IsManaged(r)
}

// hasApplied reports whether r's rules have reached the registry, by writing or
// adopting them. That makes r the registry's owner. The finalizer alone does not
// show this: the runtime keeps it when a create fails before it gets to AWS, and
// exported YAML has it but not the status.
func hasApplied(r *resource) bool {
	return isManaged(r) && r.ko.Status.RegistryID != nil
}

func hasSameRules(a, b *resource) bool {
	return !newResourceDelta(a, b).DifferentAt("Spec")
}

func (rm *resourceManager) isReadOnly(r *resource) bool {
	return rm.cfg.FeatureGates.IsEnabled(featuregate.ReadOnlyResources) && ackrt.IsReadOnly(r)
}

// adoptionPolicy returns the policy that r asks for, or "" if adoption is off.
func (rm *resourceManager) adoptionPolicy(r *resource) ackrt.AdoptionPolicy {
	if !rm.cfg.FeatureGates.IsEnabled(featuregate.ResourceAdoption) {
		return ""
	}
	policy, _ := ackrt.GetAdoptionPolicy(r)
	return policy
}

// needsAdoption mirrors the runtime's check for whether to adopt.
func (rm *resourceManager) needsAdoption(r *resource) bool {
	return rm.adoptionPolicy(r) != "" && !ackrt.IsAdopted(r) && !isManaged(r)
}

// tracksRegistry reports whether r's status should name the registry before
// anything is written to it. Together with the finalizer, that makes r the owner.
func (rm *resourceManager) tracksRegistry(r *resource, observed *resource) bool {
	switch {
	case hasApplied(r):
		return true
	case rm.isReadOnly(r):
		// This is just for information, so not if r has the finalizer or may get it.
		return !isManaged(r) && !rm.needsAdoption(r)
	case isManaged(r):
		// AWS may still refuse the rules. If it takes them, the update records it.
		return hasSameRules(r, observed)
	}
	return rm.needsAdoption(r)
}

// checkRegistry decides whether r may go on with the registry, given what AWS
// returned for it. NotFound makes the runtime create r, unless r's policy is just
// to adopt, or finish deleting it. If r may not have the registry, the status of
// the returned copy says why.
func (rm *resourceManager) checkRegistry(
	ctx context.Context,
	r *resource,
	observed *resource,
	registryID string,
) (*resource, error) {
	others, err := rm.listReplicationConfigurations(ctx)
	if err != nil {
		return nil, fmt.Errorf("listing ReplicationConfigurations: %w", err)
	}
	owner := findOwner(r, others, registryID, string(rm.awsRegion))
	err = rm.evaluateRegistry(r, observed, owner, registryID)
	if err == nil || err == ackerr.NotFound {
		return nil, err
	}
	return reject(r, err), err
}

func reject(r *resource, reason error) *resource {
	rejected := &resource{r.ko.DeepCopy()}
	rejected.ko.Status.RegistryID = nil
	var wait *ackrequeue.RequeueNeededAfter
	if errors.As(reason, &wait) { // The runtime does this for terminal errors.
		message := reason.Error()
		ackcondition.SetSynced(rejected, corev1.ConditionFalse, &message, nil)
	}
	return rejected
}

func waitf(format string, args ...any) error {
	return ackrequeue.NeededAfter(fmt.Errorf(format, args...), registryInUseRetry)
}

// evaluateRegistry holds the rules behind checkRegistry. ECR has one replication
// configuration per account and region, which always exists and is merely empty
// when unused, so "exists" alone says nothing about who it belongs to.
//
// Unless r is read-only or being deleted, it waits while another resource owns
// the registry. Otherwise:
//
//	                          no rules in the registry   rules in the registry
//	r owns it                 write r's rules            write r's rules
//	r is new                  write r's rules            adopt them if r asks to, else wait
//	r has just the finalizer  write r's rules            write r's rules if they are the same
//	                                                     or r may replace them, else wait
func (rm *resourceManager) evaluateRegistry(
	r *resource,
	observed *resource,
	owner *svcapitypes.ReplicationConfiguration,
	registryID string,
) error {
	wanted := r.ko.Status.RegistryID
	hasRules := len(observed.ko.Spec.Rules) > 0
	mayReplace := isManaged(r) &&
		(hasSameRules(r, observed) || rm.adoptionPolicy(r) == ackrt.AdoptionPolicy_AdoptOrCreate)

	switch {
	case rm.needsAdoption(r) && wanted != nil && *wanted != registryID:
		return ackerr.NewTerminalError(fmt.Errorf(
			"cannot adopt registry %s: the controller's credentials are for registry %s",
			*wanted, registryID,
		))
	case rm.isReadOnly(r):
		return nil
	case r.IsBeingDeleted():
		if hasApplied(r) && owner == nil && hasRules {
			return nil
		}
		return ackerr.NotFound
	case owner != nil:
		return waitf(
			"registry %s is already managed by ReplicationConfiguration %s/%s; only one is allowed per registry and region",
			registryID, owner.Namespace, owner.Name,
		)
	case hasApplied(r):
		return nil
	case ackrt.IsAdopted(r) && !isManaged(r):
		// Such as from exported YAML. The runtime refuses to adopt or create it.
		return waitf(
			"this resource has the annotation %s, but not the finalizer that goes with it; "+
				"to let it manage registry %s, remove the annotation",
			ackv1alpha1.AnnotationAdopted, registryID,
		)
	case hasRules && rm.needsAdoption(r):
		return nil
	case hasRules && !mayReplace:
		return waitf(
			"registry %s has replication rules that this resource did not apply; to replace them with its own, "+
				"set the annotation %s: %s (requires the feature gate %s)",
			registryID, ackv1alpha1.AnnotationAdoptionPolicy, ackrt.AdoptionPolicy_AdoptOrCreate, featuregate.ResourceAdoption,
		)
	case ackrt.IsAdopted(r):
		// The runtime updates what was adopted, but never creates it.
		return nil
	}
	return ackerr.NotFound
}

// findOwner returns the resource among others that owns the registry, if any. If
// two got it at the same moment, the first to notice the other gives way.
func findOwner(
	r *resource,
	others []svcapitypes.ReplicationConfiguration,
	registryID string,
	region string,
) *svcapitypes.ReplicationConfiguration {
	for i := range others {
		other := &others[i]
		if other.UID == r.ko.UID || !ownsRegistry(other, registryID, region) {
			continue
		}
		// Two owners deleted together must not each leave the rules to the other.
		if r.IsBeingDeleted() && !other.DeletionTimestamp.IsZero() {
			continue
		}
		return other
	}
	return nil
}

func ownsRegistry(ko *svcapitypes.ReplicationConfiguration, registryID, region string) bool {
	meta := ko.Status.ACKResourceMetadata
	return hasApplied(&resource{ko}) && *ko.Status.RegistryID == registryID &&
		meta != nil && meta.Region != nil && string(*meta.Region) == region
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
