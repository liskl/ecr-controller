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
	"errors"
	"testing"
	"time"

	ackv1alpha1 "github.com/aws-controllers-k8s/runtime/apis/core/v1alpha1"
	ackcondition "github.com/aws-controllers-k8s/runtime/pkg/condition"
	ackcfg "github.com/aws-controllers-k8s/runtime/pkg/config"
	ackerr "github.com/aws-controllers-k8s/runtime/pkg/errors"
	"github.com/aws-controllers-k8s/runtime/pkg/featuregate"
	ackrequeue "github.com/aws-controllers-k8s/runtime/pkg/requeue"
	"github.com/stretchr/testify/assert"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	svcapitypes "github.com/aws-controllers-k8s/ecr-controller/apis/v1alpha1"
)

const (
	testRegistry = "111111111111"
	testRegion   = "us-west-2"
)

type option func(*resource)

func newResource(uid string, opts ...option) *resource {
	region := ackv1alpha1.AWSRegion(testRegion)
	r := &resource{&svcapitypes.ReplicationConfiguration{
		ObjectMeta: metav1.ObjectMeta{
			Name:        uid,
			Namespace:   "default",
			UID:         types.UID(uid),
			Annotations: map[string]string{},
		},
		Spec: svcapitypes.ReplicationConfigurationSpec{Rules: rules("own")},
		Status: svcapitypes.ReplicationConfigurationStatus{
			ACKResourceMetadata: &ackv1alpha1.ResourceMetadata{Region: &region},
		},
	}}
	for _, opt := range opts {
		opt(r)
	}
	return r
}

func rules(prefix string) []*svcapitypes.ReplicationRule {
	return []*svcapitypes.ReplicationRule{{
		RepositoryFilters: []*svcapitypes.RepositoryFilter{{Filter: &prefix}},
	}}
}

func managed(r *resource) { (&resourceDescriptor{}).MarkManaged(r) }

func applied(r *resource) {
	managed(r)
	registry(testRegistry)(r)
}

func deleting(r *resource) {
	now := metav1.Now()
	r.ko.DeletionTimestamp = &now
}

func registry(id string) option {
	return func(r *resource) { r.ko.Status.RegistryID = &id }
}

func inRegion(region string) option {
	return func(r *resource) {
		id := ackv1alpha1.AWSRegion(region)
		r.ko.Status.ACKResourceMetadata.Region = &id
	}
}

func annotated(key, value string) option {
	return func(r *resource) { r.ko.Annotations[key] = value }
}

var (
	adopt         = annotated(ackv1alpha1.AnnotationAdoptionPolicy, "adopt")
	adoptOrCreate = annotated(ackv1alpha1.AnnotationAdoptionPolicy, "adopt-or-create")
	adopted       = annotated(ackv1alpha1.AnnotationAdopted, "true")
	readOnly      = annotated(ackv1alpha1.AnnotationReadOnly, "true")
)

func newManager() *resourceManager {
	return &resourceManager{cfg: ackcfg.Config{FeatureGates: featuregate.GetDefaultFeatureGates()}}
}

// registryWith returns what the controller sees if AWS has the given rules.
func registryWith(rules []*svcapitypes.ReplicationRule) *resource {
	return &resource{&svcapitypes.ReplicationConfiguration{
		Spec: svcapitypes.ReplicationConfigurationSpec{Rules: rules},
	}}
}

func TestMarkManagedAddsFinalizer(t *testing.T) {
	rd := &resourceDescriptor{}
	r := newResource("a")
	assert.False(t, rd.IsManaged(r))

	rd.MarkManaged(r)
	assert.True(t, rd.IsManaged(r))
	assert.Equal(t, []string{FinalizerString}, r.ko.GetFinalizers())

	rd.MarkUnmanaged(r)
	assert.False(t, rd.IsManaged(r))
	assert.Empty(t, r.ko.GetFinalizers())
}

func TestEvaluateRegistry(t *testing.T) {
	const (
		proceed       = ""
		notFound      = "not found" // the runtime creates r if its policy allows, or finishes deleting it
		inUse         = "is already managed by ReplicationConfiguration default/owner"
		notItsRules   = "has replication rules that this resource did not apply"
		lostFinalizer = "remove the annotation"
		wrongAccount  = "cannot adopt registry 999999999999"
	)
	owner := newResource("owner", applied).ko
	foreign := registry("999999999999")

	tests := []struct {
		name  string
		r     *resource
		owner *svcapitypes.ReplicationConfiguration
		// What to expect if the registry has no rules, r's rules, or other ones.
		none, same, other string
	}{
		{"new", newResource("a"), nil, notFound, notItsRules, notItsRules},
		{"new, adopt", newResource("a", adopt, registry(testRegistry)), nil, notFound, proceed, proceed},
		{"new, adopt-or-create", newResource("a", adoptOrCreate), nil, notFound, proceed, proceed},
		{"new, adopt in another account", newResource("a", adopt, foreign), nil, wrongAccount, wrongAccount, wrongAccount},
		{"new, once adopted", newResource("a", adopt, adopted), nil, lostFinalizer, lostFinalizer, lostFinalizer},
		{"new, taken", newResource("a"), owner, inUse, inUse, inUse},
		{"new, taken, adopt-or-create", newResource("a", adoptOrCreate), owner, inUse, inUse, inUse},

		{"owner", newResource("a", applied), nil, proceed, proceed, proceed},
		{"owner, recorded another registry", newResource("a", managed, foreign), nil, proceed, proceed, proceed},
		{"owner, and so is another", newResource("a", applied), owner, inUse, inUse, inUse},

		{"finalizer only", newResource("a", managed), nil, notFound, notFound, notItsRules},
		{"finalizer only, adopt", newResource("a", managed, adopt), nil, notFound, notFound, notItsRules},
		{"finalizer only, adopt-or-create", newResource("a", managed, adoptOrCreate), nil, notFound, notFound, notFound},
		{"finalizer only, taken", newResource("a", managed, adoptOrCreate), owner, inUse, inUse, inUse},
		{"finalizer only, once adopted", newResource("a", managed, adopt, adopted), nil, proceed, proceed, notItsRules},
		{"finalizer only, once adopted, adopt-or-create", newResource("a", managed, adoptOrCreate, adopted), nil, proceed, proceed, proceed},

		{"read-only", newResource("a", readOnly), nil, proceed, proceed, proceed},
		{"read-only, taken", newResource("a", readOnly), owner, proceed, proceed, proceed},
		{"read-only, taken, adopt", newResource("a", readOnly, adopt, registry(testRegistry)), owner, proceed, proceed, proceed},
		{"read-only, adopt in another account", newResource("a", readOnly, adopt, foreign), nil, wrongAccount, wrongAccount, wrongAccount},

		{"deleting, owner", newResource("a", applied, deleting), nil, notFound, proceed, proceed},
		{"deleting, owner, and so is another", newResource("a", applied, deleting), owner, notFound, notFound, notFound},
		{"deleting, finalizer only", newResource("a", managed, deleting), nil, notFound, notFound, notFound},
	}
	for _, tt := range tests {
		for _, registry := range []struct {
			name  string
			rules []*svcapitypes.ReplicationRule
			want  string
		}{
			{"no rules", nil, tt.none},
			{"same rules", rules("own"), tt.same},
			{"other rules", rules("other"), tt.other},
		} {
			t.Run(tt.name+"/"+registry.name, func(t *testing.T) {
				err := newManager().evaluateRegistry(tt.r, registryWith(registry.rules), tt.owner, testRegistry)
				switch registry.want {
				case proceed:
					assert.NoError(t, err)
				case notFound:
					assert.Equal(t, ackerr.NotFound, err)
				case wrongAccount:
					var terminal *ackerr.TerminalError
					assert.ErrorAs(t, err, &terminal)
					assert.ErrorContains(t, err, registry.want)
				default:
					var wait *ackrequeue.RequeueNeededAfter
					if assert.ErrorAs(t, err, &wait) {
						assert.Equal(t, 30*time.Second, wait.Duration())
					}
					assert.ErrorContains(t, err, registry.want)
				}
			})
		}
	}
}

func TestAdoptionTurnedOff(t *testing.T) {
	rm := newManager()
	rm.cfg.FeatureGates[featuregate.ResourceAdoption] = featuregate.Feature{Enabled: false}
	other := registryWith(rules("other"))

	for _, r := range []*resource{newResource("a", adoptOrCreate), newResource("a", managed, adoptOrCreate)} {
		assert.ErrorContains(t, rm.evaluateRegistry(r, other, nil, testRegistry), "requires the feature gate ResourceAdoption")
	}
	// Without adoption it does not get the finalizer, so it cannot become the owner.
	assert.True(t, rm.tracksRegistry(newResource("a", readOnly, adopt), other))
}

func TestRulesAreTheSameWithoutFilters(t *testing.T) {
	// AWS may return an empty list for what the spec leaves out.
	r := newResource("a", managed)
	r.ko.Spec.Rules = []*svcapitypes.ReplicationRule{{}}
	observed := registryWith([]*svcapitypes.ReplicationRule{{RepositoryFilters: []*svcapitypes.RepositoryFilter{}}})

	assert.Equal(t, ackerr.NotFound, newManager().evaluateRegistry(r, observed, nil, testRegistry))
}

func TestReject(t *testing.T) {
	r := newResource("a", applied)

	waiting := reject(r, waitf("registry %s is taken", testRegistry))
	assert.Nil(t, waiting.ko.Status.RegistryID, "a rejected resource must not stay the owner")
	if synced := ackcondition.Synced(waiting); assert.NotNil(t, synced) {
		assert.Equal(t, corev1.ConditionFalse, synced.Status)
		assert.Equal(t, "registry 111111111111 is taken", *synced.Message)
	}

	terminal := reject(r, ackerr.NewTerminalError(errors.New("wrong account")))
	assert.Nil(t, terminal.ko.Status.RegistryID)
	assert.Nil(t, ackcondition.Synced(terminal), "the runtime sets this for terminal errors")

	assert.True(t, hasApplied(r), "the original must not change")
}

func TestFindOwner(t *testing.T) {
	tests := []struct {
		name  string
		r     *resource
		other *resource
		want  bool
	}{
		{"itself", newResource("a", applied), newResource("a", applied), false},
		{"owner", newResource("a"), newResource("b", applied), true},
		{"owner, being deleted", newResource("a"), newResource("b", applied, deleting), true},
		{"owner, read-only by now", newResource("a"), newResource("b", applied, readOnly), true},
		{"finalizer only", newResource("a"), newResource("b", managed), false},
		{"registry ID only", newResource("a"), newResource("b", registry(testRegistry)), false},
		{"other account", newResource("a"), newResource("b", applied, registry("222222222222")), false},
		{"other region", newResource("a"), newResource("b", applied, inRegion("us-east-1")), false},
		{"both own it", newResource("a", applied), newResource("b", applied), true},
		{"deleting, the other stays", newResource("a", applied, deleting), newResource("b", applied), true},
		{"deleting, the other goes too", newResource("a", applied, deleting), newResource("b", applied, deleting), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			others := []svcapitypes.ReplicationConfiguration{*newResource("c").ko, *tt.other.ko}
			got := findOwner(tt.r, others, testRegistry, testRegion)
			if !tt.want {
				assert.Nil(t, got)
				return
			}
			if assert.NotNil(t, got) {
				assert.Equal(t, tt.other.ko.Name, got.Name)
			}
		})
	}
}

func TestTracksRegistry(t *testing.T) {
	tests := []struct {
		name        string
		r           *resource
		same, other bool
	}{
		{"owner", newResource("a", applied), true, true},
		{"adopting", newResource("a", adopt), true, true},
		{"not managed", newResource("a"), false, false},

		// AWS may still refuse the rules, so it is not the owner until they are written.
		{"finalizer only, once adopted", newResource("a", managed, adopted), true, false},

		// Read-only must not turn a resource into the owner.
		{"read-only", newResource("a", readOnly), true, true},
		{"read-only, owner", newResource("a", readOnly, applied), true, true},
		{"read-only, finalizer only", newResource("a", readOnly, managed), false, false},
		{"read-only, adopting", newResource("a", readOnly, adopt), false, false},
		{"read-only, once adopted", newResource("a", readOnly, adopt, adopted), true, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rm := newManager()
			assert.Equal(t, tt.same, rm.tracksRegistry(tt.r, registryWith(rules("own"))), "same rules")
			assert.Equal(t, tt.other, rm.tracksRegistry(tt.r, registryWith(rules("other"))), "other rules")
		})
	}
}
