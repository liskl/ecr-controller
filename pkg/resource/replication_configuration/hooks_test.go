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
	"strings"
	"testing"
	"time"

	ackv1alpha1 "github.com/aws-controllers-k8s/runtime/apis/core/v1alpha1"
	ackcondition "github.com/aws-controllers-k8s/runtime/pkg/condition"
	ackcfg "github.com/aws-controllers-k8s/runtime/pkg/config"
	ackerr "github.com/aws-controllers-k8s/runtime/pkg/errors"
	"github.com/aws-controllers-k8s/runtime/pkg/featuregate"
	ackrequeue "github.com/aws-controllers-k8s/runtime/pkg/requeue"
	"github.com/aws/aws-sdk-go-v2/aws"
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

var testEpoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

type option func(*resource)

func newResource(uid string, opts ...option) *resource {
	region := ackv1alpha1.AWSRegion(testRegion)
	account := ackv1alpha1.AWSAccountID(testRegistry)
	r := &resource{&svcapitypes.ReplicationConfiguration{
		ObjectMeta: metav1.ObjectMeta{
			Name:              uid,
			Namespace:         "default",
			UID:               types.UID(uid),
			CreationTimestamp: metav1.NewTime(testEpoch),
		},
		Status: svcapitypes.ReplicationConfigurationStatus{
			ACKResourceMetadata: &ackv1alpha1.ResourceMetadata{Region: &region, OwnerAccountID: &account},
		},
	}}
	for _, opt := range opts {
		opt(r)
	}
	return r
}

func managed(r *resource) { (&resourceDescriptor{}).MarkManaged(r) }

func applied(r *resource) {
	managed(r)
	r.ko.Status.RegistryID = aws.String(testRegistry)
}

func deleting(r *resource) {
	now := metav1.NewTime(testEpoch.Add(time.Hour))
	r.ko.DeletionTimestamp = &now
}

func registry(id string) option {
	return func(r *resource) { r.ko.Status.RegistryID = &id }
}

func inAccount(account string) option {
	return func(r *resource) {
		id := ackv1alpha1.AWSAccountID(account)
		r.ko.Status.ACKResourceMetadata.OwnerAccountID = &id
	}
}

func turnedAway(r *resource) {
	ackcondition.SetAdvisory(r, corev1.ConditionTrue, nil, &registryInUseReason)
}

func takeover(r *resource) {
	annotated(ackv1alpha1.AnnotationAdoptionPolicy, "adopt-or-create")(r)
}

func waiting(r *resource) {
	turnedAway(r)
	takeover(r)
}

func edited(r *resource) { r.ko.Generation++ }

func inRegion(region string) option {
	return func(r *resource) {
		id := ackv1alpha1.AWSRegion(region)
		r.ko.Status.ACKResourceMetadata.Region = &id
	}
}

func createdAfter(d time.Duration) option {
	return func(r *resource) { r.ko.CreationTimestamp = metav1.NewTime(testEpoch.Add(d)) }
}

func annotated(key, value string) option {
	return func(r *resource) { r.ko.Annotations = map[string]string{key: value} }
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
	const found, notFound = "", "not found"
	owner := newResource("owner", applied).ko
	next := newResource("next", waiting).ko

	tests := []struct {
		name     string
		r        *resource
		blocker  *svcapitypes.ReplicationConfiguration
		hasRules bool
		want     string // found, notFound, or part of the error
	}{
		{"new, empty registry is created", newResource("a"), nil, false, notFound},
		{"new, populated registry goes to the runtime's unmanaged check", newResource("a"), nil, true, found},
		{"failed create, empty registry is retried", newResource("a", managed), nil, false, notFound},
		{"failed create, populated registry", newResource("a", managed), nil, true, "did not apply"},
		{"applied, rules present", newResource("a", applied), nil, true, found},
		{"applied, rules removed outside the controller", newResource("a", applied), nil, false, found},

		{"new, owned registry with rules", newResource("a"), owner, true, "default/owner"},
		{"new, owned registry without rules", newResource("a"), owner, false, "default/owner"},
		{"new, another is next in line", newResource("a"), next, false, "goes first to ReplicationConfiguration default/next"},
		{"failed create, owned registry", newResource("a", managed), owner, true, "default/owner"},
		{"applied, but another has the better claim", newResource("a", applied), owner, true, "default/owner"},

		{"adopting own registry", newResource("a", registry(testRegistry)), nil, true, found},
		{"adopting another account's registry", newResource("a", registry("999999999999")), nil, true, "cannot adopt registry 999999999999"},
		{"adopting another account's registry never waits", newResource("a", registry("999999999999")), owner, true, "cannot adopt"},
		{"adopting an owned registry", newResource("a", registry(testRegistry)), owner, true, "default/owner"},

		{"delete, applied", newResource("a", applied, deleting), nil, true, found},
		{"delete, applied, already empty", newResource("a", applied, deleting), nil, false, notFound},
		{"delete, never applied", newResource("a", managed, deleting), nil, true, notFound},
		{"delete, never applied, empty", newResource("a", managed, deleting), nil, false, notFound},
		{"delete, applied, but owned by another", newResource("a", applied, deleting), owner, true, notFound},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := evaluateRegistry(tt.r, tt.blocker, false, testRegistry, tt.hasRules)
			switch tt.want {
			case found:
				assert.NoError(t, err)
			case notFound:
				assert.Equal(t, ackerr.NotFound, err)
			default:
				var terminal *ackerr.TerminalError
				var retry *ackrequeue.RequeueNeededAfter
				if strings.Contains(tt.want, "default/") {
					assert.ErrorAs(t, err, &retry)
				} else {
					assert.ErrorAs(t, err, &terminal)
				}
				assert.ErrorContains(t, err, tt.want)
			}
		})
	}
}

func TestFindBlocker(t *testing.T) {
	tests := []struct {
		name  string
		r     *resource
		other *resource
		want  bool
	}{
		{"itself", newResource("a", applied), newResource("a", applied), false},
		{"same registry", newResource("a"), newResource("b", applied), true},
		{"same registry, being deleted", newResource("a"), newResource("b", applied, deleting), true},
		{"never applied", newResource("a"), newResource("b", managed), false},
		{"read-only or rejected, no finalizer", newResource("a"), newResource("b", registry(testRegistry)), false},
		{"other account", newResource("a"), newResource("b", applied, inAccount("222222222222")), false},
		{"other region", newResource("a"), newResource("b", applied, inRegion("us-east-1")), false},

		{"both applied, other is older", newResource("a", applied, createdAfter(time.Minute)), newResource("b", applied), true},
		{"both applied, other is newer", newResource("a", applied), newResource("b", applied, createdAfter(time.Minute)), false},
		{"both applied, same age, other UID first", newResource("b", applied), newResource("a", applied), true},
		{"both applied, same age, own UID first", newResource("a", applied), newResource("b", applied), false},

		{"deleting, newer owner stays", newResource("a", applied, deleting), newResource("b", applied, createdAfter(time.Minute)), true},
		{"deleting, other is going too", newResource("a", applied, deleting), newResource("b", applied, deleting), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			others := []svcapitypes.ReplicationConfiguration{*tt.other.ko}
			got := findBlocker(tt.r, others, testRegistry, testRegion)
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

// Whoever came first is next, and everyone else keeps waiting.
func TestFindBlockerServesInOrder(t *testing.T) {
	first := newResource("first", waiting, createdAfter(1*time.Minute))
	second := newResource("second", waiting, createdAfter(2*time.Minute))
	third := newResource("third", waiting, createdAfter(3*time.Minute))
	late := newResource("late", createdAfter(4*time.Minute))
	blocker := func(r *resource, others ...*resource) string {
		var items []svcapitypes.ReplicationConfiguration
		for _, o := range others {
			items = append(items, *o.ko)
		}
		if b := findBlocker(r, items, testRegistry, testRegion); b != nil {
			return b.Name
		}
		return ""
	}

	// An owner keeps the registry, however late it was created.
	owner := newResource("owner", applied, createdAfter(time.Hour))
	for _, r := range []*resource{first, second, third, late} {
		assert.Equal(t, "owner", blocker(r, third, second, first, owner))
	}
	assert.Empty(t, blocker(owner, third, second, first))

	// Without an owner the oldest goes, whatever order they are listed in.
	assert.Empty(t, blocker(first, third, second, late))
	assert.Equal(t, "first", blocker(second, third, first))
	assert.Equal(t, "first", blocker(third, second, first))
	assert.Equal(t, "first", blocker(late, third, second, first))

	// One that is broken, did not ask to take over, is going away or for another registry holds nobody up.
	broken := newResource("broken", managed, takeover)
	forgotten := newResource("forgotten", turnedAway)
	leaving := newResource("leaving", waiting, deleting)
	elsewhere := newResource("elsewhere", waiting, inAccount("222222222222"))
	assert.Empty(t, blocker(first, broken, forgotten, leaving, elsewhere))
}

func TestStaysRejected(t *testing.T) {
	tests := []struct {
		name string
		r    *resource
		want bool
	}{
		{"never turned away", newResource("a"), false},
		{"turned away", newResource("a", turnedAway), true},
		{"turned away, asks to adopt what exists", newResource("a", turnedAway, annotated(ackv1alpha1.AnnotationAdoptionPolicy, "adopt")), true},
		{"turned away, asks to take over", newResource("a", turnedAway, takeover), false},
		{"turned away, spec edited since", newResource("a", turnedAway, edited), false},
		{"owns the registry", newResource("a", turnedAway, applied), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stored := []svcapitypes.ReplicationConfiguration{*newResource("b", turnedAway).ko, *tt.r.ko}
			reconciled := &resource{tt.r.ko.DeepCopy()}
			ackcondition.Clear(reconciled)
			assert.Equal(t, tt.want, staysRejected(reconciled, stored))
		})
	}

	for _, hasRules := range []bool{false, true} {
		var retry *ackrequeue.RequeueNeededAfter
		err := evaluateRegistry(newResource("a"), nil, true, testRegistry, hasRules)
		assert.ErrorAs(t, err, &retry)
		assert.ErrorContains(t, err, "services.k8s.aws/adoption-policy: adopt-or-create")
	}
	assert.Equal(t, ackerr.NotFound, evaluateRegistry(newResource("a", deleting), nil, true, testRegistry, false))
}

func TestTracksRegistry(t *testing.T) {
	rm := &resourceManager{cfg: ackcfg.Config{FeatureGates: featuregate.GetDefaultFeatureGates()}}
	adopt := annotated(ackv1alpha1.AnnotationAdoptionPolicy, "adopt")

	assert.True(t, rm.tracksRegistry(newResource("a", applied)))
	assert.True(t, rm.tracksRegistry(newResource("a", adopt)))
	assert.True(t, rm.tracksRegistry(newResource("a", annotated(ackv1alpha1.AnnotationReadOnly, "true"))))
	assert.False(t, rm.tracksRegistry(newResource("a")))
	assert.False(t, rm.tracksRegistry(newResource("a", managed)))
	assert.False(t, rm.tracksRegistry(newResource("a", managed, adopt)))
}
