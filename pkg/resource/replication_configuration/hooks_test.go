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
	"testing"
	"time"

	svcsdktypes "github.com/aws/aws-sdk-go-v2/service/ecr/types"
	"github.com/stretchr/testify/assert"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	svcapitypes "github.com/aws-controllers-k8s/ecr-controller/apis/v1alpha1"
)

func resourceWithRules(rules ...*svcapitypes.ReplicationRule) *resource {
	return &resource{&svcapitypes.ReplicationConfiguration{
		Spec: svcapitypes.ReplicationConfigurationSpec{
			ReplicationConfiguration: &svcapitypes.ReplicationConfiguration_SDK{Rules: rules},
		},
	}}
}

// Without the finalizer Kubernetes drops the object before the controller can
// clear the registry, leaving replication running in AWS.
func TestMarkManagedAddsFinalizer(t *testing.T) {
	rd := &resourceDescriptor{}
	r := resourceWithRules()
	assert.False(t, rd.IsManaged(r))

	rd.MarkManaged(r)
	assert.True(t, rd.IsManaged(r))
	assert.Equal(t, []string{FinalizerString}, r.ko.GetFinalizers())

	rd.MarkUnmanaged(r)
	assert.False(t, rd.IsManaged(r))
	assert.Empty(t, r.ko.GetFinalizers())
}

func TestReplicationConfigurationAbsent(t *testing.T) {
	now := metav1.NewTime(time.Now())
	empty := &svcsdktypes.ReplicationConfiguration{}
	populated := &svcsdktypes.ReplicationConfiguration{Rules: []svcsdktypes.ReplicationRule{{}}}
	rule := &svcapitypes.ReplicationRule{}

	tests := []struct {
		name     string
		rules    []*svcapitypes.ReplicationRule
		managed  bool
		deleting bool
		observed *svcsdktypes.ReplicationConfiguration
		want     bool
	}{
		{"registry has rules", []*svcapitypes.ReplicationRule{rule}, true, false, populated, false},
		{"registry has rules we do not manage", []*svcapitypes.ReplicationRule{rule}, false, false, populated, false},
		{"new resource, empty registry", []*svcapitypes.ReplicationRule{rule}, false, false, empty, true},
		{"new resource, nil configuration", []*svcapitypes.ReplicationRule{rule}, false, false, nil, true},
		{"rules removed outside the controller", []*svcapitypes.ReplicationRule{rule}, true, false, empty, true},
		{"no rules wanted, not yet managed", nil, false, false, empty, true},
		{"no rules wanted, managed", nil, true, false, empty, false},
		{"no rules wanted, being deleted", nil, true, true, empty, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := resourceWithRules(tt.rules...)
			if tt.managed {
				(&resourceDescriptor{}).MarkManaged(r)
			}
			if tt.deleting {
				r.ko.DeletionTimestamp = &now
			}
			assert.Equal(t, tt.want, replicationConfigurationAbsent(r, tt.observed))
		})
	}
}
