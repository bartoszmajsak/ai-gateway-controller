/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package tenant

import (
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// aitenantWithDataPlane builds an AITenant at generation 8 that holds Gateway
// openshift-ingress/acme-gw. A nil dataPlane leaves the field absent.
func aitenantWithDataPlane(t *testing.T, dataPlane any) *unstructured.Unstructured {
	t.Helper()
	u := aitenantFixture(AITenantPhaseActive, "acme-gw", "openshift-ingress")
	u.SetGeneration(8)
	setGatewayClaimed(t, u, "True", 8)
	if dataPlane != nil {
		if err := unstructured.SetNestedField(u.Object, dataPlane, "status", "dataPlane"); err != nil {
			t.Fatal(err)
		}
	}
	return u
}

func setGatewayClaimed(t *testing.T, aitenant *unstructured.Unstructured, status string, observedGeneration int64) {
	t.Helper()
	conditions := []any{map[string]any{
		"type":               AITenantConditionGatewayClaimed,
		"status":             status,
		"observedGeneration": observedGeneration,
	}}
	if err := unstructured.SetNestedSlice(aitenant.Object, conditions, "status", "conditions"); err != nil {
		t.Fatal(err)
	}
}

func dataPlaneFixture(mode string, observedGeneration any, namespace, name, uid string) map[string]any {
	return map[string]any{
		"mode":               mode,
		"observedGeneration": observedGeneration,
		"observedGateway":    map[string]any{"namespace": namespace, "name": name, "uid": uid},
	}
}

func TestDataPlane(t *testing.T) {
	want := DataPlaneStatus{
		Mode:               DataPlaneModePraxis,
		ObservedGeneration: 8,
		ObservedGateway:    ObservedGateway{Namespace: "openshift-ingress", Name: "acme-gw", UID: "uid-1"},
	}
	tests := []struct {
		name      string
		dataPlane any
		want      DataPlaneStatus
		wantFound bool
		wantErr   bool
	}{
		{name: "absent"},
		{
			name:      "all fields",
			dataPlane: dataPlaneFixture("Praxis", int64(8), "openshift-ingress", "acme-gw", "uid-1"),
			want:      want,
			wantFound: true,
		},
		{
			name:      "observedGeneration decoded as float64",
			dataPlane: dataPlaneFixture("Praxis", float64(8), "openshift-ingress", "acme-gw", "uid-1"),
			want:      want,
			wantFound: true,
		},
		{name: "not an object", dataPlane: "Praxis", wantErr: true},
		{name: "field of the wrong type", dataPlane: map[string]any{"mode": int64(1)}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, found, err := DataPlane(aitenantWithDataPlane(t, tt.dataPlane))
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tt.wantErr)
			}
			if found != tt.wantFound || got != tt.want {
				t.Fatalf("DataPlane = %+v, %v, want %+v, %v", got, found, tt.want, tt.wantFound)
			}
		})
	}
}
