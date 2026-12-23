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
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/go-logr/logr/testr"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

var acmeTenantKey = types.NamespacedName{Namespace: "ai-tenants", Name: "acme"}

func acmeTenant(t *testing.T, dataPlane any) *unstructured.Unstructured {
	t.Helper()
	u := aitenantWithDataPlane(t, dataPlane)
	u.SetNamespace(acmeTenantKey.Namespace)
	u.SetName(acmeTenantKey.Name)
	return u
}

func acmeGateway(uid types.UID) *unstructured.Unstructured {
	gateway := newGateway("acme-gw", "openshift-ingress")
	gateway.SetUID(uid)
	return gateway
}

// dataPlaneHarness runs DataPlaneReconciler against a fake API server and
// records the status patches it sends.
type dataPlaneHarness struct {
	client  client.Client
	patches []map[string]any
	// beforePatch and afterPatch run around each status patch.
	beforePatch func(ctx context.Context, c client.Client)
	afterPatch  func(obj client.Object)
}

func newDataPlaneHarness(t *testing.T, objects ...client.Object) (*dataPlaneHarness, *DataPlaneReconciler) {
	t.Helper()
	h := &dataPlaneHarness{}
	h.client = fake.NewClientBuilder().
		WithScheme(mtcSchemeForTests()).
		WithStatusSubresource(NewAITenant()).
		WithObjects(objects...).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
				data, err := patch.Data(obj)
				if err != nil {
					return err
				}
				var body map[string]any
				if err := json.Unmarshal(data, &body); err != nil {
					return err
				}
				h.patches = append(h.patches, body)
				if h.beforePatch != nil {
					h.beforePatch(ctx, c)
				}
				if err := checkPatchLock(ctx, c, obj, body); err != nil {
					return err
				}
				if err := c.SubResource(subResource).Patch(ctx, obj, patch, opts...); err != nil {
					return err
				}
				if h.afterPatch != nil {
					h.afterPatch(obj)
				}
				return nil
			},
		}).
		Build()
	return h, &DataPlaneReconciler{
		Client: h.client, APIReader: h.client, ResyncInterval: time.Minute, Log: testr.New(t),
	}
}

// checkPatchLock rejects a patch made from an older resourceVersion, as the API
// server does. The fake client ignores the lock on the status of a kind it only
// knows as unstructured.
func checkPatchLock(ctx context.Context, c client.Client, obj client.Object, body map[string]any) error {
	live := NewAITenant()
	if err := c.Get(ctx, client.ObjectKeyFromObject(obj), live); err != nil {
		return err
	}
	locked, _, err := unstructured.NestedString(body, "metadata", "resourceVersion")
	if err != nil {
		return err
	}
	if locked != "" && locked != live.GetResourceVersion() {
		return apierrors.NewConflict(schema.GroupResource{Group: AITenantGVK.Group, Resource: "aitenants"},
			obj.GetName(), errors.New("object was modified"))
	}
	return nil
}

func (h *dataPlaneHarness) storedDataPlane(t *testing.T) any {
	t.Helper()
	stored := NewAITenant()
	if err := h.client.Get(t.Context(), acmeTenantKey, stored); err != nil {
		t.Fatal(err)
	}
	dataPlane, _, err := unstructured.NestedFieldCopy(stored.Object, "status", "dataPlane")
	if err != nil {
		t.Fatal(err)
	}
	return dataPlane
}

func TestDataPlaneReconcilerReportsEnvoyExtProc(t *testing.T) {
	want := dataPlaneFixture("EnvoyExtProc", int64(8), "openshift-ingress", "acme-gw", "uid-1")
	tests := []struct {
		name    string
		current any
	}{
		{"absent", nil},
		{"older generation", dataPlaneFixture("EnvoyExtProc", int64(7), "openshift-ingress", "acme-gw", "uid-1")},
		{"another gateway", dataPlaneFixture("EnvoyExtProc", int64(8), "openshift-ingress", "old-gw", "uid-0")},
		{"replaced gateway", dataPlaneFixture("EnvoyExtProc", int64(8), "openshift-ingress", "acme-gw", "uid-0")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h, r := newDataPlaneHarness(t, acmeTenant(t, tt.current), acmeGateway("uid-1"))

			result, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: acmeTenantKey})
			if err != nil || result != (ctrl.Result{}) {
				t.Fatalf("Reconcile = %+v, %v", result, err)
			}

			if got := h.storedDataPlane(t); !reflect.DeepEqual(got, want) {
				t.Fatalf("status.dataPlane = %v, want %v", got, want)
			}
			// Only status.dataPlane, under the lock: everything else on the
			// AITenant belongs to maas-controller or the consumer portal.
			if len(h.patches) != 1 {
				t.Fatalf("patches = %v, want one", h.patches)
			}
			status, _, _ := unstructured.NestedMap(h.patches[0], "status")
			metadata, _, _ := unstructured.NestedMap(h.patches[0], "metadata")
			if len(h.patches[0]) != 2 || len(status) != 1 || status["dataPlane"] == nil ||
				len(metadata) != 1 || metadata["resourceVersion"] == nil {
				t.Fatalf("patch = %v, want status.dataPlane and metadata.resourceVersion only", h.patches[0])
			}
		})
	}
}

func TestDataPlaneReconcilerLeavesStatus(t *testing.T) {
	envoyExtProc := dataPlaneFixture("EnvoyExtProc", int64(8), "openshift-ingress", "acme-gw", "uid-1")
	unchanged := func(*testing.T, *unstructured.Unstructured) {}
	claim := func(status string, observedGeneration int64) func(*testing.T, *unstructured.Unstructured) {
		return func(t *testing.T, u *unstructured.Unstructured) {
			t.Helper()
			setGatewayClaimed(t, u, status, observedGeneration)
		}
	}
	tests := []struct {
		name       string
		current    any
		edit       func(*testing.T, *unstructured.Unstructured)
		gatewayUID types.UID
	}{
		{"already current", envoyExtProc, unchanged, "uid-1"},
		// Praxis is final.
		{"delegated", dataPlaneFixture("Praxis", int64(8), "openshift-ingress", "acme-gw", "uid-1"), unchanged, "uid-1"},
		{"delegated at an older generation", dataPlaneFixture("Praxis", int64(7), "openshift-ingress", "acme-gw", "uid-1"), unchanged, "uid-1"},
		{"delegated on another gateway", dataPlaneFixture("Praxis", int64(8), "openshift-ingress", "old-gw", "uid-0"), unchanged, "uid-1"},
		{"delegated on a replaced gateway", dataPlaneFixture("Praxis", int64(8), "openshift-ingress", "acme-gw", "uid-0"), unchanged, "uid-1"},
		{"mode of a newer release", dataPlaneFixture("Other", int64(7), "openshift-ingress", "acme-gw", "uid-1"), unchanged, "uid-1"},
		// The claim is not proven for the current generation.
		{"claim lost", nil, claim("False", 8), "uid-1"},
		{"claim unknown", nil, claim("Unknown", 8), "uid-1"},
		{"claim of an older generation", nil, claim("True", 7), "uid-1"},
		{"claim lost after the mode was reported", dataPlaneFixture("EnvoyExtProc", int64(7), "openshift-ingress", "acme-gw", "uid-1"), claim("False", 8), "uid-1"},
		{"no claim condition", nil, func(_ *testing.T, u *unstructured.Unstructured) {
			unstructured.RemoveNestedField(u.Object, "status", "conditions")
		}, "uid-1"},
		{"no gatewayRef", nil, func(_ *testing.T, u *unstructured.Unstructured) {
			unstructured.RemoveNestedField(u.Object, "status", "gatewayRef")
		}, "uid-1"},
		{"gateway missing", nil, unchanged, ""},
		{"terminating", nil, func(_ *testing.T, u *unstructured.Unstructured) { withDeletionTimestamp(u) }, "uid-1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			aitenant := acmeTenant(t, tt.current)
			tt.edit(t, aitenant)
			objects := []client.Object{aitenant}
			if tt.gatewayUID != "" {
				objects = append(objects, acmeGateway(tt.gatewayUID))
			}
			h, r := newDataPlaneHarness(t, objects...)

			result, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: acmeTenantKey})
			if err != nil || result != (ctrl.Result{}) {
				t.Fatalf("Reconcile = %+v, %v", result, err)
			}
			if len(h.patches) != 0 {
				t.Fatalf("patches = %v, want none", h.patches)
			}
		})
	}
}

func TestDataPlaneReconcilerIgnoresMissingAITenant(t *testing.T) {
	_, r := newDataPlaneHarness(t)
	if result, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: acmeTenantKey}); err != nil || result != (ctrl.Result{}) {
		t.Fatalf("Reconcile = %+v, %v", result, err)
	}
}

func TestDataPlaneReconcilerDoesNotRetryMalformedStatus(t *testing.T) {
	_, r := newDataPlaneHarness(t, acmeTenant(t, "Praxis"), acmeGateway("uid-1"))
	if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: acmeTenantKey}); !errors.Is(err, reconcile.TerminalError(nil)) {
		t.Fatalf("Reconcile error = %v, want a terminal error", err)
	}
}

// A mode written between the read and the patch has to survive it.
func TestDataPlaneReconcilerKeepsConcurrentDelegation(t *testing.T) {
	h, r := newDataPlaneHarness(t, acmeTenant(t, nil), acmeGateway("uid-1"))
	praxis := dataPlaneFixture("Praxis", int64(8), "openshift-ingress", "acme-gw", "uid-1")
	h.beforePatch = func(ctx context.Context, c client.Client) {
		h.beforePatch = nil
		live := NewAITenant()
		if err := c.Get(ctx, acmeTenantKey, live); err != nil {
			t.Fatal(err)
		}
		if err := unstructured.SetNestedMap(live.Object, praxis, "status", "dataPlane"); err != nil {
			t.Fatal(err)
		}
		if err := c.Status().Update(ctx, live); err != nil {
			t.Fatal(err)
		}
	}

	if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: acmeTenantKey}); err != nil {
		t.Fatal(err)
	}

	if got := h.storedDataPlane(t); !reflect.DeepEqual(got, praxis) {
		t.Fatalf("status.dataPlane = %v, want the concurrent %v", got, praxis)
	}
	if len(h.patches) != 1 {
		t.Fatalf("patches = %v, want only the one that conflicted", h.patches)
	}
}

// An AITenant CRD without the field drops it from an accepted patch. Nothing
// reports the CRD upgrade, so the reconciler has to come back.
func TestDataPlaneReconcilerRetriesWhenFieldIsPruned(t *testing.T) {
	h, r := newDataPlaneHarness(t, acmeTenant(t, nil), acmeGateway("uid-1"))
	h.afterPatch = func(obj client.Object) {
		if u, ok := obj.(*unstructured.Unstructured); ok {
			unstructured.RemoveNestedField(u.Object, "status", "dataPlane")
		}
	}

	result, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: acmeTenantKey})
	if err != nil {
		t.Fatal(err)
	}
	if result.RequeueAfter != r.ResyncInterval {
		t.Fatalf("RequeueAfter = %v, want %v", result.RequeueAfter, r.ResyncInterval)
	}
}

func TestAITenantsForGateway(t *testing.T) {
	holder := acmeTenant(t, nil)
	contender := acmeTenant(t, nil)
	contender.SetName("contender")
	setGatewayClaimed(t, contender, "False", 8)
	elsewhere := acmeTenant(t, nil)
	elsewhere.SetName("elsewhere")
	if err := unstructured.SetNestedField(elsewhere.Object, "other", "status", "gatewayRef", "namespace"); err != nil {
		t.Fatal(err)
	}
	_, r := newDataPlaneHarness(t, holder, contender, elsewhere)

	got := r.aitenantsForGateway(t.Context(), acmeGateway("uid-1"))

	want := []reconcile.Request{
		{NamespacedName: acmeTenantKey},
		{NamespacedName: types.NamespacedName{Namespace: acmeTenantKey.Namespace, Name: "contender"}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("aitenantsForGateway = %v, want %v", got, want)
	}
}

func TestGatewayReplacedPredicate(t *testing.T) {
	gateway := func(uid types.UID) *metav1.PartialObjectMetadata {
		u := newGatewayMetadata()
		u.SetUID(uid)
		return u
	}
	p := gatewayReplaced()
	if !p.Create(event.CreateEvent{Object: gateway("uid-1")}) {
		t.Error("a new Gateway was dropped")
	}
	if !p.Update(event.UpdateEvent{ObjectOld: gateway("uid-0"), ObjectNew: gateway("uid-1")}) {
		t.Error("a Gateway with another UID was dropped")
	}
	if p.Update(event.UpdateEvent{ObjectOld: gateway("uid-1"), ObjectNew: gateway("uid-1")}) {
		t.Error("an update of the same Gateway was admitted")
	}
	if p.Delete(event.DeleteEvent{Object: gateway("uid-1")}) {
		t.Error("a Gateway delete was admitted")
	}
}
