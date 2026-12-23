//go:build envtest

package envtest_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/opendatahub-io/ai-gateway-controller/pkg/tenant"
)

func testDataPlaneMode(t *testing.T, c client.Client) {
	t.Helper()
	const name = "data-plane"
	key := client.ObjectKey{Namespace: maasNamespace, Name: name}

	newGateway := func() *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "gateway.networking.k8s.io/v1",
			"kind":       "Gateway",
			"metadata":   map[string]any{"name": name, "namespace": gatewayNamespace},
			"spec": map[string]any{
				"gatewayClassName": "istio",
				"listeners":        []any{map[string]any{"name": "http", "protocol": "HTTP", "port": int64(80)}},
			},
		}}
	}
	// maas-controller reporting the claim for the live generation.
	claimGateway := func() {
		require.EventuallyWithT(t, func(collect *assert.CollectT) {
			ait := tenant.NewAITenant()
			require.NoError(collect, c.Get(t.Context(), key, ait))
			base := ait.DeepCopy()
			require.NoError(collect, unstructured.SetNestedStringMap(ait.Object,
				map[string]string{"name": name, "namespace": gatewayNamespace}, "status", "gatewayRef"))
			require.NoError(collect, unstructured.SetNestedSlice(ait.Object, []any{map[string]any{
				"type": tenant.AITenantConditionGatewayClaimed, "status": "True", "reason": "Claimed", "message": "",
				"observedGeneration": ait.GetGeneration(), "lastTransitionTime": time.Now().UTC().Format(time.RFC3339),
			}}, "status", "conditions"))
			require.NoError(collect, c.Status().Patch(t.Context(), ait, client.MergeFrom(base)))
		}, eventuallyTimeout, pollInterval)
	}
	awaitMode := func(mode tenant.DataPlaneMode, gateway *unstructured.Unstructured) {
		t.Helper()
		require.EventuallyWithT(t, func(collect *assert.CollectT) {
			ait := tenant.NewAITenant()
			require.NoError(collect, c.Get(t.Context(), key, ait))
			got, found, err := tenant.DataPlane(ait)
			require.NoError(collect, err)
			require.True(collect, found, "status.dataPlane is absent")
			assert.Equal(collect, tenant.DataPlaneStatus{
				Mode:               mode,
				ObservedGeneration: ait.GetGeneration(),
				ObservedGateway:    tenant.ObservedGateway{Namespace: gatewayNamespace, Name: name, UID: gateway.GetUID()},
			}, got)
		}, eventTimeout, pollInterval)
	}

	// Given a tenant without a MaasTenantConfig, so nothing depends on its
	// payload-processing backend.
	gateway := newGateway()
	require.NoError(t, c.Create(t.Context(), gateway))
	ait := tenant.NewAITenant()
	ait.SetNamespace(key.Namespace)
	ait.SetName(key.Name)
	ait.Object["spec"] = map[string]any{}
	require.NoError(t, c.Create(t.Context(), ait))

	// When maas-controller reports that it holds its Gateway.
	claimGateway()

	// Then the tenant is reported as not delegated.
	awaitMode(tenant.DataPlaneModeEnvoyExtProc, gateway)

	// When the Gateway is replaced under the same name.
	require.NoError(t, c.Delete(t.Context(), gateway))
	replacement := newGateway()
	require.NoError(t, c.Create(t.Context(), replacement))

	// Then the mode follows it, although nothing changed on the AITenant.
	awaitMode(tenant.DataPlaneModeEnvoyExtProc, replacement)

	// When the tenant is delegated and its spec changes afterwards.
	require.NoError(t, c.Get(t.Context(), key, ait))
	base := ait.DeepCopy()
	require.NoError(t, unstructured.SetNestedField(ait.Object, string(tenant.DataPlaneModePraxis), "status", "dataPlane", "mode"))
	require.NoError(t, c.Status().Patch(t.Context(), ait, client.MergeFrom(base)))
	delegated, _, err := unstructured.NestedMap(ait.Object, "status", "dataPlane")
	require.NoError(t, err)
	base = ait.DeepCopy()
	require.NoError(t, unstructured.SetNestedField(ait.Object, "https://keycloak.example.com/realms/maas", "spec", "oidc", "issuerUrl"))
	require.NoError(t, unstructured.SetNestedField(ait.Object, "maas-consumer-portal", "spec", "oidc", "clientId"))
	require.NoError(t, c.Patch(t.Context(), ait, client.MergeFrom(base)))
	require.NotEqual(t, base.GetGeneration(), ait.GetGeneration())
	claimGateway()

	// Then the delegation stays as it was recorded.
	require.Never(t, func() bool {
		live := tenant.NewAITenant()
		if err := c.Get(t.Context(), key, live); err != nil {
			return true
		}
		got, _, _ := unstructured.NestedMap(live.Object, "status", "dataPlane")
		return !assert.ObjectsAreEqual(delegated, got)
	}, time.Second, pollInterval)
}
