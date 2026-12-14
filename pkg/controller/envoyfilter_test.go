package controller

import (
	"context"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/opendatahub-io/ai-gateway-controller/pkg/consumerportal"
	"github.com/opendatahub-io/ai-gateway-controller/pkg/render"
	"github.com/opendatahub-io/ai-gateway-controller/pkg/resolver"
	"github.com/opendatahub-io/ai-gateway-controller/pkg/tenant"
)

func TestGatewayEnvoyFilterPriorities(t *testing.T) {
	const gateway, namespace = "test-gateway", "gateway-system"

	// The default tenant can have both ExternalModels and the consumer portal.
	base, err := render.Build("../../config/manifests/external-model/overlays/odh")
	if err != nil {
		t.Fatal(err)
	}
	resources := render.PostRender(base, render.Params{Namespace: namespace, GatewayName: gateway})
	portal, err := render.Build("../../config/manifests/consumer-portal/base")
	if err != nil {
		t.Fatal(err)
	}
	resources = append(resources, consumerportal.Render(portal, consumerportal.Params{
		GatewayName: gateway, GatewayNamespace: namespace, Namespace: "infra",
	})...)

	// The model reconciler generates route overrides separately from the overlays.
	r := controllerTestClient(t)
	r.ApplyResource = func(_ context.Context, _ client.Client, u unstructured.Unstructured) error {
		resources = append(resources, u)
		return nil
	}
	routes := []resolver.Route{{Model: "demo", Provider: "provider", APIFormat: "openai-chat", Path: "/v1/chat/completions"}}
	if err := r.writeExternalModelRoutes(t.Context(), "", "models", gateway, namespace, routes, nil, nil); err != nil {
		t.Fatal(err)
	}

	byPriority := make(map[int64]string)
	priorities := make(map[string]int64)
	for _, u := range resources {
		if u.GetKind() != "EnvoyFilter" {
			continue
		}
		name := u.GetName()
		target := nestedString(t, u.Object, "spec", "workloadSelector", "labels", "gateway.networking.k8s.io/gateway-name")
		if u.GetNamespace() != namespace || target != gateway {
			t.Fatalf("%s targets %s/%s, want %s/%s", name, u.GetNamespace(), target, namespace, gateway)
		}
		priority, found, err := unstructured.NestedInt64(u.Object, "spec", "priority")
		if err != nil || !found || priority <= 0 {
			t.Fatalf("%s needs a positive priority after Kuadrant, got %d (found=%t, err=%v)", name, priority, found, err)
		}
		if other, ok := byPriority[priority]; ok {
			t.Errorf("%s and %s share priority %d on %s", other, name, priority, gateway)
		}
		byPriority[priority] = name
		priorities[name] = priority
	}

	// Istio breaks ties by creation time, which changes on filter recreation.
	shared := priorities[tenant.PayloadProcessingName]
	external := priorities[tenant.PayloadProcessingExternalModelFilterName]
	overrides := priorities[tenant.PayloadProcessingExternalModelEnvoyFilterName("")]
	if shared <= 0 || shared >= external || external >= overrides {
		t.Errorf("want shared < external model < route overrides, got %d, %d, %d", shared, external, overrides)
	}
	if _, ok := priorities["maas-consumer-portal-extproc-bypass"]; !ok {
		t.Error("missing consumer portal bypass filter")
	}
}
