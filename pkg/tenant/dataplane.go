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
	"fmt"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
)

// DataPlaneMode is the value of AITenant status.dataPlane.mode.
type DataPlaneMode string

const (
	// DataPlaneModeEnvoyExtProc is the mode of a tenant that is not delegated to
	// standalone Praxis. The Gateway's Envoy routes each request through the
	// HTTPRoute of its model and calls external processors for the payload,
	// either praxis-extproc or maas-controller's legacy IPP. Route owners manage
	// their inference routes on the Gateway.
	DataPlaneModeEnvoyExtProc DataPlaneMode = "EnvoyExtProc"

	// DataPlaneModePraxis delegates inference routing on the tenant's Gateway to
	// the tenant's standalone Praxis proxy. Route owners detach their managed
	// routes from the Gateway on this value, so it is set only after forwarding
	// is verified and never goes back to DataPlaneModeEnvoyExtProc: the upgrade
	// is forward-only. Gateway replicas can still be serving direct routes while
	// it is set.
	DataPlaneModePraxis DataPlaneMode = "Praxis"
)

// DataPlaneStatus is AITenant status.dataPlane, the record of which data plane
// routes the tenant's inference requests. This controller is its only writer
// (see DataPlaneReconciler), and maas-controller has to preserve the field
// across its own status updates, as it does status.consumerPortal.
//
// An absent status.dataPlane is unknown and does not mean
// DataPlaneModeEnvoyExtProc: it is the same for a tenant that has no mode yet
// and for a delegated one whose status was lost. It never authorizes detaching a
// route or restoring a detached one.
//
// The AITenant CRD belongs to maas-controller. Until it declares the field, the
// API server prunes it on write.
type DataPlaneStatus struct {
	Mode DataPlaneMode `json:"mode"`

	// ObservedGeneration is the AITenant generation the mode was decided for.
	ObservedGeneration int64 `json:"observedGeneration"`

	// ObservedGateway is the tenant Gateway the mode was decided for, not the
	// address of the data plane. The generation does not show every change: the
	// Gateway namespace is maas-controller configuration, and a Gateway can be
	// recreated under the same name.
	ObservedGateway ObservedGateway `json:"observedGateway"`
}

// ObservedGateway identifies one Gateway object. A Gateway recreated under the
// same name has another UID.
type ObservedGateway struct {
	Namespace string    `json:"namespace"`
	Name      string    `json:"name"`
	UID       types.UID `json:"uid"`
}

// DataPlane reads status.dataPlane. found is false when the field is absent;
// see DataPlaneStatus for what that means.
func DataPlane(aitenant *unstructured.Unstructured) (status DataPlaneStatus, found bool, err error) {
	raw, found, err := unstructured.NestedMap(aitenant.Object, "status", "dataPlane")
	if err != nil || !found {
		return DataPlaneStatus{}, false, err
	}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(raw, &status); err != nil {
		return DataPlaneStatus{}, false, fmt.Errorf("decode AITenant status.dataPlane: %w", err)
	}
	return status, true, nil
}
