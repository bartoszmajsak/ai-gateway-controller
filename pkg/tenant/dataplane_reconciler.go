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
	"fmt"
	"time"

	"github.com/go-logr/logr"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// DataPlaneReconciler reports DataPlaneModeEnvoyExtProc in AITenant
// status.dataPlane for every tenant that holds its Gateway. The mode says who
// routes on the Gateway, not which external processor runs, so it covers tenants
// on the legacy IPP and does not wait for the praxis-extproc install. That is
// why it reconciles AITenant and is separate from Reconciler.
//
// It fills in an absent mode, which is only correct while no release can
// delegate a tenant. A release that writes DataPlaneModePraxis has to stop doing
// that: an absent mode can then be a delegated tenant whose status was lost, or
// a new tenant, which starts on Praxis. Reporting DataPlaneModeEnvoyExtProc for
// either would let route owners attach direct routes.
type DataPlaneReconciler struct {
	Client client.Client
	// APIReader reads the AITenant and its Gateway from the API server. A
	// cached Gateway can still be the one that was replaced.
	APIReader client.Reader
	// ResyncInterval is the RequeueAfter while the installed AITenant CRD does
	// not declare status.dataPlane. No watch reports a CRD upgrade.
	ResyncInterval time.Duration
	Log            logr.Logger
}

// SetupWithManager watches AITenant, and Gateways for a replacement under the
// same name, which changes nothing on the AITenant.
func (r *DataPlaneReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named("aitenant-data-plane").
		For(NewAITenant()).
		WatchesMetadata(newGatewayMetadata(), handler.EnqueueRequestsFromMapFunc(r.aitenantsForGateway),
			builder.WithPredicates(gatewayReplaced())).
		Complete(r)
}

// Reconcile implements the logic documented on DataPlaneReconciler.
func (r *DataPlaneReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var result ctrl.Result
	err := retry.RetryOnConflict(retry.DefaultBackoff, func() error {
		var err error
		result, err = r.reportEnvoyExtProc(ctx, req)
		return err
	})
	return result, client.IgnoreNotFound(err)
}

func (r *DataPlaneReconciler) reportEnvoyExtProc(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	aitenant := NewAITenant()
	if err := r.APIReader.Get(ctx, req.NamespacedName, aitenant); err != nil {
		return ctrl.Result{}, fmt.Errorf("get AITenant %s: %w", req.NamespacedName, err)
	}
	current, found, err := DataPlane(aitenant)
	if err != nil {
		return ctrl.Result{}, reconcile.TerminalError(err)
	}
	if found && current.Mode != DataPlaneModeEnvoyExtProc {
		// Praxis is final, also when it was decided for an older generation or
		// another Gateway. A mode this build does not know is a newer release's.
		return ctrl.Result{}, nil
	}
	name, namespace, ok := GatewayRef(aitenant)
	if !ok || !HoldsGateway(aitenant) || !aitenant.GetDeletionTimestamp().IsZero() {
		return ctrl.Result{}, nil
	}
	gateway := newGatewayMetadata()
	if err := r.APIReader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, gateway); err != nil {
		if apierrors.IsNotFound(err) {
			// The Gateway watch reports its creation.
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, fmt.Errorf("get Gateway %s/%s: %w", namespace, name, err)
	}
	want := DataPlaneStatus{
		Mode:               DataPlaneModeEnvoyExtProc,
		ObservedGeneration: aitenant.GetGeneration(),
		ObservedGateway:    ObservedGateway{Namespace: namespace, Name: name, UID: gateway.GetUID()},
	}
	if found && current == want {
		return ctrl.Result{}, nil
	}
	return r.patchDataPlane(ctx, aitenant, want)
}

// patchDataPlane writes status.dataPlane on the version of the AITenant the
// decision was made from. The lock makes a mode written in between win.
func (r *DataPlaneReconciler) patchDataPlane(ctx context.Context, aitenant *unstructured.Unstructured, want DataPlaneStatus) (ctrl.Result, error) {
	raw, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&want)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("encode AITenant status.dataPlane: %w", err)
	}
	base := aitenant.DeepCopy()
	if err := unstructured.SetNestedMap(aitenant.Object, raw, "status", "dataPlane"); err != nil {
		return ctrl.Result{}, fmt.Errorf("set AITenant status.dataPlane: %w", err)
	}
	key := client.ObjectKeyFromObject(aitenant)
	if err := r.Client.Status().Patch(ctx, aitenant, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
		return ctrl.Result{}, fmt.Errorf("patch AITenant %s status.dataPlane: %w", key, err)
	}
	// The API server accepts the patch and drops the field when the CRD does
	// not declare it.
	if _, stored, _ := unstructured.NestedMap(aitenant.Object, "status", "dataPlane"); !stored {
		r.Log.Info("the installed AITenant CRD does not declare status.dataPlane; the mode was not stored", "aitenant", key)
		return ctrl.Result{RequeueAfter: r.ResyncInterval}, nil
	}
	r.Log.Info("reported the tenant data plane", "aitenant", key, "mode", want.Mode,
		"gateway", want.ObservedGateway.Namespace+"/"+want.ObservedGateway.Name, "gatewayUID", want.ObservedGateway.UID)
	return ctrl.Result{}, nil
}

// aitenantsForGateway maps a Gateway to the AITenants whose status.gatewayRef
// names it. More than one can; HoldsGateway picks the holder.
func (r *DataPlaneReconciler) aitenantsForGateway(ctx context.Context, obj client.Object) []reconcile.Request {
	aitenants := &unstructured.UnstructuredList{}
	aitenants.SetGroupVersionKind(AITenantGVK.GroupVersion().WithKind(AITenantGVK.Kind + "List"))
	if err := r.Client.List(ctx, aitenants); err != nil {
		r.Log.Error(err, "list AITenants for the Gateway watch; tenants were not enqueued",
			"namespace", obj.GetNamespace(), "name", obj.GetName())
		return nil
	}
	var requests []reconcile.Request
	for i := range aitenants.Items {
		name, namespace, ok := GatewayRef(&aitenants.Items[i])
		if ok && name == obj.GetName() && namespace == obj.GetNamespace() {
			requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&aitenants.Items[i])})
		}
	}
	return requests
}

// gatewayReplaced admits a Gateway that is new or has another UID. An informer
// that missed the delete reports the replacement as an update.
func gatewayReplaced() predicate.Funcs {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool { return e.ObjectOld.GetUID() != e.ObjectNew.GetUID() },
		DeleteFunc: func(event.DeleteEvent) bool { return false },
	}
}

func newGatewayMetadata() *metav1.PartialObjectMetadata {
	gateway := &metav1.PartialObjectMetadata{}
	gateway.SetGroupVersionKind(gvkGateway)
	return gateway
}
