package operator

import (
	"context"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	pgmqttv1alpha1 "github.com/bo0tzz/pgmqtt/api/v1alpha1"
)

// A long-named User exists from before the CEL rule is added to the CRD.
// Can the operator still write its status and remove its finalizer?
func TestGrillAPI_CELRuleExistingObject(t *testing.T) {
	api := startAPIServer(t)
	api.installCRD(t)
	api.namespace(t, "cel")
	ctx := context.Background()
	long := strings.Repeat("n", 129)
	u := &pgmqttv1alpha1.User{ObjectMeta: metav1.ObjectMeta{Namespace: "cel", Name: long, Finalizers: []string{finalizerName}}}
	if err := api.cli.Create(ctx, u); err != nil {
		t.Fatal(err)
	}

	crd := &unstructured.Unstructured{}
	crd.SetGroupVersionKind(schema.GroupVersionKind{Group: "apiextensions.k8s.io", Version: "v1", Kind: "CustomResourceDefinition"})
	if err := api.cli.Get(ctx, types.NamespacedName{Name: "users.pgmqtt.io"}, crd); err != nil {
		t.Fatal(err)
	}
	versions, _, _ := unstructured.NestedSlice(crd.Object, "spec", "versions")
	v0 := versions[0].(map[string]any)
	rule := []any{map[string]any{
		"rule":    "(has(self.spec) && has(self.spec.username)) || size(self.metadata.name) <= 128",
		"message": "metadata.name too long to be the username",
	}}
	_ = unstructured.SetNestedSlice(v0, rule, "schema", "openAPIV3Schema", "x-kubernetes-validations")
	versions[0] = v0
	_ = unstructured.SetNestedSlice(crd.Object, versions, "spec", "versions")
	if err := api.cli.Update(ctx, crd); err != nil {
		t.Fatalf("CRD with the CEL rule was rejected: %v", err)
	}
	time.Sleep(3 * time.Second)

	cur := api.user(t, "cel", long)
	before := cur.DeepCopy()
	setReady(cur, false, "InvalidUsername", "x")
	t.Logf("status patch on the existing long-named User: %v", api.cli.Status().Patch(ctx, cur, client.MergeFrom(before)))

	if err := api.cli.Delete(ctx, cur); err != nil {
		t.Logf("delete: %v", err)
	}
	cur = api.user(t, "cel", long)
	before = cur.DeepCopy()
	controllerutil.RemoveFinalizer(cur, finalizerName)
	t.Logf("finalizer removal on the existing long-named User: %v", api.cli.Patch(ctx, cur, client.MergeFrom(before)))
}
