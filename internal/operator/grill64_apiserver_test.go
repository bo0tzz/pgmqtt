package operator

// Probes for the #64/#65 grill against a real kube-apiserver (envtest).
// See grill64_test.go for the fake-client ones.

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"golang.org/x/crypto/bcrypt"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	pgmqttv1alpha1 "github.com/bo0tzz/pgmqtt/api/v1alpha1"
)

func (a *apiServer) user(t *testing.T, ns, name string) *pgmqttv1alpha1.User {
	t.Helper()
	var u pgmqttv1alpha1.User
	if err := a.cli.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: name}, &u); err != nil {
		t.Fatalf("get user: %v", err)
	}
	return &u
}

func ready(u *pgmqttv1alpha1.User) metav1.Condition {
	for _, c := range u.Status.Conditions {
		if c.Type == "Ready" {
			return c
		}
	}
	return metav1.Condition{}
}

// What moves metadata.generation on the real API server, and does the key
// switch of #64 reproduce there, with the candidate off and on?
func TestGrillAPI_GenerationAndKeySwitch(t *testing.T) {
	api := startAPIServer(t)
	api.installCRD(t)
	ctx := context.Background()

	for _, mode := range []string{"off", "ready+gen"} {
		GrillSet(mode, true, true, true, true)
		ns := "key-" + strings.ReplaceAll(mode, "+", "-")
		api.namespace(t, ns)
		op := api.startOperator(t, Options{LeaderElectionID: ns, WatchNamespaces: []string{ns}})
		if err := api.cli.Create(ctx, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "creds"},
			Data:       map[string][]byte{"old": []byte("old-pw"), "new": []byte("new-pw")},
		}); err != nil {
			t.Fatal(err)
		}
		api.createUser(t, ns, "u", pgmqttv1alpha1.UserSpec{PasswordSecretRef: &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: "creds"}, Key: "old"}})
		hashVerifies := func(pw string) error {
			var hash string
			if err := op.pool.QueryRow(ctx, `SELECT password_hash FROM users WHERE username='u'`).Scan(&hash); err != nil {
				return err
			}
			return bcrypt.CompareHashAndPassword([]byte(hash), []byte(pw))
		}
		eventually(t, 60*time.Second, "settle on key old", func() error {
			if c := ready(api.user(t, ns, "u")); c.Status != metav1.ConditionTrue {
				return fmt.Errorf("Ready=%s", c.Status)
			}
			return hashVerifies("old-pw")
		})
		u := api.user(t, ns, "u")
		g0 := u.Generation
		t.Logf("mode=%s settled: generation=%d Ready.observedGeneration=%d lastTransition=%s", mode, g0, ready(u).ObservedGeneration, ready(u).LastTransitionTime.Format(time.RFC3339))

		// A label change must not move generation.
		u.Labels = map[string]string{"touched": "yes"}
		if err := api.cli.Update(ctx, u); err != nil {
			t.Fatal(err)
		}
		t.Logf("mode=%s after label change: generation=%d", mode, api.user(t, ns, "u").Generation)

		time.Sleep(1100 * time.Millisecond) // so a reset lastTransitionTime shows
		u = api.user(t, ns, "u")
		u.Spec.PasswordSecretRef.Key = "new"
		if err := api.cli.Update(ctx, u); err != nil {
			t.Fatal(err)
		}
		t.Logf("mode=%s after key change: generation=%d", mode, api.user(t, ns, "u").Generation)

		deadline := time.Now().Add(8 * time.Second)
		var last error
		for time.Now().Before(deadline) {
			if last = hashVerifies("new-pw"); last == nil {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		u = api.user(t, ns, "u")
		t.Logf("mode=%s 8s after key change: row verifies new-pw=%v; Ready=%s observedGeneration=%d generation=%d lastTransition=%s",
			mode, last == nil, ready(u).Status, ready(u).ObservedGeneration, u.Generation, ready(u).LastTransitionTime.Format(time.RFC3339))
		if mode != "off" && last != nil {
			t.Errorf("candidate did not pick up the new key")
		}
		op.stop()
	}
}

// A 129-character metadata.name with no spec.username.
func TestGrillAPI_LongName(t *testing.T) {
	api := startAPIServer(t)
	api.installCRD(t)
	ctx := context.Background()
	name := strings.Repeat("n", 129)

	for _, guard := range []bool{false, true} {
		GrillSet("ready+gen", true, guard, true, true)
		ns := fmt.Sprintf("long-%v", guard)
		api.namespace(t, ns)
		op := api.startOperator(t, Options{LeaderElectionID: ns, WatchNamespaces: []string{ns}})
		api.createUser(t, ns, name, pgmqttv1alpha1.UserSpec{})
		time.Sleep(6 * time.Second)
		u := api.user(t, ns, name)
		var rows int
		_ = op.pool.QueryRow(ctx, `SELECT count(*) FROM users`).Scan(&rows)
		var sec corev1.Secret
		secErr := api.cli.Get(ctx, types.NamespacedName{Namespace: ns, Name: name + "-mqtt-credentials"}, &sec)
		logs := op.logs.String()
		t.Logf("guard=%v after 6s: rows=%d secret exists=%v conditions=%d Ready=%s/%s; reconcile errors logged=%d; sample=%q",
			guard, rows, secErr == nil, len(u.Status.Conditions), ready(u).Status, ready(u).Reason,
			strings.Count(logs, "Reconciler error"), firstLineWith(logs, "Reconciler error"))
		op.stop()
	}
}

func firstLineWith(s, sub string) string {
	for _, l := range strings.Split(s, "\n") {
		if strings.Contains(l, sub) {
			if len(l) > 400 {
				l = l[:400]
			}
			return l
		}
	}
	return ""
}

// Can the CRD refuse such a User at admission with a CEL rule?
func TestGrillAPI_CELRuleOnName(t *testing.T) {
	api := startAPIServer(t)
	api.installCRD(t)
	api.namespace(t, "cel")
	ctx := context.Background()

	crd := &unstructured.Unstructured{}
	crd.SetGroupVersionKind(schema.GroupVersionKind{Group: "apiextensions.k8s.io", Version: "v1", Kind: "CustomResourceDefinition"})
	if err := api.cli.Get(ctx, types.NamespacedName{Name: "users.pgmqtt.io"}, crd); err != nil {
		t.Fatal(err)
	}
	versions, _, _ := unstructured.NestedSlice(crd.Object, "spec", "versions")
	v0 := versions[0].(map[string]any)
	rule := []any{map[string]any{
		"rule":    "(has(self.spec) && has(self.spec.username)) || size(self.metadata.name) <= 128",
		"message": "metadata.name is longer than 128 characters, so it cannot be the MQTT username; set spec.username",
	}}
	if err := unstructured.SetNestedSlice(v0, rule, "schema", "openAPIV3Schema", "x-kubernetes-validations"); err != nil {
		t.Fatal(err)
	}
	versions[0] = v0
	_ = unstructured.SetNestedSlice(crd.Object, versions, "spec", "versions")
	if err := api.cli.Update(ctx, crd); err != nil {
		t.Fatalf("CRD with the CEL rule was rejected: %v", err)
	}
	time.Sleep(2 * time.Second)

	long := strings.Repeat("n", 129)
	try := func(name string, spec pgmqttv1alpha1.UserSpec) error {
		return api.cli.Create(ctx, &pgmqttv1alpha1.User{ObjectMeta: metav1.ObjectMeta{Namespace: "cel", Name: name}, Spec: spec})
	}
	t.Logf("129-char name, no spec.username: %v", try(long, pgmqttv1alpha1.UserSpec{}))
	t.Logf("129-char name, spec.username set: %v", try(long, pgmqttv1alpha1.UserSpec{Username: "short"}))
	t.Logf("128-char name: %v", try(strings.Repeat("m", 128), pgmqttv1alpha1.UserSpec{}))
	// Dropping spec.username from the long-named one must be refused too.
	var u pgmqttv1alpha1.User
	if err := api.cli.Get(ctx, types.NamespacedName{Namespace: "cel", Name: long}, &u); err == nil {
		u.Spec.Username = ""
		t.Logf("dropping spec.username from the 129-char one: %v", api.cli.Update(ctx, &u))
	}
}

// Finalizer patches from a stale copy, with and without the optimistic lock.
func TestGrillAPI_FinalizerPatch(t *testing.T) {
	api := startAPIServer(t)
	api.installCRD(t)
	api.namespace(t, "fin")
	ctx := context.Background()

	for _, locked := range []bool{false, true} {
		name := fmt.Sprintf("u-%v", locked)
		api.createUser(t, "fin", name, pgmqttv1alpha1.UserSpec{})
		stale := api.user(t, "fin", name) // what the reconciler read from its cache

		// Meanwhile another controller adds its finalizer.
		other := api.user(t, "fin", name)
		controllerutil.AddFinalizer(other, "example.com/other")
		if err := api.cli.Update(ctx, other); err != nil {
			t.Fatal(err)
		}

		before := stale.DeepCopy()
		controllerutil.AddFinalizer(stale, finalizerName)
		var patch client.Patch = client.MergeFrom(before)
		if locked {
			patch = client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})
		}
		err := api.cli.Patch(ctx, stale, patch)
		t.Logf("add, optimistic lock=%v: patch err=%v (conflict=%v); finalizers now %v",
			locked, err, apierrors.IsConflict(err), api.user(t, "fin", name).Finalizers)

		// Removal: both finalizers present, the other one is removed
		// meanwhile, then ours is removed from the stale copy.
		cur := api.user(t, "fin", name)
		cur.Finalizers = []string{finalizerName, "example.com/other"}
		if err := api.cli.Update(ctx, cur); err != nil {
			t.Fatal(err)
		}
		stale = api.user(t, "fin", name)
		cur = api.user(t, "fin", name)
		controllerutil.RemoveFinalizer(cur, "example.com/other")
		if err := api.cli.Update(ctx, cur); err != nil {
			t.Fatal(err)
		}
		before = stale.DeepCopy()
		controllerutil.RemoveFinalizer(stale, finalizerName)
		patch = client.MergeFrom(before)
		if locked {
			patch = client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})
		}
		err = api.cli.Patch(ctx, stale, patch)
		t.Logf("remove, optimistic lock=%v: patch err=%v (conflict=%v); finalizers now %v (the other controller had already removed its own)",
			locked, err, apierrors.IsConflict(err), api.user(t, "fin", name).Finalizers)
	}
}

// A Secret with the generated name exists before the User does.
func TestGrillAPI_PreexistingSecret(t *testing.T) {
	api := startAPIServer(t)
	api.installCRD(t)
	api.namespace(t, "adopt")
	ctx := context.Background()
	GrillSet("ready+gen", true, true, true, true)
	op := api.startOperator(t, Options{LeaderElectionID: "adopt", WatchNamespaces: []string{"adopt"}})

	mk := func(name string, typ corev1.SecretType, data map[string][]byte, owners []metav1.OwnerReference) {
		if err := api.cli.Create(ctx, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: "adopt", Name: name, OwnerReferences: owners},
			Type:       typ, Data: data,
		}); err != nil {
			t.Fatal(err)
		}
	}
	mk("opaque-mqtt-credentials", corev1.SecretTypeOpaque, map[string][]byte{"password": []byte("chosen"), "host": []byte("mine"), "uri": []byte("https://unrelated"), "extra": []byte("kept?")}, nil)
	mk("basic-mqtt-credentials", corev1.SecretTypeBasicAuth, map[string][]byte{"username": []byte("x"), "password": []byte("chosen")}, nil)
	mk("nopw-mqtt-credentials", corev1.SecretTypeOpaque, map[string][]byte{"token": []byte("unrelated")}, nil)
	tr := true
	mk("owned-mqtt-credentials", corev1.SecretTypeOpaque, map[string][]byte{"password": []byte("chosen")},
		[]metav1.OwnerReference{{APIVersion: "v1", Kind: "ConfigMap", Name: "someone", UID: "11111111-1111-1111-1111-111111111111", Controller: &tr}})

	for _, n := range []string{"opaque", "basic", "nopw", "owned"} {
		api.createUser(t, "adopt", n, pgmqttv1alpha1.UserSpec{})
	}
	time.Sleep(6 * time.Second)
	for _, n := range []string{"opaque", "basic", "nopw", "owned"} {
		u := api.user(t, "adopt", n)
		var sec corev1.Secret
		if err := api.cli.Get(ctx, types.NamespacedName{Namespace: "adopt", Name: n + "-mqtt-credentials"}, &sec); err != nil {
			t.Fatal(err)
		}
		var hash string
		rowErr := op.pool.QueryRow(ctx, `SELECT password_hash FROM users WHERE username=$1`, n).Scan(&hash)
		chosen := rowErr == nil && bcrypt.CompareHashAndPassword([]byte(hash), []byte("chosen")) == nil
		keys := []string{}
		for k := range sec.Data {
			keys = append(keys, k)
		}
		owners := []string{}
		for _, o := range sec.OwnerReferences {
			owners = append(owners, o.Kind+"/"+o.Name)
		}
		t.Logf("%s: Ready=%s/%s msg=%q; secret type=%s owners=%v keys=%v host=%q uri=%q; row exists=%v, verifies the pre-set password=%v",
			n, ready(u).Status, ready(u).Reason, ready(u).Message, sec.Type, owners, keys, sec.Data["host"], sec.Data["uri"], rowErr == nil, chosen)
	}
}
