package operator_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/crypto/bcrypt"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	pgmqttv1alpha1 "github.com/bo0tzz/pgmqtt/api/v1alpha1"
	"github.com/bo0tzz/pgmqtt/internal/db/dbtest"
)

func rowVerifies(t *testing.T, pool *pgxpool.Pool, username, password string) bool {
	t.Helper()
	return bcrypt.CompareHashAndPassword([]byte(storedHash(t, pool, username)), []byte(password)) == nil
}

func twoKeySecret() *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: "mqtt", Name: "creds"},
		Data:       map[string][]byte{"old": []byte("old-pw"), "new": []byte("new-pw")},
	}
}

func keyUser(key string) *pgmqttv1alpha1.User {
	u := byoUser("mqtt", "u", "creds")
	u.Generation = 1
	u.Spec.PasswordSecretRef.Key = key
	return u
}

// setPasswordRef edits spec.passwordSecretRef and raises metadata.generation
// by hand: the fake client, unlike an API server, leaves it alone.
func setPasswordRef(t *testing.T, cli client.Client, ref *corev1.SecretKeySelector) {
	t.Helper()
	u := getUser(t, cli, "mqtt", "u")
	u.Spec.PasswordSecretRef = ref
	u.Generation++
	if err := cli.Update(context.Background(), &u); err != nil {
		t.Fatalf("update passwordSecretRef: %v", err)
	}
}

func credsKey(key string) *corev1.SecretKeySelector {
	return &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "creds"}, Key: key}
}

func TestReconcile_KeySwitchRewritesRow(t *testing.T) {
	t.Parallel()
	pool := dbtest.FreshPool(t)
	r, cli := newTestReconciler(t, pool, keyUser("old"), twoKeySecret())
	settle(t, r, "mqtt", "u")
	if !rowVerifies(t, pool, "u", "old-pw") {
		t.Fatal("row does not verify the password under key old")
	}

	setPasswordRef(t, cli, credsKey("new"))
	if _, err := reconcileUser(r, "mqtt", "u"); err != nil {
		t.Fatal(err)
	}
	if !rowVerifies(t, pool, "u", "new-pw") {
		t.Error("row still holds the old key's password after the key changed")
	}
}

// The pass that first sees the new key fails before it writes the row, and
// records Ready=False at the new generation. The retry must still write.
func TestReconcile_KeySwitchSurvivesFailedFirstPass(t *testing.T) {
	t.Parallel()
	pool := dbtest.FreshPool(t)
	r, cli := newTestReconciler(t, pool, keyUser("old"), twoKeySecret())
	settle(t, r, "mqtt", "u")
	setPasswordRef(t, cli, credsKey("new"))

	ctx := context.Background()
	if _, err := pool.Exec(ctx, `ALTER TABLE users RENAME TO users_gone`); err != nil {
		t.Fatal(err)
	}
	if _, err := reconcileUser(r, "mqtt", "u"); err == nil {
		t.Fatal("reconcile succeeded with the users table gone")
	}
	u := getUser(t, cli, "mqtt", "u")
	if c := readyCondition(u); c.Status != metav1.ConditionFalse || c.ObservedGeneration != u.Generation {
		t.Fatalf("after the failed pass: Ready=%s observedGeneration=%d, want False at generation %d",
			c.Status, c.ObservedGeneration, u.Generation)
	}
	if _, err := pool.Exec(ctx, `ALTER TABLE users_gone RENAME TO users`); err != nil {
		t.Fatal(err)
	}

	if _, err := reconcileUser(r, "mqtt", "u"); err != nil {
		t.Fatal(err)
	}
	if !rowVerifies(t, pool, "u", "new-pw") {
		t.Error("row still holds the old key's password after the retry")
	}
	if c := readyCondition(getUser(t, cli, "mqtt", "u")); c.Status != metav1.ConditionTrue {
		t.Errorf("Ready=%s after the retry, want True", c.Status)
	}
}

// A User reads another key of the Secret that carries its generated name,
// then goes back to no passwordSecretRef. The Secret object never changes,
// only the key the password comes from.
func TestReconcile_KeySwitchOnGeneratedSecret(t *testing.T) {
	t.Parallel()
	pool := dbtest.FreshPool(t)
	u := &pgmqttv1alpha1.User{ObjectMeta: metav1.ObjectMeta{Namespace: "mqtt", Name: "u", UID: "uid-u", Generation: 1}}
	r, cli := newTestReconciler(t, pool, u)
	settle(t, r, "mqtt", "u")

	var sec corev1.Secret
	if err := cli.Get(context.Background(), types.NamespacedName{Namespace: "mqtt", Name: "u-mqtt-credentials"}, &sec); err != nil {
		t.Fatal(err)
	}
	generated, host := string(sec.Data["password"]), string(sec.Data["host"])
	if !rowVerifies(t, pool, "u", generated) {
		t.Fatal("row does not verify the generated password")
	}

	setPasswordRef(t, cli, &corev1.SecretKeySelector{
		LocalObjectReference: corev1.LocalObjectReference{Name: "u-mqtt-credentials"}, Key: "host"})
	if _, err := reconcileUser(r, "mqtt", "u"); err != nil {
		t.Fatal(err)
	}
	if !rowVerifies(t, pool, "u", host) {
		t.Error("row does not verify the value under key host after the ref pointed at it")
	}

	setPasswordRef(t, cli, nil)
	if _, err := reconcileUser(r, "mqtt", "u"); err != nil {
		t.Fatal(err)
	}
	if !rowVerifies(t, pool, "u", generated) {
		t.Error("row does not verify the generated password after the ref was dropped")
	}
}

func TestReconcile_ReadyTransitionTimeKeptAcrossSpecChange(t *testing.T) {
	t.Parallel()
	pool := dbtest.FreshPool(t)
	r, cli := newTestReconciler(t, pool, keyUser("old"), twoKeySecret())
	settle(t, r, "mqtt", "u")

	u := getUser(t, cli, "mqtt", "u")
	since := metav1.NewTime(time.Now().Add(-time.Hour).Truncate(time.Second))
	for i := range u.Status.Conditions {
		u.Status.Conditions[i].LastTransitionTime = since
	}
	if err := cli.Status().Update(context.Background(), &u); err != nil {
		t.Fatal(err)
	}

	setPasswordRef(t, cli, credsKey("new"))
	if _, err := reconcileUser(r, "mqtt", "u"); err != nil {
		t.Fatal(err)
	}

	u = getUser(t, cli, "mqtt", "u")
	c := readyCondition(u)
	if c.Status != metav1.ConditionTrue || c.ObservedGeneration != u.Generation {
		t.Fatalf("Ready=%s observedGeneration=%d, want True at generation %d", c.Status, c.ObservedGeneration, u.Generation)
	}
	if !c.LastTransitionTime.Equal(&since) {
		t.Errorf("lastTransitionTime moved from %s to %s though Ready stayed True", since, c.LastTransitionTime)
	}
}

// 0.3.0 recorded Ready=True at the new generation without rewriting the row
// when only the key changed. The status it left must not be trusted.
func TestReconcile_KeySwitchIgnoredBeforeUpgradeIsRepaired(t *testing.T) {
	t.Parallel()
	pool := dbtest.FreshPool(t)
	r, cli := newTestReconciler(t, pool, keyUser("old"), twoKeySecret())
	settle(t, r, "mqtt", "u")

	ctx := context.Background()
	u := getUser(t, cli, "mqtt", "u")
	u.Spec.PasswordSecretRef.Key = "new"
	if err := cli.Update(ctx, &u); err != nil {
		t.Fatal(err)
	}
	var sec corev1.Secret
	if err := cli.Get(ctx, types.NamespacedName{Namespace: "mqtt", Name: "creds"}, &sec); err != nil {
		t.Fatal(err)
	}
	u.Status.ObservedSecretVersion = string(sec.UID) + "/" + sec.ResourceVersion
	if err := cli.Status().Update(ctx, &u); err != nil {
		t.Fatal(err)
	}
	u = getUser(t, cli, "mqtt", "u")
	if c := readyCondition(u); c.Status != metav1.ConditionTrue || c.ObservedGeneration != u.Generation {
		t.Fatalf("setup: Ready=%s observedGeneration=%d, want True at generation %d", c.Status, c.ObservedGeneration, u.Generation)
	}

	if _, err := reconcileUser(r, "mqtt", "u"); err != nil {
		t.Fatal(err)
	}
	if !rowVerifies(t, pool, "u", "new-pw") {
		t.Error("row still holds the old key's password")
	}
}
