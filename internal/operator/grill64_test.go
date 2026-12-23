package operator_test

// Probes for the #64/#65 grill. Each runs the same scenario with a
// candidate fix off (main's behaviour) and on, and logs what happened;
// "want" assertions are only made for the chosen candidate.
//
// Not parallel: they flip package-level switches.

import (
	"context"
	"net/url"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/crypto/bcrypt"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	pgmqttv1alpha1 "github.com/bo0tzz/pgmqtt/api/v1alpha1"
	"github.com/bo0tzz/pgmqtt/internal/db/dbtest"
	"github.com/bo0tzz/pgmqtt/internal/operator"
)

func verifies(t *testing.T, pool *pgxpool.Pool, username, password string) bool {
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
	u.Spec.PasswordSecretRef.Key = key
	return u
}

// setKey edits spec.passwordSecretRef.key the way a client would. bump says
// whether to raise metadata.generation by hand, for the case where the fake
// client turns out not to.
func setKey(t *testing.T, cli client.Client, key string, bump bool) (genBefore, genAfter int64) {
	t.Helper()
	u := getUser(t, cli, "mqtt", "u")
	genBefore = u.Generation
	u.Spec.PasswordSecretRef.Key = key
	if bump {
		u.Generation++
	}
	if err := cli.Update(context.Background(), &u); err != nil {
		t.Fatalf("update key: %v", err)
	}
	return genBefore, getUser(t, cli, "mqtt", "u").Generation
}

// Does the fake client raise metadata.generation on a spec change?
func TestGrill_FakeClientGeneration(t *testing.T) {
	pool := dbtest.FreshPool(t)
	r, cli := newTestReconciler(t, pool, keyUser("old"), twoKeySecret())
	settle(t, r, "mqtt", "u")
	before, after := setKey(t, cli, "new", false)
	t.Logf("fake client: generation %d -> %d after a spec change", before, after)
}

// #64: switch the key on a settled User.
func TestGrill_KeySwitch(t *testing.T) {
	for _, mode := range []string{"off", "gen", "ready+gen"} {
		t.Run(mode, func(t *testing.T) {
			operator.GrillSet(mode, true, true, true, true)
			pool := dbtest.FreshPool(t)
			r, cli := newTestReconciler(t, pool, keyUser("old"), twoKeySecret())
			settle(t, r, "mqtt", "u")
			before, after := setKey(t, cli, "new", false)
			if before == after {
				setKey(t, cli, "new", true)
			}
			if _, err := reconcileUser(r, "mqtt", "u"); err != nil {
				t.Fatal(err)
			}
			ok := verifies(t, pool, "u", "new-pw")
			t.Logf("mode=%s: row verifies new-pw=%v old-pw=%v Ready=%s", mode, ok,
				verifies(t, pool, "u", "old-pw"), readyCondition(getUser(t, cli, "mqtt", "u")).Status)
			if mode != "off" && !ok {
				t.Errorf("mode=%s: row still holds the old key's password", mode)
			}
		})
	}
}

// #64: the reconcile that first sees the new key fails before it writes
// the row, and records Ready=False at the new generation. A gate on
// observedGeneration alone then takes the shortcut on the retry.
func TestGrill_KeySwitchFailedFirstPass(t *testing.T) {
	for _, mode := range []string{"gen", "ready+gen"} {
		t.Run(mode, func(t *testing.T) {
			operator.GrillSet(mode, true, true, true, true)
			pool := dbtest.FreshPool(t)
			r, cli := newTestReconciler(t, pool, keyUser("old"), twoKeySecret())
			settle(t, r, "mqtt", "u")
			if before, after := setKey(t, cli, "new", false); before == after {
				setKey(t, cli, "new", true)
			}
			ctx := context.Background()
			if _, err := pool.Exec(ctx, `ALTER TABLE users RENAME TO users_gone`); err != nil {
				t.Fatal(err)
			}
			if _, err := reconcileUser(r, "mqtt", "u"); err == nil {
				t.Fatal("expected a failure with the table gone")
			}
			c := readyCondition(getUser(t, cli, "mqtt", "u"))
			t.Logf("after failed pass: Ready=%s observedGeneration=%d generation=%d", c.Status, c.ObservedGeneration, getUser(t, cli, "mqtt", "u").Generation)
			if _, err := pool.Exec(ctx, `ALTER TABLE users_gone RENAME TO users`); err != nil {
				t.Fatal(err)
			}
			if _, err := reconcileUser(r, "mqtt", "u"); err != nil {
				t.Fatal(err)
			}
			ok := verifies(t, pool, "u", "new-pw")
			t.Logf("mode=%s: row verifies new-pw=%v Ready=%s", mode, ok, readyCondition(getUser(t, cli, "mqtt", "u")).Status)
			if mode == "ready+gen" && !ok {
				t.Errorf("candidate left the old key's password in place")
			}
		})
	}
}

// #64: a User reads a non-default key of the Secret that carries the
// generated name, then drops passwordSecretRef. The Secret object is the
// same, only the key the password comes from changes.
func TestGrill_RefToGeneratedSameSecret(t *testing.T) {
	for _, mode := range []string{"off", "ready+gen"} {
		t.Run(mode, func(t *testing.T) {
			operator.GrillSet(mode, true, true, true, true)
			pool := dbtest.FreshPool(t)
			// Start generated, so the Secret has every generated key and
			// the owner reference: the later CreateOrUpdate is a no-op.
			u := &pgmqttv1alpha1.User{ObjectMeta: metav1.ObjectMeta{Namespace: "mqtt", Name: "u", UID: "uid-u"}}
			r, cli := newTestReconciler(t, pool, u)
			settle(t, r, "mqtt", "u")
			ctx := context.Background()
			var sec corev1.Secret
			if err := cli.Get(ctx, types.NamespacedName{Namespace: "mqtt", Name: "u-mqtt-credentials"}, &sec); err != nil {
				t.Fatal(err)
			}
			generated := string(sec.Data["password"])

			edit := func(ref *corev1.SecretKeySelector) {
				cur := getUser(t, cli, "mqtt", "u")
				g := cur.Generation
				cur.Spec.PasswordSecretRef = ref
				if err := cli.Update(ctx, &cur); err != nil {
					t.Fatal(err)
				}
				if again := getUser(t, cli, "mqtt", "u"); again.Generation == g {
					again.Generation++
					if err := cli.Update(ctx, &again); err != nil {
						t.Fatal(err)
					}
				}
			}
			edit(&corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "u-mqtt-credentials"}, Key: "host"})
			if _, err := reconcileUser(r, "mqtt", "u"); err != nil {
				t.Fatal(err)
			}
			t.Logf("mode=%s: after pointing at key host: verifies host value=%v generated=%v", mode,
				verifies(t, pool, "u", "pgmqtt"), verifies(t, pool, "u", generated))
			edit(nil)
			if _, err := reconcileUser(r, "mqtt", "u"); err != nil {
				t.Fatal(err)
			}
			ok := verifies(t, pool, "u", generated)
			t.Logf("mode=%s: after dropping the ref: verifies generated=%v host value=%v", mode, ok, verifies(t, pool, "u", "pgmqtt"))
			if mode != "off" && !ok {
				t.Errorf("row does not hold the generated password")
			}
		})
	}
}

// Outside the spec: the row changes behind the status. Stands in for a
// database restored to an earlier point, or a hand edit.
func TestGrill_RowChangedBehindStatus(t *testing.T) {
	for _, mode := range []string{"off", "ready+gen"} {
		t.Run(mode, func(t *testing.T) {
			operator.GrillSet(mode, true, true, true, true)
			pool := dbtest.FreshPool(t)
			sec := passwordSecret("mqtt", "creds", "first")
			r, cli := newTestReconciler(t, pool, byoUser("mqtt", "u", "creds"), sec)
			settle(t, r, "mqtt", "u")
			ctx := context.Background()
			backup := storedHash(t, pool, "u")

			// Rotate, reconcile: row now holds "second".
			var cur corev1.Secret
			if err := cli.Get(ctx, types.NamespacedName{Namespace: "mqtt", Name: "creds"}, &cur); err != nil {
				t.Fatal(err)
			}
			cur.Data["password"] = []byte("second")
			if err := cli.Update(ctx, &cur); err != nil {
				t.Fatal(err)
			}
			if _, err := reconcileUser(r, "mqtt", "u"); err != nil {
				t.Fatal(err)
			}
			if !verifies(t, pool, "u", "second") {
				t.Fatal("setup: rotation did not land")
			}
			// "Restore" the users table to before the rotation.
			if _, err := pool.Exec(ctx, `UPDATE users SET password_hash=$1 WHERE username='u'`, backup); err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 3; i++ {
				if _, err := reconcileUser(r, "mqtt", "u"); err != nil {
					t.Fatal(err)
				}
			}
			t.Logf("mode=%s: after restore + 3 reconciles: verifies second=%v first(revoked)=%v Ready=%s", mode,
				verifies(t, pool, "u", "second"), verifies(t, pool, "u", "first"),
				readyCondition(getUser(t, cli, "mqtt", "u")).Status)
		})
	}
}

// #65: rename there and back with the status patch of the first rename lost.
func TestGrill_RenameBack(t *testing.T) {
	for _, release := range []bool{false, true} {
		operator.GrillSet("ready+gen", release, true, true, true)
		pool := dbtest.FreshPool(t)
		u := &pgmqttv1alpha1.User{
			ObjectMeta: metav1.ObjectMeta{Namespace: "mqtt", Name: "u", UID: "uid-u"},
			Spec:       pgmqttv1alpha1.UserSpec{Username: "old"},
		}
		r, cli := newTestReconciler(t, pool, u)
		settle(t, r, "mqtt", "u")
		ctx := context.Background()

		rename := func(to string) {
			cur := getUser(t, cli, "mqtt", "u")
			cur.Spec.Username = to
			cur.Generation++
			if err := cli.Update(ctx, &cur); err != nil {
				t.Fatal(err)
			}
		}
		rename("new")
		if _, err := reconcileUser(r, "mqtt", "u"); err != nil {
			t.Fatal(err)
		}
		// Lose that pass's status: put observedUsername back to "old".
		cur := getUser(t, cli, "mqtt", "u")
		cur.Status.ObservedUsername = "old"
		if err := cli.Status().Update(ctx, &cur); err != nil {
			t.Fatal(err)
		}
		rename("old")
		if _, err := reconcileUser(r, "mqtt", "u"); err != nil {
			t.Fatal(err)
		}
		oldN, newN := countUsers(t, pool, "old"), countUsers(t, pool, "new")
		t.Logf("unconditional release=%v: rows old=%d new=%d", release, oldN, newN)
		if release && (oldN != 1 || newN != 0) {
			t.Errorf("want only the row for old")
		}
	}
}

// #65: a rename into a username another User holds. What is left of the
// account this User had?
func TestGrill_RenameIntoTakenDropsOldAccount(t *testing.T) {
	operator.GrillSet("ready+gen", true, true, true, true)
	pool := dbtest.FreshPool(t)
	a := &pgmqttv1alpha1.User{ObjectMeta: metav1.ObjectMeta{Namespace: "mqtt", Name: "a", UID: "uid-a"}}
	b := &pgmqttv1alpha1.User{ObjectMeta: metav1.ObjectMeta{Namespace: "mqtt", Name: "b", UID: "uid-b"}}
	r, cli := newTestReconciler(t, pool, a, b)
	settle(t, r, "mqtt", "a")
	settle(t, r, "mqtt", "b")
	cur := getUser(t, cli, "mqtt", "a")
	cur.Spec.Username = "b"
	cur.Generation++
	if err := cli.Update(context.Background(), &cur); err != nil {
		t.Fatal(err)
	}
	if _, err := reconcileUser(r, "mqtt", "a"); err != nil {
		t.Fatal(err)
	}
	c := readyCondition(getUser(t, cli, "mqtt", "a"))
	t.Logf("a renamed to taken name b: rows a=%d b=%d Ready=%s/%s", countUsers(t, pool, "a"), countUsers(t, pool, "b"), c.Status, c.Reason)
}

// #65: effective username over 128 characters.
func TestGrill_LongName(t *testing.T) {
	for _, guard := range []bool{false, true} {
		operator.GrillSet("ready+gen", true, guard, true, true)
		pool := dbtest.FreshPool(t)
		name := strings.Repeat("n", 129)
		u := &pgmqttv1alpha1.User{ObjectMeta: metav1.ObjectMeta{Namespace: "mqtt", Name: name, UID: "uid-long"}}
		r, cli := newTestReconciler(t, pool, u)
		var res, err = reconcileUser(r, "mqtt", name)
		for i := 0; i < 2; i++ {
			res, err = reconcileUser(r, "mqtt", name)
		}
		c := readyCondition(getUser(t, cli, "mqtt", name))
		var sec corev1.Secret
		secErr := cli.Get(context.Background(), types.NamespacedName{Namespace: "mqtt", Name: name + "-mqtt-credentials"}, &sec)
		t.Logf("guard=%v: rows=%d secret exists=%v Ready=%s/%s msg=%q result=%+v err=%v (fake client does not enforce the CRD's maxLength)",
			guard, countUsers(t, pool, name), secErr == nil, c.Status, c.Reason, c.Message, res, err)
		if guard && (countUsers(t, pool, name) != 0 || c.Status != metav1.ConditionFalse || err != nil) {
			t.Errorf("guard should refuse quietly")
		}
	}
}

// #65: rotation to a password over 72 bytes whose first 72 match.
func TestGrill_LongPasswordRotation(t *testing.T) {
	p72 := strings.Repeat("x", 72)
	for _, guard := range []bool{false, true} {
		operator.GrillSet("ready+gen", true, true, guard, true)
		pool := dbtest.FreshPool(t)
		r, cli := newTestReconciler(t, pool, byoUser("mqtt", "u", "creds"), passwordSecret("mqtt", "creds", p72))
		settle(t, r, "mqtt", "u")
		ctx := context.Background()
		var cur corev1.Secret
		if err := cli.Get(ctx, types.NamespacedName{Namespace: "mqtt", Name: "creds"}, &cur); err != nil {
			t.Fatal(err)
		}
		cur.Data["password"] = []byte(p72 + "-rotated-tail")
		if err := cli.Update(ctx, &cur); err != nil {
			t.Fatal(err)
		}
		_, err := reconcileUser(r, "mqtt", "u")
		c := readyCondition(getUser(t, cli, "mqtt", "u"))
		t.Logf("guard=%v: Ready=%s/%s msg=%q err=%v; row verifies: 72-byte prefix=%v, prefix+other tail=%v",
			guard, c.Status, c.Reason, c.Message, err,
			verifies(t, pool, "u", p72), verifies(t, pool, "u", p72+"anything"))
		if guard && c.Status != metav1.ConditionFalse {
			t.Errorf("guard should report the long password")
		}
	}
}

// #65: userinfo escaping in generated URIs for a hand-set password.
func TestGrill_URIEscaping(t *testing.T) {
	for _, pw := range []string{"p@ss:w/rd", "a b%c#d?e", "plain-Base64_url", "ünï:cödé@"} {
		for _, fix := range []bool{false, true} {
			operator.GrillSet("ready+gen", true, true, true, fix)
			pool := dbtest.FreshPool(t)
			u := &pgmqttv1alpha1.User{ObjectMeta: metav1.ObjectMeta{Namespace: "mqtt", Name: "u", UID: "uid-u"}}
			seed := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Namespace: "mqtt", Name: "u-mqtt-credentials"},
				Data:       map[string][]byte{"password": []byte(pw)},
			}
			r, cli := newTestReconciler(t, pool, u, seed)
			settle(t, r, "mqtt", "u")
			var sec corev1.Secret
			if err := cli.Get(context.Background(), types.NamespacedName{Namespace: "mqtt", Name: "u-mqtt-credentials"}, &sec); err != nil {
				t.Fatal(err)
			}
			uri := string(sec.Data["uri"])
			parsed, err := url.Parse(uri)
			got, host := "", ""
			if err == nil {
				got, _ = parsed.User.Password()
				host = parsed.Host
			}
			t.Logf("fix=%v pw=%q uri=%q parse err=%v roundtrip=%v host=%q owner refs=%d", fix, pw, uri, err, got == pw, host, len(sec.OwnerReferences))
			if fix && (err != nil || got != pw || host != "pgmqtt:1883") {
				t.Errorf("fixed URI does not round-trip")
			}
		}
	}
}
