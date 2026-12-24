package reconciler

import (
	"context"
	"testing"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/krateo-platformops/provider-runtime/pkg/resource"
	"github.com/krateo-platformops/provider-runtime/pkg/resource/fake"
	"github.com/krateo-platformops/provider-runtime/pkg/test"
)

// pkg/test.MockClient is public and consumers use it with only the functions
// their test needs. A write of the library goes to its MockUpdate as it did
// before: with no scheme there is no conversion to make.
func TestAPartlySetMockClientStillTakesACreatePass(t *testing.T) {
	for name, mk := range map[string]func(get test.MockGetFn, upd test.MockUpdateFn, st test.MockSubResourceUpdateFn) *test.MockClient{
		"a struct literal": func(get test.MockGetFn, upd test.MockUpdateFn, st test.MockSubResourceUpdateFn) *test.MockClient {
			return &test.MockClient{MockGet: get, MockUpdate: upd, MockStatusUpdate: st}
		},
		"NewMockClient": func(get test.MockGetFn, upd test.MockUpdateFn, st test.MockSubResourceUpdateFn) *test.MockClient {
			c := test.NewMockClient()
			c.MockGet, c.MockUpdate, c.MockStatusUpdate = get, upd, st
			return c
		},
	} {
		t.Run(name, func(t *testing.T) {
			var updates, statuses int
			get := func(_ context.Context, key client.ObjectKey, obj client.Object) error {
				w := obj.(*Widget)
				w.Name, w.Namespace, w.UID, w.ResourceVersion = key.Name, key.Namespace, types.UID("u"), "1"
				return nil
			}
			upd := func(_ context.Context, obj client.Object, _ ...client.UpdateOption) error {
				if _, ok := obj.(*Widget); !ok {
					t.Errorf("Update got %T: the write must stay typed with no scheme", obj)
				}
				updates++
				return nil
			}
			st := func(_ context.Context, _ client.Object, _ ...client.SubResourceUpdateOption) error {
				statuses++
				return nil
			}
			c := mk(get, upd, st)
			p := nwProvider()
			p.exists = func(*Widget) bool { return false }
			r := NewReconciler(&fake.Manager{Client: c, Scheme: widgetScheme()}, resource.ManagedKind(widgetGVK), WithExternalConnecter(p))
			if _, err := r.Reconcile(context.Background(), reqFor("w")); err != nil {
				t.Fatal(err)
			}
			// finalizer, create-pending, the critical annotations; then the status
			if updates < 3 || statuses != 1 {
				t.Errorf("%d updates, %d status updates", updates, statuses)
			}
		})
	}
}
