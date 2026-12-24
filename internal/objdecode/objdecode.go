// Package objdecode makes a typed object what the typed client leaves in it
// after a write: the one place where UpdateKeepingUnknownFields and the
// critical-annotation updater put the API server's answer into the caller's
// object.
package objdecode

import (
	"fmt"
	"reflect"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8sjson "k8s.io/apimachinery/pkg/util/json"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// ReplaceWith makes the object dst points to what u holds and nothing else: u
// is decoded into a NEW object of dst's type (case-sensitive, integers kept)
// that replaces dst's content completely, so a field dst held and u lacks is
// gone, and so is a field no decoder reaches (tagged json:"-", unexported). This
// is what the typed client leaves in the object after a write: controller-runtime
// builds its REST clients with a decoder that zeroes the target before decoding
// (pkg/client/apiutil/apimachinery.go, targetZeroingDecoder, v0.25.2), so the
// answer is the whole object. A typed dst has no type metadata afterwards. An
// error leaves dst as it was (the typed client leaves it zeroed).
func ReplaceWith(dst client.Object, u *unstructured.Unstructured) error {
	d := reflect.ValueOf(dst)
	if d.Kind() != reflect.Pointer || d.IsNil() {
		return fmt.Errorf("cannot take a decoded object over %T", dst)
	}
	fresh, ok := reflect.New(d.Elem().Type()).Interface().(client.Object)
	if !ok {
		return fmt.Errorf("cannot make a new %T", dst)
	}
	data, err := u.MarshalJSON()
	if err != nil {
		return err
	}
	if err := k8sjson.Unmarshal(data, fresh); err != nil {
		return err
	}
	if _, isU := fresh.(*unstructured.Unstructured); !isU {
		fresh.GetObjectKind().SetGroupVersionKind(schema.GroupVersionKind{})
	}
	d.Elem().Set(reflect.ValueOf(fresh).Elem())
	return nil
}
