package test

import (
	"context"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/krateo-platformops/provider-runtime/internal/objdecode"
)

// TypedStatusWrites wraps a controller-runtime fake client so that a status
// write of an *unstructured.Unstructured reaches it as the Go type the scheme
// knows for the kind, and the answer goes back into the unstructured object.
//
// Why: on a status update, for a kind given to WithStatusSubresource, the fake
// client rebuilds the object it is sent from the stored one. If the stored
// object is typed and has no TypeMeta (a struct literal given to WithObjects, or
// to Create with client-go's tracker, or the result of a typed Update),
// apiVersion and kind are gone, the fake client cannot convert the object to the
// Go type, stores it as unstructured, and a later typed List fails with "can't assign or convert
// unstructured.Unstructured into <Kind>". Setting the TypeMeta of fixtures does
// not prevent it, since a typed Update removes it again. Measured with
// controller-runtime v0.25.2; a real API server is not affected as far as the
// code shows.
//
// What changes: only a status Update of an unstructured object whose kind the
// scheme knows as a Go type, without the SubResourceBody option (a call with
// it goes through unchanged: the fake client writes the body, not the
// object). The object is decoded into the Go type as UpdateKeepingUnknownFields
// does, written with the inner client, and its content, the new
// resourceVersion included, is put back into the unstructured object. Status
// fields the Go type doesn't know are dropped, as the fake client's own
// conversion drops them. An error from the inner client, a conflict or a
// NotFound, comes back as it is and the unstructured object is left as it was.
// Everything else goes through unchanged: other subresources, typed objects,
// kinds the scheme doesn't know or knows only as unstructured.
//
// Put it directly around the fake client and your own interceptor.Funcs
// outside it, so that they see the unstructured object:
//
//	base := fake.NewClientBuilder().WithScheme(s).WithStatusSubresource(&T{}).Build()
//	c := interceptor.NewClient(test.TypedStatusWrites(base), yourFuncs)
//
// Funcs given to the builder with WithInterceptorFuncs sit inside the fake
// client and would get the Go type.
func TypedStatusWrites(c client.WithWatch) client.WithWatch {
	return interceptor.NewClient(c, interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, inner client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			u, ok := obj.(*unstructured.Unstructured)
			if !ok || sub != "status" || (&client.SubResourceUpdateOptions{}).ApplyOptions(opts).SubResourceBody != nil {
				return inner.SubResource(sub).Update(ctx, obj, opts...)
			}
			gvk := u.GroupVersionKind()
			s := inner.Scheme()
			if s == nil || !s.Recognizes(gvk) {
				return inner.SubResource(sub).Update(ctx, obj, opts...)
			}
			o, err := s.New(gvk)
			if err != nil {
				return inner.SubResource(sub).Update(ctx, obj, opts...)
			}
			typed, isObject := o.(client.Object)
			if _, isU := o.(runtime.Unstructured); !isObject || isU {
				return inner.SubResource(sub).Update(ctx, obj, opts...)
			}
			if err := objdecode.ReplaceWith(typed, u); err != nil {
				return err
			}
			if err := inner.SubResource(sub).Update(ctx, typed, opts...); err != nil {
				return err
			}
			m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(typed)
			if err != nil {
				return err
			}
			u.Object = m
			u.SetGroupVersionKind(gvk)
			return nil
		},
	})
}
