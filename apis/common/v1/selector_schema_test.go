package v1

import (
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"reflect"
	"strings"
	"testing"
)

// The selectors are the types a CRD embeds to point at a key of a Secret or
// a ConfigMap. Their wire form is a contract with every stored object and
// every manifest, and their field comments become the help text a form shows
// for the field. These tests pin both: the JSON must not move, and the
// comments must say what to fill in.

type selectorCase struct {
	typeName string
	newValue func() any
	json     string // fixed example, in the field order of the type
	required []string
	docs     map[string]string // Go field name -> doc comment
}

func selectorCases() []selectorCase {
	return []selectorCase{
		{
			typeName: "SecretKeySelector",
			newValue: func() any { return &SecretKeySelector{} },
			json:     `{"name":"creds","namespace":"team-a","key":"token"}`,
			required: []string{"name", "namespace", "key"},
			docs: map[string]string{
				"Name":      "Name of the Secret.",
				"Namespace": "Namespace of the Secret.",
				"Key":       "The key inside the Secret.",
			},
		},
		{
			typeName: "ConfigMapKeySelector",
			newValue: func() any { return &ConfigMapKeySelector{} },
			json:     `{"name":"settings","namespace":"team-a","key":"endpoint"}`,
			required: []string{"name", "namespace", "key"},
			docs: map[string]string{
				"Name":      "Name of the ConfigMap.",
				"Namespace": "Namespace of the ConfigMap.",
				"Key":       "The key inside the ConfigMap.",
			},
		},
	}
}

// The JSON of both selectors is the one they had when they embedded
// Reference: the same three keys, in the same order, and a round trip gives
// back the same bytes. Fails if a json tag changes (a renamed key), if a
// field is reordered, or if a field is made omitempty or dropped.
func TestSelectorsKeepTheirJSON(t *testing.T) {
	for _, c := range selectorCases() {
		t.Run(c.typeName, func(t *testing.T) {
			v := c.newValue()
			if err := json.Unmarshal([]byte(c.json), v); err != nil {
				t.Fatalf("unmarshal %s: %v", c.json, err)
			}
			got, err := json.Marshal(v)
			if err != nil {
				t.Fatal(err)
			}
			if string(got) != c.json {
				t.Fatalf("marshal = %s, want %s", got, c.json)
			}
			// Nothing is inlined under a different key: an embedded struct
			// without the inline tag would nest, and fail here.
			var m map[string]any
			if err := json.Unmarshal(got, &m); err != nil {
				t.Fatal(err)
			}
			if len(m) != 3 {
				t.Fatalf("keys = %v, want exactly name, namespace and key", m)
			}
		})
	}
}

// The three fields are required: none has omitempty or omitzero, which is
// what makes controller-gen list them under "required". Fails if a tag gains
// ",omitempty", ",omitzero" or "+optional"-style handling through a pointer
// type, or if a field is added or removed.
func TestSelectorsKeepTheirRequiredFields(t *testing.T) {
	for _, c := range selectorCases() {
		t.Run(c.typeName, func(t *testing.T) {
			rt := reflect.TypeOf(c.newValue()).Elem()
			var got []string
			for i := 0; i < rt.NumField(); i++ {
				f := rt.Field(i)
				if f.Anonymous {
					t.Fatalf("field %s is embedded; the selector must declare its own fields", f.Name)
				}
				if f.Type.Kind() != reflect.String {
					t.Errorf("field %s is %s, want string", f.Name, f.Type)
				}
				tag := f.Tag.Get("json")
				name, opts, _ := strings.Cut(tag, ",")
				if opts != "" {
					t.Errorf("field %s: json tag %q has options %q, so it is not required", f.Name, tag, opts)
				}
				got = append(got, name)
			}
			if !reflect.DeepEqual(got, c.required) {
				t.Fatalf("json fields = %v, want %v (in this order)", got, c.required)
			}
		})
	}
}

// The doc comments are what a portal shows as help text. Fails if any of the
// six texts is edited, or if a field loses its own comment and so falls back
// to a general text such as "Name of the referenced object.".
func TestSelectorsDescribeWhatToFillIn(t *testing.T) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "resource.go", nil, parser.ParseComments)
	if err != nil {
		t.Fatal(err)
	}
	structs := map[string]*ast.StructType{}
	for _, d := range file.Decls {
		gd, ok := d.(*ast.GenDecl)
		if !ok {
			continue
		}
		for _, sp := range gd.Specs {
			if ts, ok := sp.(*ast.TypeSpec); ok {
				if st, ok := ts.Type.(*ast.StructType); ok {
					structs[ts.Name.Name] = st
				}
			}
		}
	}

	for _, c := range selectorCases() {
		t.Run(c.typeName, func(t *testing.T) {
			st, ok := structs[c.typeName]
			if !ok {
				t.Fatalf("type %s not found in resource.go", c.typeName)
			}
			seen := map[string]string{}
			for _, f := range st.Fields.List {
				for _, n := range f.Names {
					seen[n.Name] = strings.TrimSpace(f.Doc.Text())
				}
			}
			for field, want := range c.docs {
				if got := seen[field]; got != want {
					t.Errorf("%s.%s doc = %q, want %q", c.typeName, field, got, want)
				}
			}
		})
	}
}

// Reference keeps its general texts: other types share it.
func TestReferenceKeepsItsGeneralDescriptions(t *testing.T) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "resource.go", nil, parser.ParseComments)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"Name":      "Name of the referenced object.",
		"Namespace": "Namespace of the referenced object.",
	}
	found := false
	ast.Inspect(file, func(n ast.Node) bool {
		ts, ok := n.(*ast.TypeSpec)
		if !ok || ts.Name.Name != "Reference" {
			return true
		}
		found = true
		for _, f := range ts.Type.(*ast.StructType).Fields.List {
			for _, name := range f.Names {
				if got := strings.TrimSpace(f.Doc.Text()); got != want[name.Name] {
					t.Errorf("Reference.%s doc = %q, want %q", name.Name, got, want[name.Name])
				}
			}
		}
		return false
	})
	if !found {
		t.Fatal("type Reference not found")
	}
}
