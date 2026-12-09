package staticedgecontract

import (
	"context"
	"testing"

	"fugue/internal/testkit"
	"github.com/getkin/kin-openapi/openapi3"
)

func TestStaticEdgeOpenAPIContract(t *testing.T) {
	l := openapi3.NewLoader()
	l.IsExternalRefsAllowed = true
	doc, e := l.LoadFromFile("../../contracts/static-edge-management.openapi.yaml")
	testkit.Require(t, e == nil, e)
	if e = doc.Validate(context.Background()); e != nil {
		t.Fatal(e)
	}
	ops := doc.Components.Schemas["Request"].Value.Properties["operation"].Value.Enum
	for _, op := range ops {
		testkit.Require(t, OperationAllowed(op.(string)), "contract operation absent", op)
	}
	testkit.Require(t, doc.Paths.Len() == 1, "unexpected management surface")
}
