package entryfailover

import (
	"context"
	"testing"

	"fugue/internal/testkit"
	"github.com/getkin/kin-openapi/openapi3"
)

func TestIndependentExecutorOpenAPIContract(t *testing.T) {
	doc, err := openapi3.NewLoader().LoadFromFile("../../contracts/entry-failover.openapi.yaml")
	testkit.NoErr(t, err)
	testkit.NoErr(t, doc.Validate(context.Background()))
	if doc.Paths.Len() != 7 {
		t.Fatalf("unexpected executor management surface: %d", doc.Paths.Len())
	}
}
