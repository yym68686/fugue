package entryfailover

import (
	"context"
	"testing"

	"fugue/internal/testkit"
	"github.com/getkin/kin-openapi/openapi3"
)

func TestIndependentExecutorOpenAPIContract(t *testing.T) {
	doc := testkit.Must(openapi3.NewLoader().LoadFromFile("../../contracts/entry-failover.openapi.yaml"))(t)
	testkit.NoErr(t, doc.Validate(context.Background()))
	testkit.Requiref(t, doc.Paths.Len() == 7, "unexpected executor management surface: %d", doc.Paths.Len())
}
