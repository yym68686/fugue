package store

import (
	"reflect"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestImageAppSetSQLRetainsTenantPredicate(t *testing.T) {
	clauses, args := imageFilterClauses(normalizeImageFilter(model.ImageFilter{TenantID: "tenant", AppIDs: []string{" b ", "a", "b"}}))
	testkit.Requiref(t, !(!reflect.DeepEqual(clauses, []string{"tenant_id = $1", "app_id IN ($2, $3)"}) || !reflect.DeepEqual(args, []any{"tenant", "a", "b"})), "query predicates changed: %v %v", clauses, args)
}
