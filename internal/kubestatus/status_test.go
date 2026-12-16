package kubestatus

import (
	"fmt"
	"testing"
)

func TestInvalidFieldsUseOnlyTheMatchingStatus(t *testing.T) {
	for _, message := range []string{"", "spec.selector immutable", "应用配置不匹配"} {
		body := []byte(fmt.Sprintf(`{"kind":"Status","apiVersion":"v1","status":"Failure","code":422,"reason":"Invalid","message":%q,"details":{"group":"apps","kind":"Deployment","name":"unit","causes":[{"field":"spec.selector","reason":"FieldValueInvalid"}]}}`, message))
		err := fmt.Errorf("wrapped: %w", Request("PATCH", "/deployment?fieldManager=owner", 422, body))
		if fields := InvalidFields(err, "PATCH", "/deployment", "apps", "Deployment", "unit"); len(fields) != 1 || fields[0].Field != "spec.selector" {
			t.Fatal(fields)
		}
		for _, input := range []error{Request("GET", "/deployment", 422, body), Request("PATCH", "/other", 422, body), Request("PATCH", "/deployment", 403, body), New(422, err)} {
			if fields := InvalidFields(input, "PATCH", "/deployment", "apps", "Deployment", "unit"); len(fields) > 0 {
				t.Fatalf("mismatched error granted recovery: %v", input)
			}
		}
	}
}
