package inputarchive

import (
	"encoding/base64"
	"fugue/internal/testkit"
	"testing"
)

func TestPodTokenAudienceCannotBeInferredFromReviewIntersection(t *testing.T) {
	for _, tc := range []struct {
		payload string
		valid   bool
	}{
		{`{"aud":["dedicated"],"other":{"bound":"identity"}}`, true},
		{`{"aud":["dedicated","reader"]}`, false},
		{`{"aud":["reader"],"aud":["dedicated"]}`, false},
		{`{"aud":["dedicated","reader"],"Aud":["dedicated"]}`, false},
		{`{"Aud":["dedicated"]}`, false},
		{`{"aud":"dedicated"}`, false},
		{`{"aud":[]}`, false},
		{`{"aud":["reader"]}`, false},
	} {
		token := "eyJhbGciOiJFUzI1NiJ9." + base64.RawURLEncoding.EncodeToString([]byte(tc.payload)) + ".c2ln"
		testkit.Require(t, PodTokenHasExclusiveAudience(token, "dedicated") == tc.valid, tc.payload)
	}
}
