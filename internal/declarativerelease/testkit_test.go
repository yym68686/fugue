package declarativerelease

import "testing"
import "fugue/internal/testkit"

func mustNoErr(t testing.TB, err error) {
	t.Helper()
	testkit.Require(t, err == nil, err)
}
