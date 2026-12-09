package declarativerelease

import (
	"bytes"
	"fugue/internal/testkit"
	"os"
	"reflect"
	"testing"
)

func TestAPIReleaseOwnsDNSReceiptReplaySource(t *testing.T) {
	raw := testkit.Must(os.ReadFile("../../deploy/releases/components.json"))(t)
	registry := testkit.Must(DecodeRegistry(bytes.NewReader(raw)))(t)
	// The API replays the DNS executor's actual decisions before admitting
	// quality evidence. A shared algorithm correction must be publishable
	// through the API lane with its own explicit intent and predecessor fence.
	path := "internal/dnsserver/platform_serving_wire.go"
	plan := testkit.Must(BuildPlan(registry, testSHA1, testSHA2, []string{path, "deploy/releases/api/intent.json"}))(t)
	testkit.Requiref(t, !(len(plan.Releases) != 1 || plan.Releases[0].ComponentID != "api" ||
		!reflect.DeepEqual(plan.Releases[0].ChangedPaths, []string{path})), "DNS replay dependency is absent from the API release: %+v", plan.Releases)
}
