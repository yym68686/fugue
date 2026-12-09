package declarativerelease

import (
	"bytes"
	"fugue/internal/testkit"
	"os"
	"reflect"
	"testing"
)

func TestAPIReleaseOwnsDNSReceiptReplaySource(t *testing.T) {
	raw, err := os.ReadFile("../../deploy/releases/components.json")
	mustNoErr(t, err)
	registry, err := DecodeRegistry(bytes.NewReader(raw))
	mustNoErr(t, err)
	// The API replays the DNS executor's actual decisions before admitting
	// quality evidence. A shared algorithm correction must be publishable
	// through the API lane with its own explicit intent and predecessor fence.
	path := "internal/dnsserver/platform_serving_wire.go"
	plan, err := BuildPlan(registry, testSHA1, testSHA2, []string{
		path, "deploy/releases/api/intent.json",
	})
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(plan.Releases) != 1 || plan.Releases[0].ComponentID != "api" ||
		!reflect.DeepEqual(plan.Releases[0].ChangedPaths, []string{path})), "DNS replay dependency is absent from the API release: %+v", plan.Releases)
}
