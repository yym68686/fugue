package platformconfig_test

import (
	"encoding/json"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/testfixture/celldns"
	"fugue/internal/testkit"
	"reflect"
	"testing"
)

func TestDNSArtifactDecoderPreservesCellPlanRequirements(t *testing.T) {
	compiled := celldns.Compile(t, celldns.Request(t))
	artifact := compiled.DNSArtifact
	payload := testkit.Must(platformconfig.DecodeDNSArtifact(artifact))(t)
	var expected platformconfig.DNSReadinessPlan
	raw := testkit.Must(json.Marshal(artifact.Content["readiness_plan"]))(t)
	testkit.NoErr(t, json.Unmarshal(raw, &expected))
	testkit.Require(t, !(!reflect.DeepEqual(payload.ReadinessPlan, &expected) || payload.Policy.PublicationRole != platformconfig.PublicationRoleCellDNS || len(payload.CellRoutePublications) != 2), "decoded Cell publication changed requirements")
	raw = testkit.Must(json.Marshal(artifact))(t)
	var changed model.PlatformArtifact
	testkit.NoErr(t, json.Unmarshal(raw, &changed))
	plan := changed.Content["readiness_plan"].(map[string]any)
	plan["probes"].([]any)[0].(map[string]any)["route_digest"] = "sha256:0000000000000000000000000000000000000000000000000000000000000000"
	testkit.Require(t, platformconfig.ValidateDNSCellPlan(changed) != nil, "fixture mutation did not change bound Cell requirements")
	testkit.WantErr(t, testkit.Err(platformconfig.DecodeDNSArtifact(changed)), "combined decoder skipped Cell plan validation")
}
