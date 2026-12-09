package api

import (
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestImportConfigurationBaselineRedactsSecrets(t *testing.T) {
	spec := &model.AppSpec{Env: map[string]string{"TOKEN": "sensitive-value"}, Files: []model.AppFile{{Path: "/config", Content: "private-content", Secret: true}}}
	op := model.Operation{ConfigBaseSpec: spec}
	redacted := sanitizeOperationForAPI(op)
	testkit.Require(t, !(redacted.ConfigBaseSpec == nil || redacted.ConfigBaseSpec.Env["TOKEN"] == "sensitive-value" || redacted.ConfigBaseSpec.Files[0].Content == "private-content"), "configuration baseline leaked a secret")
	testkit.Require(t, !(op.ConfigBaseSpec.Env["TOKEN"] != "sensitive-value" || op.ConfigBaseSpec.Files[0].Content != "private-content"), "redaction mutated the stored baseline")
}
