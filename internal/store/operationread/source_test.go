package operationread

import (
	"encoding/json"
	"reflect"
	"testing"

	"fugue/internal/model"
)

func TestImportConfigBasePersistsWithSourceEnvelope(t *testing.T) {
	want := model.AppSpec{Image: "registry.example/app:old", Env: map[string]string{"CONFIG": "value"}}
	model.ApplyAppSpecDefaults(&want)
	raw, err := MarshalOperationSource(model.Operation{ConfigBaseSpec: &want, DesiredSource: &model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: "new"}})
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeConfigBase(raw)
	if err != nil || !reflect.DeepEqual(got, &want) {
		t.Fatalf("baseline roundtrip: %+v %v", got, err)
	}
	source, _, err := DecodeOperationSource(raw)
	if err != nil || source.ImageRef != "new" {
		t.Fatal("baseline changed source decoding")
	}
	legacy, _ := json.Marshal(model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: "old"})
	if got, err := DecodeConfigBase(legacy); err != nil || got != nil {
		t.Fatal("legacy source fabricated a baseline")
	}
}
