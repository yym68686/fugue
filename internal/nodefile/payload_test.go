package nodefile

import "testing"
import "fugue/internal/testkit"

func TestWritePayloadBindsBytesAndMutationOptions(t *testing.T) {
	body := []byte("fixture")
	binding, err := DescribeWrite(body, 0640, true)
	testkit.Require(t, !(err != nil || ValidateWrite(binding, body, 0640, true) != nil), "exact bound write was refused", err)
	for _, tc := range []struct {
		data    []byte
		mode    uint32
		parents bool
	}{
		{[]byte("changed"), 0640, true},
		{body, 0660, true},
		{body, 0640, false},
		{body, 04640, true},
		{make([]byte, MaxWriteBytes+1), 0640, true},
	} {
		testkit.Require(t, ValidateWrite(binding, tc.data, tc.mode, tc.parents) != nil, "changed file mutation payload passed validation")
	}
	empty, err := DescribeWrite(nil, 0600, false)
	testkit.Require(t, !(err != nil || ValidateWrite(empty, nil, 0600, false) != nil || ValidateWrite(WritePayload{}, nil, 0600, false) == nil), "empty write did not require its own exact grant")
}
