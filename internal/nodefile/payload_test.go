package nodefile

import "testing"

func TestWritePayloadBindsBytesAndMutationOptions(t *testing.T) {
	body := []byte("fixture")
	binding, err := DescribeWrite(body, 0640, true)
	if err != nil || ValidateWrite(binding, body, 0640, true) != nil {
		t.Fatal("exact bound write was refused", err)
	}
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
		if ValidateWrite(binding, tc.data, tc.mode, tc.parents) == nil {
			t.Fatal("changed file mutation payload passed validation")
		}
	}
	empty, err := DescribeWrite(nil, 0600, false)
	if err != nil || ValidateWrite(empty, nil, 0600, false) != nil || ValidateWrite(WritePayload{}, nil, 0600, false) == nil {
		t.Fatal("empty write did not require its own exact grant")
	}
}
