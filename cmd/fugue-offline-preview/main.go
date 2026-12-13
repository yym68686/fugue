// Command fugue-offline-preview evaluates one bounded local observation.
// It reads no configuration files, credentials, system clock or live state.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"time"

	"fugue/internal/platformproducer"
)

func preview(r io.Reader, w io.Writer) error {
	const maxInput = 2 << 20
	data, err := io.ReadAll(io.LimitReader(r, maxInput+1))
	if err != nil || len(data) > maxInput {
		return fmt.Errorf("invalid or oversized offline preview")
	}
	var input struct {
		Holds        []platformproducer.OfflineEdge                `json:"holds"`
		Observations []platformproducer.OfflineRecoveryObservation `json:"observations"`
		At           time.Time                                     `json:"captured_at"`
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&input) != nil || decoder.Decode(new(any)) != io.EOF || input.Holds == nil {
		return fmt.Errorf("expected one typed offline recovery preview")
	}
	result, err := platformproducer.PreviewOfflineRecovery(input.Holds, input.Observations, input.At)
	if err != nil {
		return err
	}
	return json.NewEncoder(w).Encode(result)
}
func main() {
	if err := preview(os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
