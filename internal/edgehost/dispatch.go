package edgehost

import (
	"errors"
	"io"

	contract "fugue/internal/staticedgecontract"
)

// Fleet can send only a signed operation, never a package, environment,
// shell command, file name, verification key or systemd arguments.
type Command struct {
	Action     string      `json:"action"`
	Role       string      `json:"role"`
	Machine    string      `json:"machine"`
	Release    *Release    `json:"release,omitempty"`
	Withdrawal *Withdrawal `json:"withdrawal,omitempty"`
	Evidence   *Evidence   `json:"evidence,omitempty"`
}

func DecodeCommand(r io.Reader) (Command, error) {
	var c Command
	raw, err := io.ReadAll(io.LimitReader(r, (128<<10)+1))
	if err != nil || len(raw) > 128<<10 || contract.StrictJSON(raw, &c) != nil || c.Machine == "" || c.Role != "edge" && c.Role != "dns" {
		return Command{}, errors.New("invalid host operation")
	}
	switch c.Action {
	case "observe":
		if c.Release == nil && c.Evidence == nil && c.Withdrawal == nil {
			return c, nil
		}
	case "resolve":
		if c.Release == nil && c.Evidence != nil && c.Withdrawal == nil {
			return c, nil
		}
	case "stage", "plan", "apply":
		if c.Release != nil && c.Release.Role == c.Role && c.Release.Machine == c.Machine && c.Evidence == nil &&
			(c.Action == "stage") == (c.Withdrawal == nil) {
			return c, nil
		}
	}
	return Command{}, errors.New("unsupported action or ambiguous input")
}
