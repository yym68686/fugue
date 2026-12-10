package cli

import (
	"fmt"
	"io"
	"text/tabwriter"

	"github.com/spf13/cobra"
)

func newGroupCmd(use, short string, aliases []string, children ...*cobra.Command) *cobra.Command {
	cmd := &cobra.Command{Use: use, Aliases: aliases, Short: short}
	cmd.AddCommand(children...)
	return cmd
}

func (c *CLI) renderJSONOr(payload any, render func() error) error {
	if c.wantsJSON() {
		return c.writeJSON(payload)
	}
	return render()
}

type errWriter struct {
	w   io.Writer
	err error
}

func (ew *errWriter) Printf(format string, args ...any) {
	if ew.err != nil {
		return
	}
	_, ew.err = fmt.Fprintf(ew.w, format, args...)
}

func (ew *errWriter) Println(args ...any) {
	if ew.err != nil {
		return
	}
	_, ew.err = fmt.Fprintln(ew.w, args...)
}

func writeTabTable(w io.Writer, header string, fn func(tw *errWriter)) error {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	ew := &errWriter{w: tw}
	if header != "" {
		ew.Println(header)
	}
	fn(ew)
	if ew.err != nil {
		return ew.err
	}
	return tw.Flush()
}

func writeOut(w io.Writer, fn func(out *errWriter)) error {
	ew := &errWriter{w: w}
	fn(ew)
	return ew.err
}
