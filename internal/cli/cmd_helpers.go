package cli

import (
	"fmt"
	"github.com/spf13/cobra"
	"io"
	"strings"
	"text/tabwriter"
)

func newGroupCmd(use, short string, aliases []string, children ...*cobra.Command) *cobra.Command {
	cmd := &cobra.Command{Use: use, Aliases: aliases, Short: short}
	cmd.AddCommand(children...)
	return cmd
}

func newClientZeroArgCmd[T any](c *CLI, use, short string, aliases []string, args cobra.PositionalArgs, fetch func(*Client) (T, error), wrapKey string, render func(io.Writer, T) error) *cobra.Command {
	return newClientQueryCmd(c, use, short, aliases, args, func(cl *Client, _ []string) (T, error) { return fetch(cl) }, wrapKey, render)
}

func newClientOneArgCmd[T any](c *CLI, use, short string, aliases []string, args cobra.PositionalArgs, trim bool, fetch func(*Client, string) (T, error), wrapKey string, render func(io.Writer, T) error) *cobra.Command {
	return newClientQueryCmd(c, use, short, aliases, args, func(cl *Client, a []string) (T, error) {
		arg := a[0]
		if trim {
			arg = strings.TrimSpace(arg)
		}
		return fetch(cl, arg)
	}, wrapKey, render)
}

func newClientQueryCmd[T any](c *CLI, use, short string, aliases []string, args cobra.PositionalArgs, fetch func(*Client, []string) (T, error), wrapKey string, render func(io.Writer, T) error) *cobra.Command {
	return &cobra.Command{
		Use: use, Aliases: aliases, Short: short, Args: args,
		RunE: c.runWithClient(func(cmd *cobra.Command, a []string, client *Client) error {
			val, err := fetch(client, a)
			if err != nil {
				return err
			}
			var payload any = val
			if wrapKey != "" {
				payload = map[string]any{wrapKey: val}
			}
			return c.renderJSONOr(payload, func() error { return render(c.stdout, val) })
		}),
	}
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

func (ew *errWriter) Write(p []byte) (int, error) {
	if ew.err != nil {
		return 0, ew.err
	}
	n, err := ew.w.Write(p)
	ew.err = err
	return n, err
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

func (ew *errWriter) Do(err error) {
	if ew.err == nil && err != nil {
		ew.err = err
	}
}

func (ew *errWriter) KV(key, value string) {
	if ew.err != nil || strings.TrimSpace(key) == "" {
		return
	}
	_, ew.err = fmt.Fprintf(ew.w, "%s=%s\n", key, value)
}

func (ew *errWriter) KVIf(cond bool, key, value string) {
	if cond {
		ew.KV(key, value)
	}
}

func (ew *errWriter) KVNonEmpty(key, value string) {
	if strings.TrimSpace(value) != "" {
		ew.KV(key, value)
	}
}

func (ew *errWriter) KVs(kv ...string) {
	if ew.err != nil {
		return
	}
	if len(kv)%2 != 0 {
		ew.err = fmt.Errorf("expected key/value pairs, got %d arguments", len(kv))
		return
	}
	for i := 0; i < len(kv); i += 2 {
		ew.KV(kv[i], kv[i+1])
	}
}

func writeKVs(w io.Writer, kv ...string) error {
	return writeOut(w, func(out *errWriter) { out.KVs(kv...) })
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

func appendIf[T any](dst *[]T, cond bool, vals ...T) {
	if cond {
		*dst = append(*dst, vals...)
	}
}
