package cli

import (
	"bytes"
	"fugue/internal/testkit"
	"strings"
	"testing"
)

func TestDocumentedCommandExamplesParseWithoutExecution(t *testing.T) {
	t.Parallel()
	root := newCLI(&bytes.Buffer{}, &bytes.Buffer{}).newRootCommand()
	seen := map[string]bool{}
	for _, entry := range commandCatalog(root, false) {
		for _, line := range strings.Split(entry.Example, "\n") {
			line = strings.TrimSpace(line)
			if !strings.HasPrefix(line, "fugue ") || strings.ContainsAny(line, "|;&\n") || strings.HasSuffix(line, "\\") || strings.Contains(line, "$ ") {
				continue
			}
			if seen[line] {
				continue
			}
			seen[line] = true
			t.Run(entry.Path+"/"+line, func(t *testing.T) {
				words := shellWordPattern.FindAllString(strings.TrimPrefix(line, "fugue "), -1)
				for i := range words {
					words[i] = strings.Trim(words[i], "\"'")
				}
				commandRoot := newCLI(&bytes.Buffer{}, &bytes.Buffer{}).newRootCommand()
				cmd, remaining := testkit.Must2(commandRoot.Find(words))(t)
				testkit.NoErr(t, cmd.ParseFlags(remaining))
				testkit.NoErr(t, cmd.ValidateArgs(cmd.Flags().Args()))
				testkit.NoErr(t, cmd.ValidateRequiredFlags())
			})
		}
	}
	testkit.Requiref(t, len(seen) >= 250, "only %d parsed examples", len(seen))
}
