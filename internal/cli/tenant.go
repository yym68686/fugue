package cli

import (
	"github.com/spf13/cobra"
	"strings"
)

func (c *CLI) newTenantCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:     "tenant",
		Aliases: []string{"tenants"},
		Short:   "Inspect visible tenants and workspace contexts",
		Long: strings.TrimSpace(`
Use tenant commands to answer "which workspace can this key see?" without
dropping down to raw API requests.

Normal deploy and create flows still auto-select the tenant when your key only
sees one visible tenant.
`),
	}
	cmd.AddCommand(
		c.newTenantListCommand(),
	)
	return cmd
}

func (c *CLI) newTenantListCommand() *cobra.Command {
	return newClientZeroArgCmd(c, "ls", "List visible tenants", []string{"list"}, nil, (*Client).ListTenants, "tenants", writeTenantTable)
}
