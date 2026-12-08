package cli

import "fugue/internal/model"

func (c *Client) CreateDatabaseMigration(req map[string]any) (model.DatabaseMigration, error) {
	return doOpenAPIQueryField[model.DatabaseMigration](c, opCreateDatabaseMigration, nil, req, "migration")
}

func (c *Client) GetDatabaseMigration(id string) (model.DatabaseMigration, error) {
	return doOpenAPI[model.DatabaseMigration](c, opGetDatabaseMigration, nil, id)
}
