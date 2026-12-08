package cli

import "fugue/internal/model"

func (c *Client) GetAppRuntimePods(id, component string) (model.AppRuntimePodInventory, error) {
	response, err := doOpenAPIQuery[model.AppRuntimePodInventory](c, opGetAppRuntimePods, queryValues("component", component), nil, id)
	if err != nil {
		return model.AppRuntimePodInventory{}, err
	}
	if response.Groups == nil {
		response.Groups = []model.AppRuntimePodGroup{}
	}
	if response.Warnings == nil {
		response.Warnings = []string{}
	}
	return response, nil
}
