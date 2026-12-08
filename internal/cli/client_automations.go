package cli

import (
	"fmt"
	"strconv"
	"strings"

	"fugue/internal/model"
)

func (c *Client) ListAutomationPolicies() (model.AutomationPolicyListResponse, error) {
	return doOpenAPI[model.AutomationPolicyListResponse](c, opListAutomationPolicies, nil)
}

func (c *Client) GetAutomationPolicy(policyID string) (model.AutomationPolicy, error) {
	return doOpenAPI[model.AutomationPolicy](c, opGetAutomationPolicy, nil, policyID)
}

// ListUserAutomationPolicies lists only persisted, user-owned policies. The
// server still applies the credential boundary; the optional selectors are
// useful for platform administrators and for keys that can see more than one
// workspace.
func (c *Client) ListUserAutomationPolicies(tenantID, projectID string) (model.AutomationPolicyListResponse, error) {
	return doOpenAPIQuery[model.AutomationPolicyListResponse](c, opListUserAutomationPolicies, queryValues("tenant_id", tenantID, "project_id", projectID), nil)
}

func (c *Client) GetUserAutomationPolicy(policyID string) (model.AutomationPolicy, error) {
	policyID = strings.TrimSpace(policyID)
	if policyID == "" {
		return model.AutomationPolicy{}, fmt.Errorf("policy id is required")
	}
	return doOpenAPI[model.AutomationPolicy](c, opGetUserAutomationPolicy, nil, policyID)
}

func (c *Client) CreateUserAutomationPolicy(request model.CreateAutomationPolicyRequest) (model.AutomationPolicy, error) {
	return doOpenAPI[model.AutomationPolicy](c, opCreateUserAutomationPolicy, request)
}

func (c *Client) UpdateUserAutomationPolicy(policyID string, request model.UpdateAutomationPolicyRequest) (model.AutomationPolicy, error) {
	policyID = strings.TrimSpace(policyID)
	if policyID == "" {
		return model.AutomationPolicy{}, fmt.Errorf("policy id is required")
	}
	return doOpenAPI[model.AutomationPolicy](c, opUpdateUserAutomationPolicy, request, policyID)
}

func (c *Client) DeleteUserAutomationPolicy(policyID string, expectedGeneration int64) (model.DeleteAutomationPolicyResponse, error) {
	policyID = strings.TrimSpace(policyID)
	if policyID == "" {
		return model.DeleteAutomationPolicyResponse{}, fmt.Errorf("policy id is required")
	}
	if expectedGeneration <= 0 {
		return model.DeleteAutomationPolicyResponse{}, fmt.Errorf("expected generation must be a positive integer")
	}
	q := queryValues("expected_generation", strconv.FormatInt(expectedGeneration, 10))
	return doOpenAPIQuery[model.DeleteAutomationPolicyResponse](c, opDeleteUserAutomationPolicy, q, nil, policyID)
}
