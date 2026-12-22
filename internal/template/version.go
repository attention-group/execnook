package template

import "time"

type Profile struct {
	Name            string `json:"name"`
	CPUMillis       int64  `json:"cpu_millicores"`
	MemoryBytes     int64  `json:"memory_bytes"`
	WorkspaceBytes  int64  `json:"workspace_bytes"`
	WorkspaceInodes int64  `json:"workspace_inodes"`
}

type Version struct {
	ID       string    `json:"id"`
	Name     string    `json:"name"`
	Version  string    `json:"version"`
	State    string    `json:"approval_state"`
	Profiles []Profile `json:"resource_profiles"`
}

type ApprovalEvent struct {
	PrincipalID string    `json:"principal_id"`
	Action      string    `json:"action"`
	PriorState  string    `json:"prior_state"`
	Reason      string    `json:"reason,omitempty"`
	At          time.Time `json:"at"`
}

type Approval struct {
	ProjectID string          `json:"project_id"`
	Version   Version         `json:"template_version"`
	Events    []ApprovalEvent `json:"events"`
}
