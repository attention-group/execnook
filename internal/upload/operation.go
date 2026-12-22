package upload

// Operation is the project-visible progress of a workspace file operation.
type Operation struct {
	ID         string `json:"id"`
	SandboxID  string `json:"sandbox_id"`
	Kind       string `json:"kind"`
	Status     string `json:"status"`
	ArtifactID string `json:"artifact_id,omitempty"`
}
