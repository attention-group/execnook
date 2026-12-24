package identity

// ServiceTokenScope is a permission granted to a project service token.
type ServiceTokenScope string

const (
	ServiceTokenExecute       ServiceTokenScope = "execute"
	ServiceTokenFiles         ServiceTokenScope = "files"
	ServiceTokenArtifactsRead ServiceTokenScope = "artifacts:read"
	ServiceTokenAuditRead     ServiceTokenScope = "audit:read"
	ServiceTokenUsageRead     ServiceTokenScope = "usage:read"
)

// Valid reports whether the control plane recognizes this exact scope.
func (scope ServiceTokenScope) Valid() bool {
	switch scope {
	case ServiceTokenExecute, ServiceTokenFiles, ServiceTokenArtifactsRead, ServiceTokenAuditRead, ServiceTokenUsageRead:
		return true
	default:
		return false
	}
}
