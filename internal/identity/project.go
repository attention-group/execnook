package identity

// ProjectRole grants permissions within the project where it was assigned.
type ProjectRole string

const (
	ProjectMember ProjectRole = "member"
	ProjectAdmin  ProjectRole = "admin"
	ProjectOwner  ProjectRole = "owner"
)

// CanManageMembers reports whether this role may administer project membership.
func (role ProjectRole) CanManageMembers() bool {
	return role == ProjectOwner || role == ProjectAdmin
}
