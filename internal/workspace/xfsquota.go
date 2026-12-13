package workspace

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// XFSQuota applies workspace quotas with the xfs_quota command on one XFS
// volume.
//
// The volume is expected to be mounted with prjquota and to be used by this
// node alone. Every limit is a hard limit with no grace period, so a command
// that exceeds it gets an error at the write instead of a warning days later.
//
// Byte values are passed to xfs_quota without a suffix. On xfsprogs 6.6.0 a
// plain number is bytes and a suffix such as "b" means filesystem blocks, which
// was verified on the target node: setting bhard=52428800b produced a 200 GiB
// limit while bhard=52428800 produced a 50 MiB one. Passing a suffix here is
// therefore the way to silence a 50 MiB workspace by accident.
type XFSQuota struct {
	// Mount is the volume's mount point. Every workspace must be under it.
	Mount string
	// Binary is the xfs_quota program; empty means "xfs_quota" from PATH.
	Binary string
	// Timeout bounds one invocation. xfs_quota is a local metadata operation,
	// so a call that does not return promptly is a broken volume, not a slow one.
	Timeout time.Duration
}

// DefaultQuotaTimeout is how long one xfs_quota call may take.
const DefaultQuotaTimeout = 15 * time.Second

// NewXFSQuota binds a runner to a mounted volume.
func NewXFSQuota(mount string) (*XFSQuota, error) {
	clean, err := cleanAbsoluteDir("workspace volume", mount)
	if err != nil {
		return nil, err
	}
	info, err := os.Stat(clean)
	if err != nil {
		return nil, fmt.Errorf("workspace: cannot use the volume %s: %w", clean, err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("workspace: the volume %s is not a directory", clean)
	}
	return &XFSQuota{Mount: clean, Binary: "xfs_quota", Timeout: DefaultQuotaTimeout}, nil
}

// AssignProject attaches a project ID to a directory and its contents.
func (x *XFSQuota) AssignProject(ctx context.Context, path string, projectID uint32) error {
	if err := x.validatePath(path); err != nil {
		return err
	}
	if err := validateProjectID(projectID); err != nil {
		return err
	}
	return x.run(ctx, fmt.Sprintf("project -s -p %s %d", path, projectID))
}

// SetHardLimits sets the absolute byte and inode limits of a project.
func (x *XFSQuota) SetHardLimits(ctx context.Context, projectID uint32, quota Quota) error {
	if err := validateProjectID(projectID); err != nil {
		return err
	}
	quota = quota.withDefaults()
	if err := quota.validate(); err != nil {
		return err
	}
	return x.run(ctx, fmt.Sprintf("limit -p bhard=%d ihard=%d %d", quota.Bytes, quota.Inodes, projectID))
}

// ClearLimits removes a project's limits. XFS reads zero as "no limit", so this
// is how a workspace that has been torn down gives its ID back to the volume.
// The ID itself stays reserved: project IDs are never reused.
func (x *XFSQuota) ClearLimits(ctx context.Context, projectID uint32) error {
	if err := validateProjectID(projectID); err != nil {
		return err
	}
	return x.run(ctx, fmt.Sprintf("limit -p bhard=0 ihard=0 %d", projectID))
}

// validatePath keeps the command honest: the path is interpolated into an
// xfs_quota script, so it has to be a plain path under the managed volume with
// no whitespace that the script parser could read as another argument.
func (x *XFSQuota) validatePath(path string) error {
	if !filepath.IsAbs(path) {
		return fmt.Errorf("workspace: %q must be an absolute path", path)
	}
	if strings.ContainsAny(path, " \t\n\r\"'") {
		return fmt.Errorf("workspace: %q must not contain whitespace or quotes", path)
	}
	clean := filepath.Clean(path)
	if clean == x.Mount {
		return fmt.Errorf("workspace: %q is the volume itself, not a workspace under it", path)
	}
	if !isInside(x.Mount, clean) {
		return fmt.Errorf("workspace: %q is not inside the managed volume %q", path, x.Mount)
	}
	return nil
}

// validateProjectID rejects the IDs XFS treats specially.
func validateProjectID(projectID uint32) error {
	if projectID < firstProjectID || projectID > maxProjectID {
		return fmt.Errorf("workspace: project id %d is outside the managed range", projectID)
	}
	return nil
}

// run executes one xfs_quota script against the volume.
func (x *XFSQuota) run(ctx context.Context, script string) error {
	_, err := x.runOutput(ctx, script)
	return err
}

// runOutput executes one script and returns what it printed. The report is read
// this way: its table is the volume's own answer, and a caller that only saw the
// exit status would have to ask again.
func (x *XFSQuota) runOutput(ctx context.Context, script string) (string, error) {
	mount := x.Mount
	if mount == "" {
		return "", errors.New("workspace: the quota runner has no volume")
	}
	binary := x.Binary
	if binary == "" {
		binary = "xfs_quota"
	}
	timeout := x.Timeout
	if timeout <= 0 {
		timeout = DefaultQuotaTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	cmd := exec.CommandContext(ctx, binary, "-x", "-c", script, mount)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		message := strings.TrimSpace(stderr.String())
		if message == "" {
			return "", fmt.Errorf("workspace: xfs_quota %q failed: %w", script, err)
		}
		return "", fmt.Errorf("workspace: xfs_quota %q failed: %w: %s", script, err, message)
	}
	return stdout.String(), nil
}
