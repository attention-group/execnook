package workspace

import (
	"errors"
	"os"
	"strings"
	"testing"
)

func TestQuotaDefaultsToTheOrdinaryTemplate(t *testing.T) {
	got := Quota{}.withDefaults()
	if got.Bytes != DefaultBytes || got.Inodes != DefaultInodes {
		t.Fatalf("empty quota became %v, want the template's %d bytes / %d inodes",
			got, DefaultBytes, DefaultInodes)
	}
	if err := got.validate(); err != nil {
		t.Fatalf("the template quota must be enforceable: %v", err)
	}

	// An explicit field is kept and only the unstated one is defaulted.
	explicit := Quota{Bytes: 8 << 20}.withDefaults()
	if explicit.Bytes != 8<<20 || explicit.Inodes != DefaultInodes {
		t.Fatalf("partial quota became %v, want 8 MiB with the template's inode limit", explicit)
	}
}

func TestQuotaValidationRejectsUnenforceableLimits(t *testing.T) {
	cases := []struct {
		name  string
		quota Quota
		want  string
	}{
		{name: "negative bytes", quota: Quota{Bytes: -1, Inodes: 10}, want: "cannot be negative"},
		{name: "negative inodes", quota: Quota{Bytes: 1, Inodes: -1}, want: "cannot be negative"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.quota.validate()
			if err == nil {
				t.Fatalf("%v was accepted, want a rejection", tc.quota)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not mention %q", err, tc.want)
			}
		})
	}
}

func TestQuotaStringIsEvidenceFriendly(t *testing.T) {
	got := Quota{Bytes: 2 << 30, Inodes: 20000}.String()
	if got != "2147483648 bytes / 20000 inodes" {
		t.Fatalf("String() = %q, want the explicit numbers", got)
	}
}

func TestSpecNormalizeFillsTheContainerIdentity(t *testing.T) {
	spec, err := Spec{SandboxID: "sbx-1", Owner: -1, Group: -1}.normalize()
	if err != nil {
		t.Fatalf("normalize: %v", err)
	}
	if spec.Owner != DefaultOwner || spec.Group != DefaultGroup {
		t.Fatalf("owner = %d:%d, want the container identity %d:%d",
			spec.Owner, spec.Group, DefaultOwner, DefaultGroup)
	}
	if spec.Quota.Bytes != DefaultBytes || spec.Quota.Inodes != DefaultInodes {
		t.Fatalf("quota = %v, want the template's limits", spec.Quota)
	}
}

func TestSpecNormalizeRejectsUnsafeRequests(t *testing.T) {
	cases := []struct {
		name string
		spec Spec
		want string
	}{
		{name: "empty id", spec: Spec{SandboxID: "", Owner: -1, Group: -1}, want: "not a usable sandbox id"},
		{name: "parent directory", spec: Spec{SandboxID: "..", Owner: -1, Group: -1}, want: "not a usable sandbox id"},
		{name: "separator", spec: Spec{SandboxID: "a/b", Owner: -1, Group: -1}, want: "not a usable sandbox id"},
		{name: "absolute", spec: Spec{SandboxID: "/etc", Owner: -1, Group: -1}, want: "not a usable sandbox id"},
		{name: "leading dot", spec: Spec{SandboxID: ".hidden", Owner: -1, Group: -1}, want: "not a usable sandbox id"},
		{name: "space", spec: Spec{SandboxID: "a b", Owner: -1, Group: -1}, want: "not a usable sandbox id"},
		{name: "too long", spec: Spec{SandboxID: strings.Repeat("a", 65), Owner: -1, Group: -1}, want: "not a usable sandbox id"},
		{name: "root owner", spec: Spec{SandboxID: "sbx", Owner: 0, Group: 0}, want: "must not be owned by root"},
		{name: "negative bytes", spec: Spec{SandboxID: "sbx", Quota: Quota{Bytes: -5}, Owner: -1, Group: -1}, want: "cannot be negative"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tc.spec.normalize()
			if err == nil {
				t.Fatalf("%+v was accepted, want a rejection", tc.spec)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not mention %q", err, tc.want)
			}
		})
	}
}

func TestMeasureCountsTheWorkspaceDirectoryItself(t *testing.T) {
	root := t.TempDir()
	bytes, inodes, err := measure(root)
	if err != nil {
		t.Fatalf("measure: %v", err)
	}
	// XFS accounts the project's own directory as one of its files, so an empty
	// workspace costs one inode. The walk has to agree or a workspace would
	// report one entry of headroom that the volume will not give.
	if inodes != 1 {
		t.Fatalf("an empty workspace measured %d inodes, want 1", inodes)
	}
	if bytes < 0 {
		t.Fatalf("an empty workspace measured %d bytes, want a non-negative allocation", bytes)
	}
}

func TestMeasureUsesAllocatedBlocksNotFileLengths(t *testing.T) {
	root := t.TempDir()
	// Twenty tiny files are 40 bytes of length but a great deal more of disk;
	// quota counts the disk.
	for i := 0; i < 20; i++ {
		path := root + "/tiny" + string(rune('a'+i))
		if err := os.WriteFile(path, []byte("xy"), 0o644); err != nil {
			t.Fatalf("write %s: %v", path, err)
		}
	}
	bytes, inodes, err := measure(root)
	if err != nil {
		t.Fatalf("measure: %v", err)
	}
	if inodes != 21 {
		t.Fatalf("measured %d inodes, want 21 (20 files and the directory)", inodes)
	}
	if bytes < 20*40 {
		t.Fatalf("measured %d bytes for twenty files, want at least their 40 bytes of content", bytes)
	}
}

func TestUsageHeadroomNeverGoesNegative(t *testing.T) {
	over := Usage{Bytes: 2 << 20, Inodes: 30, Quota: Quota{Bytes: 1 << 20, Inodes: 20}}
	if over.BytesRemaining() != 0 || over.InodesRemaining() != 0 {
		t.Fatalf("an over-quota workspace reported %d bytes / %d inodes of headroom",
			over.BytesRemaining(), over.InodesRemaining())
	}
	if !over.AtByteLimit() || !over.AtInodeLimit() {
		t.Fatal("an over-quota workspace must report both limits as reached")
	}

	exact := Usage{Bytes: 1 << 20, Inodes: 20, Quota: Quota{Bytes: 1 << 20, Inodes: 20}}
	if !exact.AtByteLimit() || !exact.AtInodeLimit() {
		t.Fatal("a workspace exactly at its limit must report both limits as reached")
	}

	room := Usage{Bytes: 256 << 10, Inodes: 5, Quota: Quota{Bytes: 1 << 20, Inodes: 20}}
	if room.BytesRemaining() != 768<<10 || room.InodesRemaining() != 15 {
		t.Fatalf("headroom = %d bytes / %d inodes, want 768 KiB / 15",
			room.BytesRemaining(), room.InodesRemaining())
	}
	if room.AtByteLimit() || room.AtInodeLimit() {
		t.Fatal("a workspace with room must not report a reached limit")
	}
}

func TestUnprovisionedErrorIsClassifiable(t *testing.T) {
	if !errors.Is(ErrUnprovisioned, ErrUnprovisioned) {
		t.Fatal("ErrUnprovisioned must be usable with errors.Is")
	}
}
