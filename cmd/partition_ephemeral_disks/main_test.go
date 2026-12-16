package main

import (
	"bytes"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"testing"
)

// exitError returns a real *exec.ExitError whose ExitCode() equals the
// provided code. It is used to feed the discriminator helpers with
// errors that look exactly like the ones LVM2 produces.
func exitError(t *testing.T, code int) error {
	t.Helper()
	cmd := exec.Command("sh", "-c", fmt.Sprintf("exit %d", code))
	if err := cmd.Run(); err == nil {
		t.Fatalf("expected an exit-%d error from sh, got nil", code)
	} else {
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) || exitErr.ExitCode() != code {
			t.Fatalf("expected *exec.ExitError with code %d, got %T: %v", code, err, err)
		}
		return err
	}
	return nil
}

func TestIsVolumeGroupMissingError(t *testing.T) {
	notAnExitError := &exec.Error{Name: "vgs", Err: exec.ErrNotFound}

	for _, tt := range []struct {
		name   string
		err    error
		stderr []byte
		want   bool
	}{
		{
			name: "nil error",
			err:  nil,
			want: false,
		},
		{
			name: "binary not found (exec.Error, not ExitError)",
			err:  notAnExitError,
			want: false,
		},
		{
			name:   "exit code 3 (EINVALID_CMD_LINE, not 5)",
			err:    exitError(t, 3),
			stderr: []byte(`  Volume group "ephemeral" not found`),
			want:   false,
		},
		{
			name:   "exit code 5 with empty stderr (cannot tell, must be fatal)",
			err:    exitError(t, 5),
			stderr: nil,
			want:   false,
		},
		{
			name:   "exit code 5, volume group not found",
			err:    exitError(t, 5),
			stderr: []byte(`  Volume group "ephemeral" not found` + "\n  Cannot process volume group ephemeral\n"),
			want:   true,
		},
		{
			name:   "exit code 5, WARNING form of not found",
			err:    exitError(t, 5),
			stderr: []byte(`WARNING: Volume group "ephemeral" not found, skipping.` + "\n"),
			want:   true,
		},
		{
			name: "exit code 5, missing PV (real failure, must be fatal)",
			err:  exitError(t, 5),
			stderr: []byte("  WARNING: VG ephemeral is missing PV i0fd7Y-abc-123-xyz\n" +
				"  Cannot change VG ephemeral while PVs are missing.\n" +
				"  See vgreduce --removemissing and vgextend --restoremissing.\n" +
				"  Cannot process volume group ephemeral\n"),
			want: false,
		},
		{
			name: "exit code 5, no free space (real failure, must be fatal)",
			err:  exitError(t, 5),
			stderr: []byte("  Reducing 10%VG to remaining free space 0    in VG.\n" +
				"  Calculated size of logical volume is 0 extents. Needs to be larger.\n"),
			want: false,
		},
		{
			name:   "exit code 5, physical volume not found (real failure, must be fatal)",
			err:    exitError(t, 5),
			stderr: []byte("  Device /dev/nvme0n1 not found.\n"),
			want:   false,
		},
		{
			name:   "exit code 5, LV already exists (real failure for vgs, must be fatal)",
			err:    exitError(t, 5),
			stderr: []byte(`  Logical Volume "p1" already exists in volume group "ephemeral"` + "\n"),
			want:   false,
		},
		{
			name:   "exit code 5, unrelated message (must be fatal)",
			err:    exitError(t, 5),
			stderr: []byte("some unrelated LVM2 error message\n"),
			want:   false,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := isVolumeGroupMissingError(tt.err, tt.stderr, "ephemeral"); got != tt.want {
				t.Fatalf("isVolumeGroupMissingError(%v, %q) = %v; want %v", tt.err, string(tt.stderr), got, tt.want)
			}
		})
	}
}

func TestIsLogicalVolumeAlreadyExistsError(t *testing.T) {
	notAnExitError := &exec.Error{Name: "lvcreate", Err: exec.ErrNotFound}

	for _, tt := range []struct {
		name   string
		err    error
		stderr []byte
		want   bool
	}{
		{
			name: "nil error",
			err:  nil,
			want: false,
		},
		{
			name: "binary not found (exec.Error, not ExitError)",
			err:  notAnExitError,
			want: false,
		},
		{
			name:   "exit code 3 (EINVALID_CMD_LINE, not 5)",
			err:    exitError(t, 3),
			stderr: []byte(`  Logical Volume "p1" already exists in volume group "ephemeral"` + "\n"),
			want:   false,
		},
		{
			name:   "exit code 5 with empty stderr (cannot tell, must be fatal)",
			err:    exitError(t, 5),
			stderr: nil,
			want:   false,
		},
		{
			name:   "exit code 5, logical volume already exists",
			err:    exitError(t, 5),
			stderr: []byte(`  Logical Volume "p1" already exists in volume group "ephemeral"` + "\n"),
			want:   true,
		},
		{
			name:   "exit code 5, historical logical volume already exists",
			err:    exitError(t, 5),
			stderr: []byte(`  historical Logical Volume "p1" already exists in volume group "ephemeral"` + "\n"),
			want:   true,
		},
		{
			name: "exit code 5, missing PV (real failure, must be fatal)",
			err:  exitError(t, 5),
			stderr: []byte("  WARNING: VG ephemeral is missing PV i0fd7Y-abc-123-xyz\n" +
				"  Cannot change VG ephemeral while PVs are missing.\n" +
				"  See vgreduce --removemissing and vgextend --restoremissing.\n" +
				"  Cannot process volume group ephemeral\n"),
			want: false,
		},
		{
			name: "exit code 5, no free space (real failure, must be fatal)",
			err:  exitError(t, 5),
			stderr: []byte("  Reducing 10%VG to remaining free space 0    in VG.\n" +
				"  Calculated size of logical volume is 0 extents. Needs to be larger.\n"),
			want: false,
		},
		{
			name:   "exit code 5, VG not found (real failure for lvcreate, must be fatal)",
			err:    exitError(t, 5),
			stderr: []byte(`  Volume group "ephemeral" not found` + "\n  Cannot process volume group ephemeral\n"),
			want:   false,
		},
		{
			name:   "exit code 5, unrelated message (must be fatal)",
			err:    exitError(t, 5),
			stderr: []byte("some unrelated LVM2 error message\n"),
			want:   false,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := isLogicalVolumeAlreadyExistsError(tt.err, tt.stderr); got != tt.want {
				t.Fatalf("isLogicalVolumeAlreadyExistsError(%v, %q) = %v; want %v", tt.err, string(tt.stderr), got, tt.want)
			}
		})
	}
}

func TestRunCapture(t *testing.T) {
	t.Run("successful command returns nil error and captured stderr", func(t *testing.T) {
		stderr, err := runCapture("sh", "-c", "echo hello-stderr 1>&2; exit 0")
		if err != nil {
			t.Fatalf("expected nil error, got %v", err)
		}
		if !bytes.Contains(stderr, []byte("hello-stderr")) {
			t.Fatalf("expected captured stderr to contain %q, got %q", "hello-stderr", string(stderr))
		}
	})

	t.Run("failing command returns ExitError and captured stderr", func(t *testing.T) {
		stderr, err := runCapture("sh", "-c", `echo '  Logical Volume "p1" already exists in volume group "ephemeral"' 1>&2; exit 5`)
		if err == nil {
			t.Fatal("expected a non-nil error, got nil")
		}
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) {
			t.Fatalf("expected *exec.ExitError, got %T: %v", err, err)
		}
		if exitErr.ExitCode() != 5 {
			t.Fatalf("expected exit code 5, got %d", exitErr.ExitCode())
		}
		if !bytes.Contains(stderr, []byte(`already exists in volume group`)) {
			t.Fatalf("expected captured stderr to contain %q, got %q", `already exists in volume group`, string(stderr))
		}
		// End-to-end: the captured stderr + actual *exec.ExitError
		// from cmd.Run must be classifiable as the benign
		// already-exists case by the discriminator helper. This is
		// the path that the production code in main() relies on.
		if !isLogicalVolumeAlreadyExistsError(err, stderr) {
			t.Fatal("expected the captured stderr to be classifiable as a benign already-exists error")
		}
		// And a different stderr (e.g. the missing-PV case from the
		// bug report) must NOT be swallowed as already-exists, even
		// with the same exit-5 ExitError instance.
		missingPVStderr := []byte("  WARNING: VG ephemeral is missing PV i0fd7Y-abc-123-xyz\n  Cannot change VG ephemeral while PVs are missing.\n")
		if isLogicalVolumeAlreadyExistsError(err, missingPVStderr) {
			t.Fatal("exit-code-5 failure with a missing-PV stderr must NOT be treated as already-exists")
		}
	})

	t.Run("missing binary returns a non-ExitError error", func(t *testing.T) {
		_, err := runCapture("a-binary-that-does-not-exist-anywhere-12345")
		if err == nil {
			t.Fatal("expected a non-nil error, got nil")
		}
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			t.Fatalf("expected a non-ExitError (e.g. exec.Error) for a missing binary, got *exec.ExitError: %v", err)
		}
		// A missing-binary error must be fatal: neither discriminator
		// may treat it as benign.
		if isVolumeGroupMissingError(err, nil, "ephemeral") {
			t.Fatal("a non-ExitError must not pass isVolumeGroupMissingError")
		}
		if isLogicalVolumeAlreadyExistsError(err, nil) {
			t.Fatal("a non-ExitError must not pass isLogicalVolumeAlreadyExistsError")
		}
	})
}

// TestRunCaptureBehaviorPreservedForRegression is a focused regression
// test for the original bug: an LVM2 exit-code-5 failure that is NOT an
// "already exists" condition (here, a missing PV after a disk
// replacement, the precise reproduction from the bug report) must
// return false from isLogicalVolumeAlreadyExistsError so that the tool
// aborts loudly instead of silently skipping.
func TestRegressionMissingPVNotTreatedAsAlreadyExists(t *testing.T) {
	missingPVStderr := []byte(strings.Join([]string{
		`  WARNING: VG ephemeral is missing PV i0fd7Y-abc-123-xyz`,
		`  Cannot change VG ephemeral while PVs are missing.`,
		`  See vgreduce --removemissing and vgextend --restoremissing.`,
		`  Cannot process volume group ephemeral`,
	}, "\n") + "\n")
	err := exitError(t, 5)

	if isLogicalVolumeAlreadyExistsError(err, missingPVStderr) {
		t.Fatal("missing-PV lvcreate failure (exit 5) must NOT be classified as 'already exists'; " +
			"the original bug caused the tool to silently swallow this and exit 0 with no LVs created")
	}
	if isVolumeGroupMissingError(err, missingPVStderr, "ephemeral") {
		t.Fatal("missing-PV vgs/lvs failure (exit 5) must NOT be classified as 'volume group missing'; " +
			"the original bug caused the tool to repeatedly try to recreate an existing-but-broken VG")
	}
}
