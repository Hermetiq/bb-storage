//go:build linux
// +build linux

package filesystem_test

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/buildbarn/bb-storage/pkg/filesystem"
	"github.com/buildbarn/bb-storage/pkg/filesystem/path"
	"github.com/stretchr/testify/require"
)

func statChildMode(t *testing.T, dir, name string) os.FileMode {
	t.Helper()
	fi, err := os.Stat(filepath.Join(dir, name))
	require.NoError(t, err)
	return fi.Mode()
}

func TestLocalDirectoryMkdirSticky(t *testing.T) {
	tempDir := t.TempDir()
	d, err := filesystem.NewLocalDirectory(path.LocalFormat.NewParser(tempDir))
	require.NoError(t, err)
	defer d.Close()

	// Clear the umask so the requested permission bits survive
	// unchanged, making assertions on the resulting mode deterministic.
	oldUmask := syscall.Umask(0)
	defer syscall.Umask(oldUmask)

	// os.ModeSticky must be translated into the POSIX S_ISVTX sticky
	// bit, matching the equivalence to os.Mkdir() documented on
	// Directory.Mkdir. Previously the bit was passed through verbatim
	// and silently dropped by mkdirat(2).
	require.NoError(t, d.Mkdir(path.MustNewComponent("sticky"), 0o777|os.ModeSticky))
	stickyMode := statChildMode(t, tempDir, "sticky")
	require.True(t, stickyMode&os.ModeSticky != 0, "sticky bit must be set on created directory")
	require.Equal(t, os.FileMode(0o777), stickyMode.Perm(), "permission bits must be preserved")

	// Without os.ModeSticky no sticky bit must be present, ensuring the
	// translation does not spuriously set the bit for plain callers.
	require.NoError(t, d.Mkdir(path.MustNewComponent("plain"), 0o777))
	plainMode := statChildMode(t, tempDir, "plain")
	require.False(t, plainMode&os.ModeSticky != 0, "sticky bit must not be set spuriously")
	require.Equal(t, os.FileMode(0o777), plainMode.Perm(), "permission bits must be preserved")
}
