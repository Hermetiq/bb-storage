//go:build darwin || freebsd || linux
// +build darwin freebsd linux

package grpc_test

import (
	"net"
	"os"
	"syscall"
	"testing"

	bb_grpc "github.com/buildbarn/bb-storage/pkg/grpc"
	"github.com/buildbarn/bb-storage/pkg/testutil"
	"github.com/stretchr/testify/require"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestPeerTransportCredentials(t *testing.T) {
	// Create network connections through socketpair().
	fds, err := syscall.Socketpair(syscall.AF_LOCAL, syscall.SOCK_STREAM, 0)
	require.NoError(t, err)

	file0 := os.NewFile(uintptr(fds[0]), "socket0")
	conn0, err := net.FileConn(file0)
	require.NoError(t, err)
	require.NoError(t, file0.Close())

	file1 := os.NewFile(uintptr(fds[1]), "socket1")
	conn1, err := net.FileConn(file1)
	require.NoError(t, err)
	require.NoError(t, file1.Close())

	// Perform server handshake.
	wrappedConn0, authInfo, err := bb_grpc.PeerTransportCredentials.ServerHandshake(conn0)
	require.NoError(t, err)

	// Resulting credentials should match that of the current user.
	peerAuthInfo := authInfo.(bb_grpc.PeerAuthInfo)
	require.Equal(t, uint32(syscall.Getuid()), peerAuthInfo.UID)
	require.LessOrEqual(t, 1, len(peerAuthInfo.Groups))
	require.Equal(t, uint32(syscall.Getgid()), peerAuthInfo.Groups[0])

	require.NoError(t, wrappedConn0.Close())
	require.NoError(t, conn1.Close())
}

// TestPeerTransportCredentialsRejectsNonUnixSocket verifies that
// ServerHandshake rejects connections that were not established over a
// UNIX socket, even though the operating system returns credentials for
// them.
func TestPeerTransportCredentialsRejectsNonUnixSocket(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()

	conn, err := net.Dial("tcp", listener.Addr().String())
	require.NoError(t, err)
	defer conn.Close()

	serverConn, err := listener.Accept()
	require.NoError(t, err)
	defer serverConn.Close()

	_, _, err = bb_grpc.PeerTransportCredentials.ServerHandshake(serverConn)
	testutil.RequireEqualStatus(t, status.Error(codes.Unauthenticated, "Connection was established over a tcp socket, while a UNIX socket is required"), err)
}
