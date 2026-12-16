//go:build linux

package grpc

import (
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func getPeerAuthInfoFromFileDescriptor(fd int) (PeerAuthInfo, error) {
	// Ensure the socket is a UNIX socket. On Linux, SO_PEERCRED may
	// succeed on other socket types (e.g. TCP), returning sentinel
	// values ({pid: 0, uid: 0xFFFFFFFF, gid: 0xFFFFFFFF}) instead of
	// an error. Without this check, a remote TCP client would be
	// authenticated with a synthetic identity.
	domain, err := unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_DOMAIN)
	if err != nil {
		return PeerAuthInfo{}, err
	}
	if domain != unix.AF_UNIX {
		return PeerAuthInfo{}, status.Error(codes.Unauthenticated, "Connection was not established over a UNIX socket")
	}

	// Request the ucred structure from the kernel that corresponds
	// to this socket. It contains user ID and group membership data
	// of the peer.
	ucred, err := unix.GetsockoptUcred(fd, unix.SOL_SOCKET, unix.SO_PEERCRED)
	if err != nil {
		return PeerAuthInfo{}, err
	}
	return PeerAuthInfo{
		UID:    ucred.Uid,
		Groups: []uint32{ucred.Gid},
	}, nil
}
