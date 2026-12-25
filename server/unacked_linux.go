package server

import (
	"syscall"

	"golang.org/x/sys/unix"
)

// limitUnacked makes the kernel close a connection whose peer stopped
// acknowledging data. The default is to keep retransmitting for about 15
// minutes, and a peer whose machine or pod vanished never sends a reset.
func limitUnacked(_, _ string, c syscall.RawConn) error {
	var err error
	if cerr := c.Control(func(fd uintptr) {
		err = unix.SetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_USER_TIMEOUT, int(deadPeerTimeout.Milliseconds()))
	}); cerr != nil {
		return cerr
	}
	return err
}
