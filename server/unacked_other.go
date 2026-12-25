//go:build !linux

package server

import "syscall"

// limitUnacked does nothing: TCP_USER_TIMEOUT is a Linux option.
func limitUnacked(_, _ string, _ syscall.RawConn) error { return nil }
