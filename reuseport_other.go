//go:build !(linux || darwin || freebsd || netbsd || openbsd || dragonfly || windows)

package synapse

import "syscall"

func reusePort(network, address string, c syscall.RawConn) error { return nil }
