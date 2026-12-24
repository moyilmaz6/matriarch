//go:build !linux

package s3

import "syscall"

func giveUp(_, _ string, _ syscall.RawConn) error { return nil }
