package s3

import "syscall"

const tcpUserTimeout = 18

// giveUp has the kernel fail a connection the store has not acknowledged for unanswered.
func giveUp(_, _ string, c syscall.RawConn) error {
	var err error
	if cerr := c.Control(func(fd uintptr) {
		err = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_TCP, tcpUserTimeout, int(unanswered.Milliseconds()))
	}); cerr != nil {
		return cerr
	}
	return err
}
