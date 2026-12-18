//go:build !windows

package pi

import (
	"os"
	"syscall"
)

func sigTerm() os.Signal { return syscall.SIGTERM }
