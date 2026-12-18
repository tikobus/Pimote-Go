//go:build windows

package pi

import "os"

// On Windows os.Process.Signal is not supported for SIGTERM; Kill is used as a
// fallback by Shutdown.
func sigTerm() os.Signal { return os.Interrupt }
