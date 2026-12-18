package session

import (
	_ "embed"
	"os"
	"path/filepath"
	"sync"
)

const bridgeCommandName = "__pimote_bridge"

//go:embed bridge_extension.mjs
var bridgeSource string

var (
	bridgeOnce sync.Once
	bridgePath string
	bridgeErr  error
)

// EnsureBridgeExtension writes the bundled Pi extension used to reach
// command-context-only APIs (navigateTree, setLabel) over RPC.
func EnsureBridgeExtension(stateDir string) (string, error) {
	bridgeOnce.Do(func() {
		dir := filepath.Join(stateDir, "pi-bridge")
		if err := os.MkdirAll(dir, 0o700); err != nil {
			bridgeErr = err
			return
		}
		path := filepath.Join(dir, "extension.mjs")
		if existing, err := os.ReadFile(path); err == nil && string(existing) == bridgeSource {
			bridgePath = path
			return
		}
		if err := os.WriteFile(path, []byte(bridgeSource), 0o600); err != nil {
			bridgeErr = err
			return
		}
		bridgePath = path
	})
	return bridgePath, bridgeErr
}
