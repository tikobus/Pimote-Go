//go:build !unix

package server

func killExternalPiProcesses(workspacePath string, targetPids []int) int { return 0 }
