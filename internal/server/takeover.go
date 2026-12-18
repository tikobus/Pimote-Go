//go:build unix

package server

import (
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

type piProc struct {
	pid  int
	ppid int
	cwd  string
}

func isPiCommandLine(cmdline string) bool {
	if strings.Contains(cmdline, "pi-coding-agent") {
		return true
	}
	for _, part := range strings.Fields(cmdline) {
		if part == "pi" || strings.HasSuffix(part, "/pi") {
			return true
		}
	}
	return false
}

func procPPIDs() map[int]int {
	out := map[int]int{}
	data, err := exec.Command("ps", "-axo", "pid=,ppid=,command=").Output()
	if err != nil {
		return out
	}
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		pid, err1 := strconv.Atoi(fields[0])
		ppid, err2 := strconv.Atoi(fields[1])
		if err1 == nil && err2 == nil {
			out[pid] = ppid
		}
	}
	return out
}

func procCWD(pid int) string {
	if runtimeIsLinux() {
		if target, err := os.Readlink("/proc/" + strconv.Itoa(pid) + "/cwd"); err == nil {
			if resolved, err := filepath.EvalSymlinks(target); err == nil {
				return resolved
			}
			return target
		}
		return ""
	}
	out, err := exec.Command("lsof", "-a", "-p", strconv.Itoa(pid), "-d", "cwd", "-Fn").Output()
	if err != nil {
		return ""
	}
	for _, line := range strings.Split(string(out), "\n") {
		if strings.HasPrefix(line, "n") {
			target := strings.TrimSpace(strings.TrimPrefix(line, "n"))
			if resolved, err := filepath.EvalSymlinks(target); err == nil {
				return resolved
			}
			return target
		}
	}
	return ""
}

func runtimeIsLinux() bool {
	_, err := os.Stat("/proc/self/stat")
	return err == nil
}

func scanExternalPiProcesses() []piProc {
	self := os.Getpid()
	ppids := procPPIDs()
	candidates := make([]int, 0)
	if runtimeIsLinux() {
		if entries, err := os.ReadDir("/proc"); err == nil {
			for _, e := range entries {
				pid, err := strconv.Atoi(e.Name())
				if err == nil && pid > 0 && pid != self {
					candidates = append(candidates, pid)
				}
			}
		}
	} else if out, err := exec.Command("ps", "-axo", "pid=,command=").Output(); err == nil {
		for _, line := range strings.Split(string(out), "\n") {
			fields := strings.Fields(strings.TrimSpace(line))
			if len(fields) >= 2 {
				if pid, err := strconv.Atoi(fields[0]); err == nil && pid != self {
					candidates = append(candidates, pid)
				}
			}
		}
	}
	all := make([]piProc, 0)
	for _, pid := range candidates {
		cmdline := ""
		if runtimeIsLinux() {
			if raw, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/cmdline"); err == nil {
				cmdline = strings.ReplaceAll(string(raw), "\x00", " ")
			}
		} else {
			if out, err := exec.Command("ps", "-p", strconv.Itoa(pid), "-o", "command=").Output(); err == nil {
				cmdline = strings.TrimSpace(string(out))
			}
		}
		if cmdline == "" || !isPiCommandLine(cmdline) {
			continue
		}
		cwd := procCWD(pid)
		if cwd == "" {
			continue
		}
		all = append(all, piProc{pid: pid, ppid: ppids[pid], cwd: cwd})
	}
	if len(all) == 0 {
		return nil
	}
	piPids := map[int]bool{self: true}
	for _, p := range all {
		piPids[p.pid] = true
	}
	// Keep only root processes: exclude anyone with a pi (or the server)
	// ancestor, matching Pimote's rootsOnly takeover scan.
	keep := make([]piProc, 0, len(all))
	for _, p := range all {
		excluded := false
		cur := p.ppid
		for i := 0; i < 64 && cur > 1; i++ {
			if piPids[cur] {
				excluded = true
				break
			}
			next, ok := ppids[cur]
			if !ok || next == cur {
				break
			}
			cur = next
		}
		if !excluded {
			keep = append(keep, p)
		}
	}
	return keep
}

func findExternalPiProcesses(workspacePath string) []int {
	resolved, err := filepath.EvalSymlinks(workspacePath)
	if err != nil {
		if abs, absErr := filepath.Abs(workspacePath); absErr == nil {
			resolved = abs
		} else {
			resolved = workspacePath
		}
	}
	resolved = filepath.Clean(resolved)
	pids := make([]int, 0)
	for _, p := range scanExternalPiProcesses() {
		if filepath.Clean(p.cwd) == resolved {
			pids = append(pids, p.pid)
		}
	}
	return pids
}

func killExternalPiProcesses(workspacePath string, targetPids []int) int {
	pids := findExternalPiProcesses(workspacePath)
	if len(targetPids) > 0 {
		want := map[int]bool{}
		for _, pid := range targetPids {
			want[pid] = true
		}
		filtered := pids[:0]
		for _, pid := range pids {
			if want[pid] {
				filtered = append(filtered, pid)
			}
		}
		pids = filtered
	}
	if len(pids) == 0 {
		return 0
	}
	killed := 0
	for _, pid := range pids {
		if err := syscall.Kill(pid, syscall.SIGTERM); err == nil {
			killed++
		}
	}
	if killed == 0 {
		return 0
	}
	time.Sleep(time.Second)
	for _, pid := range pids {
		if err := syscall.Kill(pid, 0); err == nil {
			_ = syscall.Kill(pid, syscall.SIGKILL)
		}
	}
	return killed
}
