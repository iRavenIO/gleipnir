//go:build fakeplace

package fake

import (
	"bytes"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"time"
)

// killMarked ends the processes that left the group of the command. They still carry the mark of the run.
func killMarked(mark string) {
	for range 100 {
		found := false
		files, _ := filepath.Glob("/proc/[0-9]*/environ")
		for _, f := range files {
			b, err := os.ReadFile(f)
			if err != nil {
				continue
			}
			for v := range bytes.SplitSeq(b, []byte{0}) {
				if string(v) != mark {
					continue
				}
				if pid, err := strconv.Atoi(filepath.Base(filepath.Dir(f))); err == nil {
					found = true
					_ = syscall.Kill(pid, syscall.SIGKILL)
				}
			}
		}
		if !found {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}
