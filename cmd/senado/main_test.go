package main

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func buildTestBinary(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "senado-test")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	cmd := exec.Command("go", "build", "-o", bin, ".")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("failed to build test binary: %v\n%s", err, string(out))
	}
	return bin
}

func TestResolveVersion(t *testing.T) {
	orig := version
	defer func() { version = orig }()

	version = "0.1.0-test"
	if got := resolveVersion(); got != "0.1.0-test" {
		t.Fatalf("expected injected version 0.1.0-test, got %q", got)
	}
	version = ""
	if got := resolveVersion(); got == "" {
		t.Fatal("expected non-empty fallback version")
	}
}

func TestMainBlankBaseURLFailsClosed(t *testing.T) {
	bin := buildTestBinary(t)
	for _, val := range []string{"", "   "} {
		cmd := exec.Command(bin, "version")
		cmd.Env = append(os.Environ(), "SENADO_BASE_URL="+val)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		err := cmd.Run()
		var exitErr *exec.ExitError
		if err == nil || !strings.Contains(stderr.String(), "SENADO_BASE_URL") {
			t.Fatalf("SENADO_BASE_URL=%q: expected exit 2 validation error, err=%v stderr=%s", val, err, stderr.String())
		}
		if !errorAsExit(err, &exitErr) || exitErr.ExitCode() != 2 {
			t.Fatalf("SENADO_BASE_URL=%q: expected exit code 2, got %v", val, err)
		}
	}
}

func errorAsExit(err error, target **exec.ExitError) bool {
	if err == nil {
		return false
	}
	ee, ok := err.(*exec.ExitError)
	if ok {
		*target = ee
	}
	return ok
}
