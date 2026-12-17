package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/AbrahamCete/senado-cli/internal/senado"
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

func TestMainSIGPIPEExitsOneAndSIGTERMUnblocksStalledPipes(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Unix pipe/signal behavior test")
	}
	bin := buildTestBinary(t)

	t.Run("closed stdout pipe exits 1 instead of SIGPIPE", func(t *testing.T) {
		r, w, err := os.Pipe()
		if err != nil {
			t.Fatalf("os.Pipe: %v", err)
		}
		_ = r.Close()
		defer w.Close()

		cmd := exec.Command(bin, "version")
		cmd.Stdout = w
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		err = cmd.Run()
		var exitErr *exec.ExitError
		if !errorAsExit(err, &exitErr) {
			t.Fatalf("expected ExitError on closed stdout pipe, got %v", err)
		}
		ws := exitErr.Sys().(syscall.WaitStatus)
		if ws.Signaled() {
			t.Fatalf("process died by signal %v instead of exiting 1 via EPIPE", ws.Signal())
		}
		if exitErr.ExitCode() != 1 {
			t.Fatalf("expected exit code 1, got %d (stderr=%s)", exitErr.ExitCode(), stderr.String())
		}
		if !strings.Contains(stderr.String(), `"error"`) {
			t.Fatalf("expected JSON error envelope on stderr, got %q", stderr.String())
		}
	})

	t.Run("SIGTERM terminates CLI promptly when stdout pipe is full and unread", func(t *testing.T) {
		var sb strings.Builder
		sb.WriteString(`<?xml version="1.0" encoding="UTF-8"?><listaSesionesPlenarias>`)
		longTitle := strings.Repeat("Senado de Espana plenary session metadata payload ", 25)
		for i := 1; i <= 150; i++ {
			sb.WriteString(`<sesionPlenaria><sesionLegislatura>15</sesionLegislatura><sesionTitulo>`)
			sb.WriteString(longTitle)
			sb.WriteString(`</sesionTitulo></sesionPlenaria>`)
		}
		sb.WriteString(`</listaSesionesPlenarias>`)
		payload := sb.String()

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == senado.PathOpenData {
				_, _ = w.Write([]byte(payload))
				return
			}
			http.NotFound(w, r)
		}))
		defer srv.Close()

		pr, pw, err := os.Pipe()
		if err != nil {
			t.Fatalf("os.Pipe: %v", err)
		}
		defer pr.Close()

		cmd := exec.Command(bin, "sessions", "--limit", "0")
		cmd.Env = append(os.Environ(), "SENADO_BASE_URL="+srv.URL)
		cmd.Stdout = pw
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		if err := cmd.Start(); err != nil {
			_ = pw.Close()
			t.Fatalf("cmd.Start: %v", err)
		}
		_ = pw.Close()

		time.Sleep(150 * time.Millisecond)
		_ = cmd.Process.Signal(syscall.SIGTERM)

		done := make(chan error, 1)
		go func() { done <- cmd.Wait() }()
		select {
		case <-done:
		case <-time.After(1500 * time.Millisecond):
			_ = cmd.Process.Kill()
			t.Fatal("CLI process hung on SIGTERM while stdout pipe was full and unread")
		}
	})

	t.Run("SIGTERM terminates CLI promptly when stderr pipe is already full and unread", func(t *testing.T) {
		pr, pw, err := os.Pipe()
		if err != nil {
			t.Fatalf("os.Pipe: %v", err)
		}
		defer pr.Close()

		fd := int(pw.Fd())
		if err := syscall.SetNonblock(fd, true); err != nil {
			_ = pw.Close()
			t.Fatalf("SetNonblock: %v", err)
		}
		chunk := bytes.Repeat([]byte("X"), 4096)
		for {
			_, werr := syscall.Write(fd, chunk)
			if werr != nil {
				break
			}
		}
		if err := syscall.SetNonblock(fd, false); err != nil {
			_ = pw.Close()
			t.Fatalf("SetNonblock(false): %v", err)
		}

		cmd := exec.Command(bin, "unknowncmd")
		cmd.Stderr = pw
		if err := cmd.Start(); err != nil {
			_ = pw.Close()
			t.Fatalf("cmd.Start: %v", err)
		}
		_ = pw.Close()

		time.Sleep(100 * time.Millisecond)
		_ = cmd.Process.Signal(syscall.SIGTERM)

		done := make(chan error, 1)
		go func() { done <- cmd.Wait() }()
		select {
		case <-done:
		case <-time.After(1500 * time.Millisecond):
			_ = cmd.Process.Kill()
			t.Fatal("CLI process hung on SIGTERM while stderr pipe was full and unread")
		}
	})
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
