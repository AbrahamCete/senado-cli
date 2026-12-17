//go:build unix

package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/AbrahamCete/senado-cli/internal/senado"
)

func TestMainSIGPIPEExitsOneAndSIGTERMUnblocksStalledPipes(t *testing.T) {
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

		served := make(chan struct{})
		var servedOnce sync.Once
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == senado.PathOpenData {
				_, _ = w.Write([]byte(payload))
				servedOnce.Do(func() { close(served) })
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

		// Wait until the response is served and the child blocks on the full stdout pipe (L11).
		select {
		case <-served:
		case <-time.After(2 * time.Second):
			_ = cmd.Process.Kill()
			t.Fatal("child never fetched payload from loopback server")
		}
		time.Sleep(100 * time.Millisecond)

		done := make(chan error, 1)
		go func() { done <- cmd.Wait() }()

		select {
		case earlyErr := <-done:
			t.Fatalf("process exited before SIGTERM (stdout pipe was not stalled): err=%v stderr=%s", earlyErr, stderr.String())
		default:
		}

		if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatalf("signal SIGTERM: %v", err)
		}

		select {
		case waitErr := <-done:
			var exitErr *exec.ExitError
			if !errorAsExit(waitErr, &exitErr) {
				t.Fatalf("expected non-zero ExitError after SIGTERM on stalled stdout, got %v", waitErr)
			}
			ws := exitErr.Sys().(syscall.WaitStatus)
			if !ws.Signaled() && exitErr.ExitCode() != 1 {
				t.Fatalf("expected exit 1 (or SIGTERM) on stalled stdout cancel, got code=%d stderr=%s", exitErr.ExitCode(), stderr.String())
			}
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
		filled := 0
		for {
			n, werr := syscall.Write(fd, chunk)
			if n > 0 {
				filled += n
			}
			if werr != nil {
				break
			}
		}
		if filled == 0 {
			_ = pw.Close()
			t.Fatal("failed to pre-fill stderr pipe before launching CLI")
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

		done := make(chan error, 1)
		go func() { done <- cmd.Wait() }()

		time.Sleep(100 * time.Millisecond)
		select {
		case earlyErr := <-done:
			t.Fatalf("process exited before SIGTERM (stderr pipe was not stalled): err=%v", earlyErr)
		default:
		}

		if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatalf("signal SIGTERM: %v", err)
		}

		select {
		case waitErr := <-done:
			var exitErr *exec.ExitError
			if !errorAsExit(waitErr, &exitErr) {
				t.Fatalf("expected non-zero ExitError after SIGTERM on stalled stderr, got %v", waitErr)
			}
			ws := exitErr.Sys().(syscall.WaitStatus)
			if !ws.Signaled() && exitErr.ExitCode() != 2 && exitErr.ExitCode() != 1 {
				t.Fatalf("expected exit 2/1 (or SIGTERM) on stalled stderr cancel, got code=%d", exitErr.ExitCode())
			}
		case <-time.After(1500 * time.Millisecond):
			_ = cmd.Process.Kill()
			t.Fatal("CLI process hung on SIGTERM while stderr pipe was full and unread")
		}
	})
}
