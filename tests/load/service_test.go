//go:build load

// Package load runs protobase-changes as its released binary runs, against
// real Postgres, through honest mistakes and noisy neighbours, and measures
// what a quiet app on the same relay connection sees meanwhile.
package load

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// appDB is one app the service follows, in a database of its own.
type appDB struct {
	name string
	url  string
}

// service is a running protobase-changes process.
type service struct {
	cmd      *exec.Cmd
	addr     string
	relayKey string
	stats    *processStats
}

// startService builds the binary, migrates the apps' databases and runs it
// until the test ends. Both apps share one relay key, so one relay
// connection serves both.
func startService(t *testing.T, apps []appDB) *service {
	t.Helper()
	dir := t.TempDir()
	bin := filepath.Join(dir, "protobase-changes")
	build := exec.Command("go", "build", "-o", bin, "./cmd/protobase-changes")
	build.Dir = "../.."
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}

	relayPath, appKeyPath := filepath.Join(dir, "relay_key"), filepath.Join(dir, "app_key")
	relayKey := writeKey(t, relayPath)
	writeKey(t, appKeyPath)
	addr := freeAddr(t)
	var list []map[string]any
	for _, a := range apps {
		// The app is named after its database, without the prefix.
		name := strings.TrimPrefix(a.name, "load_")
		list = append(list, map[string]any{
			"name": name, "database_url": a.url, "slot": a.name, "publication": a.name,
			"tail_transactions": 10000, "issuer": "https://" + name + ".example",
			"key_files": []string{appKeyPath}, "relay_key_files": []string{relayPath},
		})
	}
	cfg := filepath.Join(dir, "config.json")
	data, err := json.Marshal(map[string]any{"listen": addr, "apps": list})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfg, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command(bin, "--config", cfg, "--migrate").CombinedOutput(); err != nil {
		t.Fatalf("migrate: %v\n%s", err, out)
	}

	logFile, err := os.Create(filepath.Join(dir, "service.log"))
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(bin, "--config", cfg)
	cmd.Stderr = logFile
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	s := &service{cmd: cmd, addr: addr, relayKey: relayKey, stats: watchProcess(cmd.Process.Pid)}
	t.Cleanup(func() {
		s.stats.stop()
		cmd.Process.Signal(os.Interrupt)
		done := make(chan struct{})
		go func() {
			cmd.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			cmd.Process.Kill()
			<-done
		}
		logFile.Close()
		if t.Failed() {
			tail, _ := exec.Command("tail", "-n", "40", logFile.Name()).Output()
			t.Logf("service log:\n%s", tail)
		}
	})
	// Unread, the service's memory and CPU would be 0, and pass.
	if err := s.stats.readable(); err != nil {
		t.Fatalf("the load suite reads the service's memory and CPU from /proc, as on Linux, and cannot: %v", err)
	}
	return s
}

// writeKey writes a new key to path and returns it, base64url as the file holds it.
func writeKey(t *testing.T, path string) string {
	t.Helper()
	key := make([]byte, 32)
	rand.Read(key)
	text := base64.RawURLEncoding.EncodeToString(key)
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	return text
}

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

// processStats samples a process's resident memory and CPU time.
type processStats struct {
	pid  int
	done chan struct{}

	mu sync.Mutex
	// peak is the largest resident memory sampled since the last reset.
	peak int64
}

func watchProcess(pid int) *processStats {
	p := &processStats{pid: pid, done: make(chan struct{})}
	go func() {
		tick := time.NewTicker(50 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-p.done:
				return
			case <-tick.C:
			}
			rss := p.rss()
			p.mu.Lock()
			p.peak = max(p.peak, rss)
			p.mu.Unlock()
		}
	}()
	return p
}

func (p *processStats) stop() { close(p.done) }

// takePeak returns the peak since the last call, and starts a new one.
func (p *processStats) takePeak() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	peak := p.peak
	p.peak = p.rss()
	return peak
}

// readable returns why the process's memory and CPU cannot be read, if they
// cannot.
func (p *processStats) readable() error {
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", p.pid))
	if err != nil {
		return err
	}
	if _, rest, _ := strings.Cut(string(data), ") "); len(strings.Fields(rest)) < 13 {
		return fmt.Errorf("/proc/%d/stat holds no CPU times", p.pid)
	}
	if p.rss() == 0 {
		return fmt.Errorf("/proc/%d/status holds no resident memory", p.pid)
	}
	return nil
}

// rss is the process's resident memory in bytes, 0 once it is gone.
func (p *processStats) rss() int64 {
	f, err := os.Open(fmt.Sprintf("/proc/%d/status", p.pid))
	if err != nil {
		return 0
	}
	defer f.Close()
	scan := bufio.NewScanner(f)
	for scan.Scan() {
		if rest, ok := strings.CutPrefix(scan.Text(), "VmRSS:"); ok {
			kb, _ := strconv.ParseInt(strings.TrimSuffix(strings.TrimSpace(rest), " kB"), 10, 64)
			return kb * 1024
		}
	}
	return 0
}

// cpu is the process's user and system CPU time so far.
func (p *processStats) cpu() time.Duration {
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", p.pid))
	if err != nil {
		return 0
	}
	// The fields after the command's closing parenthesis; utime and stime
	// are the 14th and 15th of the line, in clock ticks of 1/100 s.
	_, rest, _ := strings.Cut(string(data), ") ")
	fields := strings.Fields(rest)
	utime, _ := strconv.ParseInt(fields[11], 10, 64)
	stime, _ := strconv.ParseInt(fields[12], 10, 64)
	return time.Duration(utime+stime) * 10 * time.Millisecond
}

// wait runs until ctx ends or d passes.
func wait(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
