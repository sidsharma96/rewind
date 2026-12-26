//go:build unix

package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/sidsharma96/rewind/internal/record"
)

func searchFixture(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "concordance")
	cmd := exec.CommandContext(t.Context(), "go", "build", "-o", path, "./testdata/concordance")
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build controlled tool: %s", output)
	}
	return path
}

func TestConcordanceCommandObservation(t *testing.T) {
	t.Parallel()
	binary := searchFixture(t)
	for _, query := range []string{"success", "failure", "empty", "overflow", "wait", "drain", "drain-failure"} {
		t.Run(query, func(t *testing.T) {
			t.Parallel()
			in := searchInput{Binary: binary, Target: "fixture", Edition: "1.36", Query: query}
			args, err := in.args()
			if err != nil {
				t.Fatal(err)
			}
			timeout := 5 * time.Second
			if query == "wait" {
				timeout = 200 * time.Millisecond
			}
			result, launched, err := runSearchCommand(t.Context(), in, args, timeout)
			if err != nil || !launched {
				t.Fatalf("command did not launch: %v", err)
			}
			switch query {
			case "success":
				if result.Outcome != "exited" || result.ExitCode == nil || *result.ExitCode != 0 || !bytes.Equal(result.Stdout, []byte{0, 255, '4', '2', '\n'}) || !bytes.Equal(result.Stderr, []byte{128, 'd'}) {
					t.Fatal("binary command evidence changed")
				}
			case "failure":
				if result.Outcome != "exited" || result.ExitCode == nil || *result.ExitCode != 17 || len(result.Stdout) != 0 || string(result.Stderr) != "selected edition unavailable\n" {
					t.Fatal("nonzero exit lost its complete evidence")
				}
			case "empty":
				if result.Outcome != "exited" || result.ExitCode == nil || *result.ExitCode != 0 || len(result.Stdout)+len(result.Stderr) != 0 {
					t.Fatal("empty command output lost successful termination")
				}
			case "overflow":
				if result.Outcome != "output_limit" || len(result.Stdout) != searchOutputLimit {
					t.Fatal("overflow was not bounded and explicit")
				}
			case "wait":
				if result.Outcome != "interrupted" || result.ExitCode != nil || result.Signal == "" {
					t.Fatal("deadline fabricated an ordinary exit")
				}
			case "drain", "drain-failure":
				wantExit := 0
				if query == "drain-failure" {
					wantExit = 17
				}
				if result.Outcome != "incomplete_streams" || result.ExitCode == nil || *result.ExitCode != wantExit {
					t.Fatal("child-held pipe was reported complete")
				}
				// The child wrote its PID before holding the inherited stream.
				// A zombie has exited; init owns reaping it, not this process.
				pid := strings.TrimSpace(string(result.Stdout))
				child, err := strconv.Atoi(pid)
				if err != nil || child <= 0 {
					t.Fatal("child did not report a valid PID")
				}
				deadline := time.After(2 * time.Second)
				ticker := time.NewTicker(5 * time.Millisecond)
				defer ticker.Stop()
				for {
					state, err := exec.CommandContext(t.Context(), "ps", "-p", pid, "-o", "stat=").Output()
					if err != nil {
						var exit *exec.ExitError
						if errors.As(err, &exit) && exit.ExitCode() == 1 && errors.Is(syscall.Kill(child, 0), syscall.ESRCH) {
							break
						}
						t.Fatalf("could not inspect pipe holder: %v", err)
					}
					s := strings.TrimSpace(string(state))
					if s == "" {
						t.Fatal("ps returned no process state")
					}
					if strings.HasPrefix(s, "Z") {
						break
					}
					select {
					case <-deadline:
						t.Fatal("owned pipe holder still running")
					case <-ticker.C:
					}
				}
			}
		})
	}
}

func TestSearchCaptureStates(t *testing.T) {
	t.Parallel()
	binary := searchFixture(t)
	for _, query := range []string{"success", "failure", "empty", "overflow", "drain-failure"} {
		plans, err := prepareSearch(t.Context(), searchInput{binary, "fixture", "1.36", query}, nil, "demo", "run", "01000000000000000000000000000000", "0200000000000000")
		if err != nil || len(plans) != 1 {
			t.Fatalf("prepare command observation: %v", err)
		}
		p := plans[0]
		wantRequest := `{"version":1,"tool":"concordance search","args":["search","--edition","1.36","--limit","5","--timeout","10s","--max-output-bytes","65536","--","fixture","` + query + `"]}`
		if *p.Capture.Request.Data != base64.StdEncoding.EncodeToString([]byte(wantRequest)) {
			t.Fatalf("standalone search request bytes changed for %q", query)
		}
		want := record.BodyPresent
		if query == "overflow" || query == "drain-failure" {
			want = record.BodyTruncated
		}
		if *p.Capture.Response.State != want || p.Owner.Instance != "626f62" || p.Execution.Trace != "01000000000000000000000000000000" {
			t.Fatal("command state or Bob's execution changed")
		}
		body, err := base64.StdEncoding.DecodeString(*p.Capture.Response.Data)
		var result searchResult
		if err != nil || json.Unmarshal(body, &result) != nil || result.Version != 1 {
			t.Fatal("invalid command observation body")
		}
	}
	invalid := filepath.Join(t.TempDir(), "cannot-execute")
	if err := os.WriteFile(invalid, []byte("invalid executable format"), 0700); err != nil {
		t.Fatal(err)
	}
	plans, err := prepareSearch(t.Context(), searchInput{invalid, "fixture", "1.36", "success"}, nil, "demo", "run", "01000000000000000000000000000000", "0200000000000000")
	if err != nil || *plans[0].Capture.Response.State != record.BodyMissing || *plans[0].Capture.Response.Data != "" {
		t.Fatal("start failure fabricated a tool response")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	plans, err = prepareSearch(ctx, searchInput{binary, "fixture", "1.36", "success"}, nil, "demo", "run", "01000000000000000000000000000000", "0200000000000000")
	if err != nil || *plans[0].Capture.Response.State != record.BodyMissing {
		t.Fatal("cancellation before launch fabricated a response")
	}
}

func TestSearchEnvironmentExcludesAgentCredentials(t *testing.T) {
	t.Setenv("REWIND_SERVICE_SECRET", "synthetic-must-not-reach-tool")
	t.Setenv("SSH_AUTH_SOCK", "synthetic-must-not-reach-tool")
	t.Setenv("CONCORDANCE_COLLECTION", "fixture")
	binary := searchFixture(t)
	in := searchInput{binary, "fixture", "1.36", "environment"}
	args, err := in.args()
	if err != nil {
		t.Fatal(err)
	}
	result, launched, err := runSearchCommand(t.Context(), in, args, 5*time.Second)
	if err != nil || !launched || result.ExitCode == nil || *result.ExitCode != 0 || string(result.Stdout) != "filtered" {
		t.Fatal("tool environment was not explicit")
	}
}

func TestEmptyChildAllowlistsDoNotInheritParent(t *testing.T) {
	const marker = "REWIND_TEST_UNRELATED"
	if os.Getenv(marker) != "synthetic" {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestEmptyChildAllowlistsDoNotInheritParent$")
		cmd.Env = []string{marker + "=synthetic"}
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("isolated environment test: %v: %s", err, output)
		}
		return
	}
	for name, env := range map[string][]string{"search": searchEnvironment(), "model": modelEnvironment()} {
		cmd := exec.CommandContext(t.Context(), os.Args[0])
		cmd.Env = env
		for _, pair := range cmd.Environ() {
			if strings.HasPrefix(pair, marker+"=") {
				t.Fatalf("%s inherited an unrelated parent variable", name)
			}
		}
	}
}

func TestSearchRequiresPlanBeforeLaunching(t *testing.T) {
	prev, args := flag.CommandLine, os.Args
	t.Cleanup(func() { flag.CommandLine, os.Args = prev, args })
	dir := t.TempDir()
	tool, token := searchFixture(t), filepath.Join(dir, "token")
	if err := os.WriteFile(token, []byte(strings.Repeat("a", 64)), 0600); err != nil {
		t.Fatal(err)
	}
	base := []string{"shared-trace", "--role", "bob-search", "--endpoint", "https://rewind.test",
		"--host-token-file", token, "--token-file", token, "--trace", strings.Repeat("1", 32), "--parent", strings.Repeat("2", 16),
		"--concordance-bin", tool, "--search-target", "fixture", "--search-edition", "1.36", "--search-query", "marker"}
	for name, path := range map[string]string{
		"missing flag":        "",
		"missing parent":      filepath.Join(dir, "missing", "saved.plan"),
		"regular file parent": filepath.Join(token, "saved.plan"),
		"missing filename":    filepath.Join(dir, "missing") + string(os.PathSeparator),
	} {
		t.Run(name, func(t *testing.T) {
			home := t.TempDir()
			t.Setenv("HOME", home)
			marker := filepath.Join(home, "invoked")
			flag.CommandLine = flag.NewFlagSet("shared-trace", flag.ContinueOnError)
			os.Args = base
			if path != "" {
				os.Args = append(base, "--plan-file", path)
			}
			err := run(t.Context())
			if _, statErr := os.Stat(marker); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatal("invoked search without a usable plan path")
			}
			if err == nil || !strings.Contains(err.Error(), "plan-file") {
				t.Fatal("invalid plan path was not identified", err)
			}
		})
	}
}
