//go:build unix

package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func taskFixture(t *testing.T) (taskOptions, executableInfo, executableInfo) {
	t.Helper()
	home := t.TempDir()
	model := filepath.Join(home, "claude")
	cmd := exec.CommandContext(t.Context(), "go", "build", "-o", model, "./testdata/claude")
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build model fixture: %s", b)
	}
	tool := searchFixture(t)
	t.Setenv("HOME", home)
	modelInfo, err := fingerprintExecutable(model)
	if err != nil {
		t.Fatal(err)
	}
	toolInfo, err := fingerprintExecutable(tool)
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(home, "task")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	return taskOptions{Directory: dir, Project: "demo", Run: "demo-run", Model: "fixture", ModelBinary: model, Search: searchInput{Binary: tool, Target: "fixture", Edition: "1.36"}}, modelInfo, toolInfo
}

func TestTaskFailedSearchIsReportedAndSaved(t *testing.T) {
	o, model, tool := taskFixture(t)
	o.Search.Target = "fixture<&>"
	t.Setenv("R2_SECRET_ACCESS_KEY", "never-forward-to-model")
	t.Setenv("PGSERVICE", "fixture-source")
	t.Setenv("REWIND_SERVICE_SECRET", "never-forward")
	if err := prepareTask(t.Context(), o, "Find documented facts", model, tool); err != nil {
		t.Fatal(err)
	}
	plans, err := readTaskPlans(o)
	if err != nil || len(plans) != 5 {
		t.Fatal("task did not preserve five observations", err)
	}
	wantRequest := fmt.Sprintf(`{"version":1,"tool":"concordance search","args":["search","--edition","1.36","--limit","5","--timeout","10s","--max-output-bytes","65536","--","fixture\u003c\u0026\u003e","failure"],"executable":{"sha256":"%s","bytes":%d}}`, tool.SHA256, tool.Bytes)
	if *plans[2].Capture.Request.Data != base64.StdEncoding.EncodeToString([]byte(wantRequest)) {
		t.Fatal("saved task search request bytes or executable fingerprint changed")
	}
	raw, err := base64.StdEncoding.DecodeString(*plans[2].Capture.Response.Data)
	if err != nil {
		t.Fatal(err)
	}
	var command searchResult
	if json.Unmarshal(raw, &command) != nil || command.ExitCode == nil || *command.ExitCode != 17 || *plans[2].Capture.Response.State != "present" {
		t.Fatal("failed search lost complete evidence")
	}
	raw, err = base64.StdEncoding.DecodeString(*plans[3].Capture.Request.Data)
	var request modelRequest
	if err != nil || json.Unmarshal(raw, &request) != nil || !strings.Contains(string(request.Input), "selected edition unavailable") || strings.Contains(string(request.Input), "never-forward") || strings.Contains(string(raw), "never-forward") {
		t.Fatal("report missed actual failure or forwarded secret")
	}
	raw, err = base64.StdEncoding.DecodeString(*plans[4].Capture.Response.Data)
	var answer searchResult
	var output struct {
		Result  string `json:"result"`
		IsError *bool  `json:"is_error"`
	}
	if err != nil || json.Unmarshal(raw, &answer) != nil || json.Unmarshal(answer.Stdout, &output) != nil ||
		output.IsError == nil || *output.IsError || !strings.Contains(output.Result, "requested fact remains unknown") || !strings.Contains(output.Result, "Bob reported: Search failed: selected edition unavailable") {
		t.Fatal("answer did not carry Bob's actual failure")
	}
	if err := os.Remove(o.ModelBinary); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(o.Search.Binary); err != nil {
		t.Fatal(err)
	}
	if _, err := readTaskPlans(o); err != nil {
		t.Fatal("delivery plans depend on removed tools", err)
	}
	calls, _ := os.ReadFile(filepath.Join(os.Getenv("HOME"), "model-invocations"))
	if string(calls) != "delegate\nchoose\nreport\nanswer\n" {
		t.Fatal("task reran or skipped model calls")
	}
}

func TestTaskModelFailureAndInvalidQueryKeepPrefix(t *testing.T) {
	for _, mode := range []string{"failed", "invalid", "outer", "case-variant"} {
		t.Run(mode, func(t *testing.T) {
			o, m, s := taskFixture(t)
			if err := os.WriteFile(filepath.Join(os.Getenv("HOME"), "model-fixture-mode"), []byte(mode), 0600); err != nil {
				t.Fatal(err)
			}
			if err := prepareTask(t.Context(), o, "Question", m, s); err == nil {
				t.Fatal("invalid model step continued")
			}
			plans, err := readTaskPlans(o)
			if err != nil || len(plans) != 2 {
				t.Fatal("completed prefix lost", err)
			}
			calls, _ := os.ReadFile(filepath.Join(os.Getenv("HOME"), "model-invocations"))
			if string(calls) != "delegate\nchoose\n" {
				t.Fatal("dependent work ran after failure")
			}
		})
	}
}

func TestTaskRefusesTornOrWrongScopePlans(t *testing.T) {
	o, m, s := taskFixture(t)
	if err := prepareTask(t.Context(), o, "Question", m, s); err != nil {
		t.Fatal(err)
	}
	wrong := o
	wrong.Run = "other-run"
	if _, err := readTaskPlans(wrong); err == nil {
		t.Fatal("task scope changed")
	}
	file := filepath.Join(o.Directory, taskPlanName(4))
	fifth, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte("["), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := readTaskPlans(o); err == nil {
		t.Fatal("torn observation accepted")
	}
	if err := os.WriteFile(file, fifth, 0600); err != nil {
		t.Fatal(err)
	}
	if plans, err := readTaskPlans(o); err != nil || len(plans) != 5 {
		t.Fatal("five restored observations must be valid", err)
	}
	if err := os.WriteFile(filepath.Join(o.Directory, "06.plan"), fifth, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := readTaskPlans(o); err == nil || err.Error() != "task directory must hold 1..5 saved observations" {
		t.Fatal("sixth valid plan was not refused by the count check", err)
	}
}

func TestTaskLargeSearchKeepsCaptureAndBoundsReport(t *testing.T) {
	o, m, s := taskFixture(t)
	if err := os.WriteFile(filepath.Join(os.Getenv("HOME"), "model-fixture-mode"), []byte("large"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := prepareTask(t.Context(), o, "Question", m, s); err != nil {
		t.Fatal(err)
	}
	plans, err := readTaskPlans(o)
	if err != nil || len(plans) != 5 {
		t.Fatal("task did not finish", err)
	}
	raw, err := base64.StdEncoding.DecodeString(*plans[2].Capture.Response.Data)
	var saved searchResult
	if err != nil || json.Unmarshal(raw, &saved) != nil || *plans[2].Capture.Response.State != "present" ||
		!bytes.Equal(saved.Stdout, bytes.Repeat([]byte{'x'}, 64<<10)) || !bytes.Equal(saved.Stderr, bytes.Repeat([]byte{255}, 64<<10)) {
		t.Fatal("projection changed the saved command")
	}
	raw, err = base64.StdEncoding.DecodeString(*plans[3].Capture.Request.Data)
	var request modelRequest
	var report struct {
		Notice  string       `json:"projection_notice"`
		Command searchResult `json:"command_observation"`
		Text    string       `json:"stdout_utf8"`
		Binary  *string      `json:"stderr_utf8"`
	}
	if err != nil || json.Unmarshal(raw, &request) != nil || len(request.Input) > 128<<10 || json.Unmarshal(request.Input, &report) != nil ||
		report.Notice == "" || report.Command.Outcome != "exited" || report.Text != string(saved.Stdout[:4096]) || report.Binary != nil ||
		!bytes.Equal(report.Command.Stdout, saved.Stdout[:4096]) || !bytes.Equal(report.Command.Stderr, saved.Stderr[:4096]) {
		t.Fatal("report did not identify and retain bounded text and binary prefixes")
	}
}

func TestModelInputBoundsEscapingWithoutSplittingRunes(t *testing.T) {
	handoff := strings.Repeat("a", 4095) + "雪" + strings.Repeat("<", 64<<10-4098)
	query := strings.Repeat("&", 4096)
	stdout := strings.Repeat("\x01", 64<<10)
	input := map[string]any{"handoff": handoff, "query": query, "stdout_utf8": stdout, "stderr_utf8": stdout,
		"command_observation": searchResult{Stdout: []byte(stdout), Stderr: []byte(stdout)}}
	raw, err := modelInput(input)
	var got map[string]any
	if err != nil || len(raw) > 128<<10 || json.Unmarshal(raw, &got) != nil || got["query"] != query || got["handoff"] != handoff[:4095] || got["projection_notice"] == nil {
		t.Fatal("escaped evidence changed the query, split a rune or exceeded the input bound", err)
	}
}
