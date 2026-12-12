/*
   Copyright 2026 Daniel Gruber

   Redistribution and use in source and binary forms, with or without
   modification, are permitted provided that the following conditions are
   met:

      * Redistributions of source code must retain the above copyright
   notice, this list of conditions and the following disclaimer.
      * Redistributions in binary form must reproduce the above
   copyright notice, this list of conditions and the following disclaimer
   in the documentation and/or other materials provided with the
   distribution.

   THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS
   "AS IS" AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT
   LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR
   A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT
   OWNER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL,
   SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT
   LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE,
   DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY
   THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
   (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
   OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
*/

package geparser

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dgruber/drmaa"
)

// A library must never terminate the process of its caller. The functions
// below used to call log.Fatal(), and therefore os.Exit(1), when qstat could
// not be executed. That cannot be observed from inside the same process, so
// the check re-runs the test binary as a child process and inspects how the
// child terminated.

// subprocessEnv marks the child process run of the test below.
const subprocessEnv = "GODRMAA_QSTAT_SUBPROCESS"

// Exit codes the child uses to report what it observed. Anything else,
// in particular the 1 of log.Fatal, means the library killed the process.
const (
	exitReturnedError = 3
	exitReturnedNil   = 4
)

// TestGetClusterJobsStatusDoesNotExitOnQstatFailure verifies that a failing
// qstat call is reported as an error instead of terminating the caller. The
// child process runs with an empty PATH, so qstat cannot be found.
func TestGetClusterJobsStatusDoesNotExitOnQstatFailure(t *testing.T) {
	if os.Getenv(subprocessEnv) == "1" {
		if _, err := GetClusterJobsStatus(); err != nil {
			os.Exit(exitReturnedError)
		}
		os.Exit(exitReturnedNil)
	}

	cmd := exec.Command(os.Args[0],
		"-test.run=TestGetClusterJobsStatusDoesNotExitOnQstatFailure")
	// an empty PATH makes exec.Command("qstat", ...) fail to start
	cmd.Env = append(os.Environ(), subprocessEnv+"=1", "PATH=")

	out, err := cmd.CombinedOutput()
	exitCode := 0
	if err != nil {
		exitErr, isExitErr := err.(*exec.ExitError)
		if !isExitErr {
			t.Fatalf("Could not run the test binary as a child process: %s", err)
		}
		exitCode = exitErr.ExitCode()
	}

	switch exitCode {
	case exitReturnedError:
		// expected, GetClusterJobsStatus() returned an error and returned control
	case exitReturnedNil:
		t.Errorf("GetClusterJobsStatus() returned a nil error although qstat "+
			"could not be executed. Child output: %s", out)
	default:
		t.Errorf("GetClusterJobsStatus() terminated the process with exit code %d "+
			"instead of returning an error. A library must not call log.Fatal() or "+
			"os.Exit(). Child output: %s", exitCode, out)
	}
}

// resetJobStatusCache empties the shared cache so that a test starts from a
// known state and does not leave entries behind for the next one.
func resetJobStatusCache(t *testing.T) {
	t.Helper()

	cacheMutex.Lock()
	defer cacheMutex.Unlock()
	cachedJobStatus = map[string]jobStatusCache{}
}

// TestJobStatusCacheConcurrentAccess drives the shared job status cache from
// several goroutines at once. One goroutine per observed job is the natural
// way to use gestatus, and the cache used to be an unsynchronized global map.
// Without the mutex the Go runtime aborts the whole process with
// "fatal error: concurrent map writes", which is a throw and not a panic, so
// recover() cannot turn it into a test failure. Run with -race to also catch
// the read/write races which the runtime detector does not always report.
func TestJobStatusCacheConcurrentAccess(t *testing.T) {
	resetJobStatusCache(t)
	t.Cleanup(func() { resetJobStatusCache(t) })

	const (
		goroutines = 8
		iterations = 250
	)

	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				// distinct ids keep the writers hitting different buckets,
				// a shared id keeps them hitting the same one
				storeJobStatusInCache(fmt.Sprintf("%d.%d", worker, i), InternalJobStatus{})
				storeJobStatusInCache("shared", InternalJobStatus{})
				getValidJobStatusFromCache("shared")
			}
		}(g)
	}
	wg.Wait()
}

// TestJobStatusCacheEvictsExpiredEntries verifies that the cache does not grow
// without bound. Entries used to be added and never removed, so a long running
// process which polls many different jobs retained a full InternalJobStatus,
// including every environment variable of the job, for every job id it ever
// queried.
func TestJobStatusCacheEvictsExpiredEntries(t *testing.T) {
	resetJobStatusCache(t)
	t.Cleanup(func() { resetJobStatusCache(t) })

	const expiredEntries = 100

	cacheMutex.Lock()
	for i := 0; i < expiredEntries; i++ {
		cachedJobStatus[fmt.Sprintf("expired%d", i)] = jobStatusCache{
			lastUpdate: time.Now().Add(-2 * cacheValidity),
		}
	}
	cacheMutex.Unlock()

	storeJobStatusInCache("fresh", InternalJobStatus{})

	cacheMutex.RLock()
	size := len(cachedJobStatus)
	_, freshFound := cachedJobStatus["fresh"]
	cacheMutex.RUnlock()

	if !freshFound {
		t.Errorf("The entry just stored is not in the cache.")
	}
	if size != 1 {
		t.Errorf("Cache holds %d entries after storing one fresh entry, expected 1. "+
			"%d expired entries were not reaped.", size, size-1)
	}
}

// TestJobStatusCacheExpiry checks that an entry older than cacheValidity is
// reported as a cache miss, so that a new qstat call is made.
func TestJobStatusCacheExpiry(t *testing.T) {
	resetJobStatusCache(t)
	t.Cleanup(func() { resetJobStatusCache(t) })

	storeJobStatusInCache("fresh", InternalJobStatus{})
	if _, found := getValidJobStatusFromCache("fresh"); !found {
		t.Errorf("A freshly stored entry is reported as a cache miss.")
	}

	cacheMutex.Lock()
	cachedJobStatus["stale"] = jobStatusCache{
		lastUpdate: time.Now().Add(-2 * cacheValidity),
	}
	cacheMutex.Unlock()

	if _, found := getValidJobStatusFromCache("stale"); found {
		t.Errorf("An entry older than %s is reported as a cache hit.", cacheValidity)
	}
	if _, found := getValidJobStatusFromCache("neverstored"); found {
		t.Errorf("An entry which was never stored is reported as a cache hit.")
	}
}

// ---------------------------------------------------------------------------
// qstat -xml parsing. The documents in testdata/<version> are unmodified
// qstat -xml output of Open Cluster Scheduler 9.0.14 and 9.1.8; the file
// names say how the job was submitted (see JB_submission_command_line).
// ---------------------------------------------------------------------------

// ocsVersions are the Open Cluster Scheduler versions in testdata.
var ocsVersions = []string{"9.0.14", "9.1.8"}

func readFixture(t *testing.T, version, name string) []byte {
	t.Helper()
	doc, err := os.ReadFile(filepath.Join("testdata", version, name))
	if err != nil {
		t.Fatal(err)
	}
	return doc
}

func parseFixture(t *testing.T, version, name string) InternalJobStatus {
	t.Helper()
	ijs, err := parseXML(readFixture(t, version, name))
	if err != nil {
		t.Fatalf("%s/%s: %v", version, name, err)
	}
	return ijs
}

// localTime parses an ISO time stamp of the fixtures like qstat meant it.
func localTime(t *testing.T, value string) time.Time {
	t.Helper()
	ts, err := time.ParseInLocation(isoTimeLayout, value, time.Local)
	if err != nil {
		t.Fatal(err)
	}
	return ts
}

func expectStrings(t *testing.T, what string, got, want []string) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s: got %q, want %q", what, got, want)
	}
}

func TestParseXMLAcceptsAllJobFixtures(t *testing.T) {
	for _, version := range ocsVersions {
		files, err := filepath.Glob(filepath.Join("testdata", version, "job_*.xml"))
		if err != nil || len(files) == 0 {
			t.Fatalf("no fixtures for %s: %v", version, err)
		}
		for _, file := range files {
			parseFixture(t, version, filepath.Base(file))
		}
	}
}

func TestParseXMLScriptJobWithMailAndHardRequests(t *testing.T) {
	expected := map[string]struct {
		number     int64
		submission string
		start      string
		queue      string
	}{
		"9.0.14": {19, "2026-12-11T07:55:12.338395", "2026-12-11T07:55:12.339952", "all.q@drmaarev-9014"},
		"9.1.8":  {18, "2026-12-11T07:54:52.088212", "2026-12-11T07:54:52.089697", "all.q@drmaarev-918"},
	}
	for _, version := range ocsVersions {
		want := expected[version]
		v := parseFixture(t, version, "job_script_mail_hardreq.xml")

		if GetJobNumber(&v) != want.number || GetJobName(&v) != "binjob" {
			t.Errorf("%s: job %d %q", version, GetJobNumber(&v), GetJobName(&v))
		}
		if GetScriptFile(&v) != "/tmp/job.sh" || GetAccount(&v) != "myacct" || !IsMergeStderr(&v) {
			t.Errorf("%s: script %q account %q merge %v", version,
				GetScriptFile(&v), GetAccount(&v), IsMergeStderr(&v))
		}
		expectStrings(t, version+" args", GetJobArgs(&v), []string{"arg one", "two"})
		expectStrings(t, version+" mail", GetMailingAdresses(&v), []string{"a@x.org", "b@y.org"})

		names, values := GetHardRequests(&v)
		expectStrings(t, version+" hard request names", names, []string{"h_rt"})
		expectStrings(t, version+" hard request values", values, []string{"3600"})

		if got := GetSubmissionTime(&v); !got.Equal(localTime(t, want.submission)) {
			t.Errorf("%s: submission time %v", version, got)
		}
		if got := GetStartTime(&v); !got.Equal(localTime(t, want.start)) {
			t.Errorf("%s: start time %v", version, got)
		}
		if got := GetDeadline(&v); got.Unix() != 0 {
			t.Errorf("%s: deadline %v, want Epoch", version, got)
		}
		if GetTaskCount(&v) != 1 {
			t.Errorf("%s: task count %d", version, GetTaskCount(&v))
		}

		resources, usage := GetUsageList(&v, 0)
		if len(resources) == 0 || len(resources) != len(usage) || resources[0] != "wallclock" {
			t.Errorf("%s: usage %q %q", version, resources, usage)
		}

		gdil := GetGDIL(&v, 0)
		if gdil == nil || len(*gdil) != 1 || (*gdil)[0].QueueName != want.queue || (*gdil)[0].Slots != 1 {
			t.Errorf("%s: gdil %+v", version, gdil)
		}
		if IsBinary(&v) || IsArray(&v) || IsImmediate(&v) || IsNoShell(&v) {
			t.Errorf("%s: script job has binary/array/immediate/no shell flag", version)
		}
	}
}

func TestParseXMLDefaultMailAddress(t *testing.T) {
	for _, version := range ocsVersions {
		v := parseFixture(t, version, "job_pe_range.xml")
		mail := GetMailingAdresses(&v)
		if len(mail) != 1 || !strings.HasPrefix(mail[0], "root@") {
			t.Errorf("%s: mail %q, want the job owner only", version, mail)
		}
	}
}

func TestParseXMLParallelEnvironmentRange(t *testing.T) {
	for _, version := range ocsVersions {
		v := parseFixture(t, version, "job_pe_range.xml")
		if GetParallelEnvironmentRequest(&v) != "make" ||
			GetParallelEnvironmentMin(&v) != 2 ||
			GetParallelEnvironmentMax(&v) != 4 ||
			GetParallelEnvironmentStep(&v) != 1 {
			t.Errorf("%s: pe %q %d-%d step %d", version, GetParallelEnvironmentRequest(&v),
				GetParallelEnvironmentMin(&v), GetParallelEnvironmentMax(&v),
				GetParallelEnvironmentStep(&v))
		}
	}
}

func TestParseXMLJobTypeFlags(t *testing.T) {
	tests := []struct {
		fixture                           string
		binary, noShell, array, immediate bool
	}{
		{"job_binary_noshell.xml", true, true, false, false},
		{"job_immediate.xml", true, false, false, true},
		{"job_array_3_tasks.xml", true, false, true, false},
		{"job_script_mail_hardreq.xml", false, false, false, false},
	}
	for _, version := range ocsVersions {
		for _, tc := range tests {
			v := parseFixture(t, version, tc.fixture)
			if IsBinary(&v) != tc.binary || IsNoShell(&v) != tc.noShell ||
				IsArray(&v) != tc.array || IsImmediate(&v) != tc.immediate {
				t.Errorf("%s/%s: binary %v no shell %v array %v immediate %v", version, tc.fixture,
					IsBinary(&v), IsNoShell(&v), IsArray(&v), IsImmediate(&v))
			}
		}
	}
}

func TestParseXMLArrayJobTasks(t *testing.T) {
	lastStart := map[string]string{
		"9.0.14": "2026-12-11T07:52:51.425387",
		"9.1.8":  "2026-12-11T07:52:51.266798",
	}
	for _, version := range ocsVersions {
		v := parseFixture(t, version, "job_array_3_tasks.xml")
		if GetTaskCount(&v) != 3 {
			t.Fatalf("%s: task count %d", version, GetTaskCount(&v))
		}
		if got := GetTaskStartTime(&v, 2); !got.Equal(localTime(t, lastStart[version])) {
			t.Errorf("%s: start of the third task %v", version, got)
		}
		for _, outside := range []int{-1, 3} {
			if GetTaskStartTime(&v, outside).Unix() != 0 || GetGDIL(&v, outside) != nil {
				t.Errorf("%s: task position %d must give nothing", version, outside)
			}
			if resources, _ := GetUsageList(&v, outside); resources != nil {
				t.Errorf("%s: usage of task position %d: %q", version, outside, resources)
			}
		}
		if gdil := GetGDIL(&v, 2); gdil == nil || len(*gdil) != 1 {
			t.Errorf("%s: gdil of the third task %+v", version, gdil)
		}
	}
}

func TestParseXMLPendingJobs(t *testing.T) {
	for _, version := range ocsVersions {
		v := parseFixture(t, version, "job_pending_hold.xml")
		if GetTaskCount(&v) != 0 || GetStartTime(&v).Unix() != 0 || GetGDIL(&v, 0) != nil {
			t.Errorf("%s: pending job has started tasks", version)
		}
		if GetSubmissionTime(&v).Year() != 2026 {
			t.Errorf("%s: submission time %v", version, GetSubmissionTime(&v))
		}

		v = parseFixture(t, version, "job_pending_start_at.xml")
		if got := GetExecutionTime(&v); !got.Equal(localTime(t, "2030-12-24T12:00:00")) {
			t.Errorf("%s: requested start time (-a) %v", version, got)
		}
	}
}

func TestParseXMLSpecialCharacters(t *testing.T) {
	for _, version := range ocsVersions {
		v := parseFixture(t, version, "job_special_chars.xml")
		if GetJobName(&v) != "a<b>&c" {
			t.Errorf("%s: job name %q", version, GetJobName(&v))
		}
		args := GetJobArgs(&v)
		if len(args) < 2 || args[0] != `<x>&"q"` || args[1] != "umlaut-\u00e4" {
			t.Errorf("%s: args %q", version, args)
		}
	}
}

func TestParseXMLUnknownJob(t *testing.T) {
	fixtures := map[string][]string{
		"9.0.14": {"unknown.xml"},
		// 9.1.8 does not accept "<job>.<task>" with qstat -j
		"9.1.8": {"unknown.xml", "job4_1.xml"},
	}
	for _, version := range ocsVersions {
		for _, fixture := range fixtures[version] {
			_, err := parseXML(readFixture(t, version, fixture))
			var drmaaErr *drmaa.Error
			if !errors.As(err, &drmaaErr) || drmaaErr.ID != drmaa.InvalidJob {
				t.Errorf("%s/%s: got %v, want an InvalidJob error", version, fixture, err)
			}
		}
	}
}

func TestParseXMLReportsUnderlyingError(t *testing.T) {
	_, err := parseXML([]byte("<detailed_job_info><djob_info><element>" +
		"<JB_job_number>no number</JB_job_number></element></djob_info></detailed_job_info>"))
	if err == nil || errors.Unwrap(err) == nil || !strings.Contains(err.Error(), "no number") {
		t.Errorf("got %v, want the wrapped unmarshal error", err)
	}
}

func TestParseXMLToleratesControlCharactersAndInvalidUTF8(t *testing.T) {
	doc := string(readFixture(t, "9.1.8", "job_script_mail_hardreq.xml"))
	doc = strings.Replace(doc, "<ST_name>arg one</ST_name>", "<ST_name>arg\x1bone\xff</ST_name>", 1)
	v, err := parseXML([]byte(doc))
	if err != nil {
		t.Fatal(err)
	}
	expectStrings(t, "args", GetJobArgs(&v), []string{"arg?one?", "two"})
}

func TestParseQstatXMLListsRunningAndPendingJobs(t *testing.T) {
	pending := map[string]int{"9.0.14": 3, "9.1.8": 2}
	for _, version := range ocsVersions {
		qjl, err := parseQstatXML(readFixture(t, version, "qstat.xml"))
		if err != nil {
			t.Fatalf("%s: %v", version, err)
		}
		if len(qjl.JobList) != 10 || len(qjl.PendingJobList) != pending[version] {
			t.Errorf("%s: %d running, %d pending", version, len(qjl.JobList), len(qjl.PendingJobList))
		}
		for _, job := range qjl.PendingJobList {
			if job.JBjobnumber == 0 || !strings.Contains(job.State, "qw") {
				t.Errorf("%s: pending job %+v", version, job)
			}
		}
	}
}

func TestParseTime(t *testing.T) {
	tests := []struct {
		value string
		want  time.Time
	}{
		{"2026-12-11T07:54:52.089697", time.Date(2026, 12, 11, 7, 54, 52, 89697000, time.Local)},
		{"2030-12-24T12:00:00", time.Date(2030, 12, 24, 12, 0, 0, 0, time.Local)},
		{"1386075683", time.Unix(1386075683, 0)},
		{"1386075683000", time.Unix(1386075683, 0)},
		{"1386075683000123", time.Unix(1386075683, 123000)},
		{"0", time.Unix(0, 0)},
		{"", time.Unix(0, 0)},
		{"yesterday", time.Unix(0, 0)},
	}
	for _, tc := range tests {
		if got := parseTime(tc.value); !got.Equal(tc.want) {
			t.Errorf("parseTime(%q) = %v, want %v", tc.value, got, tc.want)
		}
	}
}

func TestGetMbind(t *testing.T) {
	tests := map[int]string{0: "no_bind", 1: "no_bind", 2: "cores", 3: "cores:strict", 4: "round_robin", 99: "no_bind"}
	for mbind, want := range tests {
		var v InternalJobStatus
		v.Jobinf.Element.JbMbind = mbind
		if got := GetMbind(&v); got != want {
			t.Errorf("GetMbind(%d) = %q, want %q", mbind, got, want)
		}
	}
}

func TestEmptyListsHaveNoEmptyEntries(t *testing.T) {
	var v InternalJobStatus
	if len(GetJobArgs(&v)) != 0 || len(GetMailingAdresses(&v)) != 0 {
		t.Errorf("args %q mail %q", GetJobArgs(&v), GetMailingAdresses(&v))
	}
}

func TestJobNumber(t *testing.T) {
	valid := map[string]string{"4": "4", "4.1": "4", "123.45": "123"}
	for id, want := range valid {
		if got, err := jobNumber(id); err != nil || got != want {
			t.Errorf("jobNumber(%q) = %q, %v", id, got, err)
		}
	}
	for _, id := range []string{"", "-help", "3,4", "4*", " 4", "4.", ".1", "4.1.2", "4.x", "name"} {
		_, err := jobNumber(id)
		var drmaaErr *drmaa.Error
		if !errors.As(err, &drmaaErr) || drmaaErr.ID != drmaa.InvalidArgument {
			t.Errorf("jobNumber(%q): got %v, want an InvalidArgument error", id, err)
		}
	}
}

// fakeQstat puts a qstat script first in PATH which writes its arguments
// to the returned file and then runs body.
func fakeQstat(t *testing.T, body string) (argsFile string) {
	t.Helper()
	dir := t.TempDir()
	argsFile = filepath.Join(dir, "args")
	script := "#!/bin/sh\necho \"$@\" > " + argsFile + "\n" + body + "\n"
	if err := os.WriteFile(filepath.Join(dir, "qstat"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return argsFile
}

func TestGetJobStatusByIDUsesJobNumberOfTaskID(t *testing.T) {
	fixture, err := filepath.Abs(filepath.Join("testdata", "9.1.8", "job_array_3_tasks.xml"))
	if err != nil {
		t.Fatal(err)
	}
	argsFile := fakeQstat(t, "cat "+fixture)

	v, err := GetJobStatusByID("4.2")
	if err != nil {
		t.Fatal(err)
	}
	if GetTaskCount(&v) != 3 {
		t.Errorf("task count %d", GetTaskCount(&v))
	}
	args, _ := os.ReadFile(argsFile)
	if strings.TrimSpace(string(args)) != "-xml -j 4" {
		t.Errorf("qstat called with %q", args)
	}
}

func TestGetJobStatusByIDRejectsInvalidIDWithoutCallingQstat(t *testing.T) {
	argsFile := fakeQstat(t, "exit 0")
	if _, err := GetJobStatusByID("-help"); err == nil {
		t.Error("expected an error")
	}
	if _, err := os.Stat(argsFile); err == nil {
		t.Error("qstat was called")
	}
}

func TestGetJobStatusByIDUnknownJob(t *testing.T) {
	fixture, err := filepath.Abs(filepath.Join("testdata", "9.1.8", "unknown.xml"))
	if err != nil {
		t.Fatal(err)
	}
	fakeQstat(t, "cat "+fixture)
	_, err = GetJobStatusByID("99999")
	var drmaaErr *drmaa.Error
	if !errors.As(err, &drmaaErr) || drmaaErr.ID != drmaa.InvalidJob {
		t.Errorf("got %v, want an InvalidJob error", err)
	}
}

func TestQstatTimeout(t *testing.T) {
	fakeQstat(t, "exec sleep 30")
	saved := qstatTimeout
	qstatTimeout = 200 * time.Millisecond
	defer func() { qstatTimeout = saved }()

	started := time.Now()
	_, err := GetClusterJobsStatus()
	if err == nil || !strings.Contains(err.Error(), "did not finish") {
		t.Errorf("got %v, want a timeout error", err)
	}
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Errorf("returned after %v", elapsed)
	}
}
