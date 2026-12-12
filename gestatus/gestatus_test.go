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

package gestatus

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dgruber/drmaa"
)

// fakeQstat puts a qstat script first in PATH which prints the given
// file of the parser's testdata directory.
func fakeQstat(t *testing.T, version, fixture string) {
	t.Helper()
	doc, err := filepath.Abs(filepath.Join("private_gestatus", "testdata", version, fixture))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	script := "#!/bin/sh\ncat " + doc + "\n"
	if err := os.WriteFile(filepath.Join(dir, "qstat"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

func TestGetClusterJobsListsRunningAndPendingJobs(t *testing.T) {
	for version, pending := range map[string]int{"9.0.14": 3, "9.1.8": 2} {
		fakeQstat(t, version, "qstat.xml")
		cjs, err := GetClusterJobs()
		if err != nil {
			t.Fatalf("%s: %v", version, err)
		}
		jobs := cjs.AllJobs()
		if len(jobs) != 10+pending {
			t.Fatalf("%s: %d jobs", version, len(jobs))
		}
		if jobs[0].State != "r" || !strings.HasPrefix(jobs[0].StartTime, "2026-12-11-") {
			t.Errorf("%s: first job %+v", version, jobs[0])
		}
		if last := jobs[len(jobs)-1]; !strings.HasSuffix(last.State, "qw") {
			t.Errorf("%s: last job %+v, want a pending job", version, last)
		}
	}
}

func TestGetClusterJobsReturnsParseError(t *testing.T) {
	fakeQstat(t, "9.1.8", "job_pe_range.xml")
	if _, err := GetClusterJobs(); err == nil {
		t.Error("expected an error for a document which is no job list")
	}
}

func TestGetJobDestinationLists(t *testing.T) {
	for version, host := range map[string]string{"9.0.14": "drmaarev-9014", "9.1.8": "drmaarev-918"} {
		fakeQstat(t, version, "job_pe_range.xml")
		js, err := GetJob("13")
		if err != nil {
			t.Fatalf("%s: %v", version, err)
		}
		if got := js.DestinationHostList(); !reflect.DeepEqual(got, []string{host}) {
			t.Errorf("%s: hosts %q", version, got)
		}
		if got := js.DestinationQueueInstanceList(); !reflect.DeepEqual(got, []string{"all.q@" + host}) {
			t.Errorf("%s: queue instances %q", version, got)
		}
		if got := js.DestinationSlotsList(); len(got) != 1 {
			t.Errorf("%s: slots %q", version, got)
		}
		if js.ParallelEnvironment() != "make" || js.ParallelEnvironmentMax() != 4 {
			t.Errorf("%s: pe %q max %d", version, js.ParallelEnvironment(), js.ParallelEnvironmentMax())
		}
		if js.RunTime() <= 0 {
			t.Errorf("%s: run time %v", version, js.RunTime())
		}
	}
}

// ---------------------------------------------------------------------------
// Live test against the cluster the environment points to. It submits a
// few jobs and is therefore only run with GESTATUS_LIVE_TEST=1.
// ---------------------------------------------------------------------------

func waitForState(t *testing.T, s *drmaa.Session, jobID string, want drmaa.PsType) {
	t.Helper()
	for i := 0; i < 120; i++ {
		state, err := s.JobPs(jobID)
		if err != nil {
			t.Fatalf("JobPs(%s): %v", jobID, err)
		}
		if state == want {
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatalf("job %s did not reach state %s", jobID, want)
}

func runJob(t *testing.T, s *drmaa.Session, native string, args ...string) []string {
	t.Helper()
	jt, err := s.AllocateJobTemplate()
	if err != nil {
		t.Fatal(err)
	}
	defer s.DeleteJobTemplate(&jt)
	jt.SetRemoteCommand("/bin/sleep")
	jt.SetArgs(args)
	jt.SetJobName("gestatus")
	jt.SetOutputPath(":/dev/null")
	jt.SetJoinFiles(true)
	if native != "" {
		jt.SetNativeSpecification(native)
	}
	var ids []string
	if strings.Contains(native, "-t ") {
		ids, err = s.RunBulkJobs(&jt, 1, 2, 1)
	} else {
		var id string
		id, err = s.RunJob(&jt)
		ids = []string{id}
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		for _, id := range ids {
			s.Control(id, drmaa.Terminate)
		}
	})
	return ids
}

func TestLiveCluster(t *testing.T) {
	if os.Getenv("GESTATUS_LIVE_TEST") != "1" {
		t.Skip("set GESTATUS_LIVE_TEST=1 to run against the cluster")
	}
	s, err := drmaa.MakeSession()
	if err != nil {
		t.Fatal(err)
	}
	// a cleanup and not a defer: cleanups run after the test function
	// returned, in reverse order, so the jobs are deleted before the
	// session ends
	t.Cleanup(func() { s.Exit() })

	single := runJob(t, &s, "-l h_rt=600 -M a@x.org,b@y.org", "600")[0]
	array := runJob(t, &s, "-t 1-2", "600")
	held := runJob(t, &s, "-h", "600")[0]

	waitForState(t, &s, single, drmaa.PsRunning)
	waitForState(t, &s, array[1], drmaa.PsRunning)
	waitForState(t, &s, held, drmaa.PsUserOnHold)

	js, err := GetJobStatus(&s, single)
	if err != nil {
		t.Fatalf("GetJobStatus(%s): %v", single, err)
	}
	if strconv.FormatInt(js.JobID(), 10) != single || js.JobName() != "gestatus" {
		t.Errorf("job %d %q", js.JobID(), js.JobName())
	}
	if !reflect.DeepEqual(js.JobArgs(), []string{"600"}) {
		t.Errorf("args %q", js.JobArgs())
	}
	if !reflect.DeepEqual(js.MailAdresses(), []string{"a@x.org", "b@y.org"}) {
		t.Errorf("mail %q", js.MailAdresses())
	}
	if names, values := js.HardRequests(); !reflect.DeepEqual(names, []string{"h_rt"}) ||
		!reflect.DeepEqual(values, []string{"600"}) {
		t.Errorf("hard requests %q %q", names, values)
	}
	if since := time.Since(js.StartTime()); since < 0 || since > 5*time.Minute {
		t.Errorf("start time %v", js.StartTime())
	}
	if since := time.Since(js.SubmissionTime()); since < 0 || since > 5*time.Minute {
		t.Errorf("submission time %v", js.SubmissionTime())
	}
	if len(js.DestinationHostList()) != 1 || js.TasksCount() != 1 {
		t.Errorf("hosts %q tasks %d", js.DestinationHostList(), js.TasksCount())
	}
	if js.IsArrayJob() {
		t.Error("single job reported as array job")
	}

	// array task IDs as returned by RunBulkJobs
	ajs, err := GetJobStatus(&s, array[1])
	if err != nil {
		t.Fatalf("GetJobStatus(%s): %v", array[1], err)
	}
	if !ajs.IsArrayJob() || ajs.TasksCount() != 2 {
		t.Errorf("array job: array %v tasks %d", ajs.IsArrayJob(), ajs.TasksCount())
	}
	if _, err := GetJob(array[0]); err != nil {
		t.Errorf("GetJob(%s): %v", array[0], err)
	}

	hjs, err := GetJob(held)
	if err != nil {
		t.Fatalf("GetJob(%s): %v", held, err)
	}
	if hjs.TasksCount() != 0 || time.Since(hjs.SubmissionTime()) > 5*time.Minute {
		t.Errorf("held job: tasks %d submitted %v", hjs.TasksCount(), hjs.SubmissionTime())
	}

	_, err = GetJob("999999")
	var drmaaErr *drmaa.Error
	if !errors.As(err, &drmaaErr) || drmaaErr.ID != drmaa.InvalidJob {
		t.Errorf("unknown job: got %v, want an InvalidJob error", err)
	}

	cjs, err := GetClusterJobs()
	if err != nil {
		t.Fatal(err)
	}
	found := map[string]bool{}
	for _, job := range cjs.AllJobs() {
		found[strconv.FormatInt(job.Number, 10)] = true
	}
	for _, id := range []string{single, strings.Split(array[0], ".")[0], held} {
		if !found[id] {
			t.Errorf("job %s missing in GetClusterJobs()", id)
		}
	}
}
