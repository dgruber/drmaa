/*
   Copyright 2026 Daniel Gruber, info@gridengine.eu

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

package drmaa

import (
	"errors"
	"testing"
	"time"
)

// waitForDispatchSeconds is how long a test waits for the cluster to start a
// submitted job before it gives up and skips.
const waitForDispatchSeconds = 60

// A JobTemplate owns memory which the Go garbage collector does not manage.
// The tests below cover what happens when that memory is released and the
// template is then used again. Handing a freed or never allocated template to
// the DRMAA library is undefined behaviour, so all of these have to be
// reported as an error before any C call is made.

// TestDeleteJobTemplateInvalidatesTemplate checks that a deleted job template
// cannot be deleted or used a second time. The documented pattern is
// defer s.DeleteJobTemplate(&jt), so a caller which also deletes the template
// on an early return path handed the same freed pointer to the DRMAA library
// twice.
func TestDeleteJobTemplateInvalidatesTemplate(t *testing.T) {
	s, err := MakeSession()
	if err != nil {
		t.Fatalf("Error during MakeSession(): %s\n", err)
	}
	defer s.Exit()

	jt, errAlloc := s.AllocateJobTemplate()
	if errAlloc != nil {
		t.Fatalf("Failed allocating a new job template: %s", errAlloc)
	}

	if errDelete := s.DeleteJobTemplate(&jt); errDelete != nil {
		t.Fatalf("Error deleting the job template: %s", errDelete)
	}

	if errDelete := s.DeleteJobTemplate(&jt); errDelete == nil {
		t.Errorf("Deleting an already deleted job template reported success. " +
			"The C pointer is still set, so it was handed to " +
			"drmaa_delete_job_template() twice.")
	}

	// every method has to refuse the template instead of writing into or
	// reading from memory which is already given back
	if errSet := jt.SetRemoteCommand("/bin/sleep"); errSet == nil {
		t.Errorf("SetRemoteCommand() on a deleted job template reported success.")
	}
	if _, errGet := jt.RemoteCommand(); errGet == nil {
		t.Errorf("RemoteCommand() on a deleted job template reported success.")
	}
	if errSet := jt.SetArgs([]string{"600"}); errSet == nil {
		t.Errorf("SetArgs() on a deleted job template reported success.")
	}
	if _, errRun := s.RunJob(&jt); errRun == nil {
		t.Errorf("RunJob() with a deleted job template reported success. " +
			"A job may have been submitted from freed memory.")
	}
}

// TestJobTemplateNilAndZeroValue checks the two job templates which were never
// returned by AllocateJobTemplate(): a nil pointer and the zero value. Both
// used to reach the DRMAA library, the nil pointer as a Go nil pointer
// dereference and the zero value as a NULL job template handle.
func TestJobTemplateNilAndZeroValue(t *testing.T) {
	s, err := MakeSession()
	if err != nil {
		t.Fatalf("Error during MakeSession(): %s\n", err)
	}
	defer s.Exit()

	if errDelete := s.DeleteJobTemplate(nil); errDelete == nil {
		t.Errorf("DeleteJobTemplate(nil) reported success.")
	}
	if _, errRun := s.RunJob(nil); errRun == nil {
		t.Errorf("RunJob(nil) reported success.")
	}
	if _, errBulk := s.RunBulkJobs(nil, 1, 2, 1); errBulk == nil {
		t.Errorf("RunBulkJobs(nil, ...) reported success.")
	}

	// the zero value was never allocated, its C pointer is NULL
	var zero JobTemplate
	if errDelete := s.DeleteJobTemplate(&zero); errDelete == nil {
		t.Errorf("DeleteJobTemplate() on a job template which was never " +
			"allocated reported success.")
	}
	if _, errRun := s.RunJob(&zero); errRun == nil {
		t.Errorf("RunJob() with a job template which was never allocated " +
			"reported success.")
	}
}

// TestWaitReportsAbortedForTerminatedJob checks that HasAborted() reports
// drmaa_wifaborted(). Wait() used to call drmaa_wifsignaled() for both
// HasSignaled() and HasAborted(), which made the two flags an exact copy of
// each other. A retry policy branching on HasAborted() then cannot tell a job
// which never produced output from one which did.
//
// The expectations below are what Open Cluster Scheduler 9.0.10, 9.0.14 and
// 9.1.8 report for a job removed with TerminateJob() after it started running:
//
//	exited=false signaled=false aborted=true
//
// Note that Grid Engine classifies a removed job as aborted even though it had
// entered the running state, and that it does not surface the kill as
// drmaa_wifsignaled(). Before the fix the same job reported aborted=false,
// which is what makes this the discriminating case.
func TestWaitReportsAbortedForTerminatedJob(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping job execution test in short mode")
	}

	s, err := MakeSession()
	if err != nil {
		t.Fatalf("Error during MakeSession(): %s\n", err)
	}
	defer s.Exit()

	jt, errAlloc := s.AllocateJobTemplate()
	if errAlloc != nil {
		t.Fatalf("Failed allocating a new job template: %s", errAlloc)
	}
	defer s.DeleteJobTemplate(&jt)

	if errSet := jt.SetRemoteCommand("/bin/sleep"); errSet != nil {
		t.Fatalf("Error setting the remote command: %s", errSet)
	}
	if errSet := jt.SetArg("600"); errSet != nil {
		t.Fatalf("Error setting the argument: %s", errSet)
	}
	if errSet := jt.SetJobName("TestWaitSignaledGoDRMAATestJob"); errSet != nil {
		t.Fatalf("Error setting the job name: %s", errSet)
	}

	jobID, errRun := s.RunJob(&jt)
	if errRun != nil {
		t.Fatalf("Error submitting the job: %s", errRun)
	}
	// The job must not survive the test, whatever happens below. This has to be
	// a defer and not t.Cleanup: cleanup functions run after the deferred
	// s.Exit() above, so they would try to terminate the job through a session
	// which is already closed.
	defer s.TerminateJob(jobID)

	// the flags can only be checked on a job which really ran, so wait for the
	// cluster to dispatch it
	running := false
	for i := 0; i < waitForDispatchSeconds; i++ {
		ps, errPs := s.JobPs(jobID)
		if errPs != nil {
			t.Fatalf("Error getting the job state: %s", errPs)
		}
		if ps == PsRunning {
			running = true
			break
		}
		if ps == PsDone || ps == PsFailed {
			break
		}
		time.Sleep(time.Second)
	}
	if !running {
		t.Skipf("The cluster did not start the job within %d seconds, so the "+
			"signalled job path cannot be tested here.", waitForDispatchSeconds)
	}

	if errTerm := s.TerminateJob(jobID); errTerm != nil {
		t.Fatalf("Error terminating the running job: %s", errTerm)
	}

	ji, errWait := s.Wait(jobID, TimeoutWaitForever)
	if errWait != nil {
		t.Fatalf("Error waiting for the terminated job: %s", errWait)
	}

	t.Logf("exited=%v exitStatus=%d signaled=%v terminationSignal=%q aborted=%v coreDump=%v",
		ji.HasExited(), ji.ExitStatus(), ji.HasSignaled(),
		ji.TerminationSignal(), ji.HasAborted(), ji.HasCoreDump())

	if !ji.HasAborted() {
		t.Errorf("HasAborted() is false for a job which was removed with " +
			"TerminateJob(). The DRM reports such a job through " +
			"drmaa_wifaborted(), so HasAborted() is most likely still computed " +
			"from drmaa_wifsignaled().")
	}
	if ji.HasExited() {
		t.Errorf("HasExited() is true for a job which never ran to completion.")
	}
	if ji.HasSignaled() {
		t.Errorf("HasSignaled() is true for a job removed with TerminateJob().")
	}
}

// TestWaitReportsAbortedForJobDeletedWhilePending covers a job which never
// ran. drmaa_wait() returns DRMAA_ERRNO_NO_RUSAGE for it but has filled in the
// status and removed the job from the session already, so Wait() has to
// return the JobInfo together with the error. It used to return only the
// error, which lost the status of the job for good.
func TestWaitReportsAbortedForJobDeletedWhilePending(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping job execution test in short mode")
	}

	s, err := MakeSession()
	if err != nil {
		t.Fatalf("Error during MakeSession(): %s\n", err)
	}
	defer s.Exit()

	jt, errAlloc := s.AllocateJobTemplate()
	if errAlloc != nil {
		t.Fatalf("Failed allocating a new job template: %s", errAlloc)
	}
	defer s.DeleteJobTemplate(&jt)

	jt.SetRemoteCommand("/bin/sleep")
	jt.SetArg("600")
	jt.SetJobSubmissionState(HoldState)

	jobID, errRun := s.RunJob(&jt)
	if errRun != nil {
		t.Fatalf("Error submitting the job: %s", errRun)
	}
	defer s.TerminateJob(jobID)

	if errTerm := s.TerminateJob(jobID); errTerm != nil {
		t.Fatalf("Error terminating the pending job: %s", errTerm)
	}

	ji, errWait := s.Wait(jobID, waitForDispatchSeconds)
	var drmaaErr *Error
	if !errors.As(errWait, &drmaaErr) || drmaaErr.ID != NoRusage {
		t.Fatalf("Wait() for a job deleted while pending returned %v, "+
			"expected a NoRusage error", errWait)
	}
	if !ji.HasAborted() || ji.HasExited() || ji.HasSignaled() {
		t.Errorf("exited=%v signaled=%v aborted=%v, expected only aborted",
			ji.HasExited(), ji.HasSignaled(), ji.HasAborted())
	}
	if ji.JobID() != jobID {
		t.Errorf("JobID() is %q, expected %q", ji.JobID(), jobID)
	}
	if ji.ResourceUsage() == nil || len(ji.ResourceUsage()) != 0 {
		t.Errorf("ResourceUsage() is %v, expected an empty map", ji.ResourceUsage())
	}
}

// TestWaitReportsSignaledJob covers a job which ran and was killed by a
// signal. HasAborted() used to be true for it as well.
func TestWaitReportsSignaledJob(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping job execution test in short mode")
	}

	s, err := MakeSession()
	if err != nil {
		t.Fatalf("Error during MakeSession(): %s\n", err)
	}
	defer s.Exit()

	jt, errAlloc := s.AllocateJobTemplate()
	if errAlloc != nil {
		t.Fatalf("Failed allocating a new job template: %s", errAlloc)
	}
	defer s.DeleteJobTemplate(&jt)

	jt.SetRemoteCommand("/bin/sh")
	jt.SetArgs([]string{"-c", "kill -9 $$"})

	jobID, errRun := s.RunJob(&jt)
	if errRun != nil {
		t.Fatalf("Error submitting the job: %s", errRun)
	}
	defer s.TerminateJob(jobID)

	ji, errWait := s.Wait(jobID, waitForDispatchSeconds)
	if errWait != nil {
		if e, isDrmaaError := errWait.(*Error); isDrmaaError && e.ID == ExitTimeout {
			t.Skipf("The cluster did not run the job within %d seconds.", waitForDispatchSeconds)
		}
		t.Fatalf("Error waiting for the job: %s", errWait)
	}
	if !ji.HasSignaled() || ji.TerminationSignal() != "SIGKILL" {
		t.Errorf("signaled=%v signal=%q, expected SIGKILL", ji.HasSignaled(), ji.TerminationSignal())
	}
	if ji.HasAborted() || ji.HasExited() {
		t.Errorf("aborted=%v exited=%v for a job killed by a signal", ji.HasAborted(), ji.HasExited())
	}
}

// TestWaitReportsNormalExit covers the other end of Wait(): a job which runs to
// completion and returns a non-zero exit code. Wait() had no test at all, which
// is why the drmaa_wifaborted() defect above could survive, so this also gives
// HasExited(), ExitStatus() and ResourceUsage() their first coverage.
func TestWaitReportsNormalExit(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping job execution test in short mode")
	}

	s, err := MakeSession()
	if err != nil {
		t.Fatalf("Error during MakeSession(): %s\n", err)
	}
	defer s.Exit()

	jt, errAlloc := s.AllocateJobTemplate()
	if errAlloc != nil {
		t.Fatalf("Failed allocating a new job template: %s", errAlloc)
	}
	defer s.DeleteJobTemplate(&jt)

	if errSet := jt.SetRemoteCommand("/bin/sh"); errSet != nil {
		t.Fatalf("Error setting the remote command: %s", errSet)
	}
	if errSet := jt.SetArgs([]string{"-c", "exit 7"}); errSet != nil {
		t.Fatalf("Error setting the arguments: %s", errSet)
	}
	if errSet := jt.SetJobName("TestWaitExitCodeGoDRMAATestJob"); errSet != nil {
		t.Fatalf("Error setting the job name: %s", errSet)
	}

	jobID, errRun := s.RunJob(&jt)
	if errRun != nil {
		t.Fatalf("Error submitting the job: %s", errRun)
	}
	defer s.TerminateJob(jobID)

	// a bounded timeout, so that a cluster which cannot run the job to
	// completion makes the test skip instead of blocking forever
	ji, errWait := s.Wait(jobID, waitForDispatchSeconds)
	if errWait != nil {
		if e, isDrmaaError := errWait.(*Error); isDrmaaError && e.ID == ExitTimeout {
			t.Skipf("The cluster did not complete the job within %d seconds, so "+
				"the exit code path cannot be tested here.", waitForDispatchSeconds)
		}
		t.Fatalf("Error waiting for the job: %s", errWait)
	}

	t.Logf("exited=%v exitStatus=%d signaled=%v aborted=%v usage=%v",
		ji.HasExited(), ji.ExitStatus(), ji.HasSignaled(),
		ji.HasAborted(), ji.ResourceUsage())

	if !ji.HasExited() {
		t.Errorf("HasExited() is false for a job which ran to completion.")
	}
	if ji.ExitStatus() != 7 {
		t.Errorf("ExitStatus() is %d, expected 7.", ji.ExitStatus())
	}
	if ji.HasAborted() {
		t.Errorf("HasAborted() is true for a job which ran to completion.")
	}
	if ji.HasSignaled() {
		t.Errorf("HasSignaled() is true for a job which exited normally.")
	}
	if ji.JobID() == "" {
		t.Errorf("JobID() is empty for a completed job.")
	}
	if len(ji.ResourceUsage()) == 0 {
		t.Errorf("ResourceUsage() is empty for a completed job.")
	}
}
