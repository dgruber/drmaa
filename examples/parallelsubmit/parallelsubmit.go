// parallelsubmit submits many jobs concurrently from goroutines that share
// one DRMAA session and waits for all of them, also concurrently.
package main

import (
	"flag"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/dgruber/drmaa"
)

func main() {
	jobCount := flag.Int("jobs", 100, "number of jobs to submit")
	workers := flag.Int("workers", 8, "number of goroutines submitting jobs")
	flag.Parse()

	session, err := drmaa.MakeSession()
	if err != nil {
		fmt.Fprintf(os.Stderr, "creating DRMAA session: %v\n", err)
		os.Exit(1)
	}
	defer session.Exit()

	start := time.Now()
	jobIDs := submitJobs(&session, *jobCount, *workers)
	fmt.Printf("submitted %d jobs with %d goroutines in %v\n",
		len(jobIDs), *workers, time.Since(start).Round(time.Millisecond))

	failed := waitForJobs(&session, jobIDs)
	fmt.Printf("%d jobs finished, %d failed, total %v\n",
		len(jobIDs), failed, time.Since(start).Round(time.Millisecond))
}

// submitJobs submits jobCount jobs from workers goroutines. Each goroutine
// uses its own job template, the session is shared.
func submitJobs(session *drmaa.Session, jobCount, workers int) []string {
	var mu sync.Mutex
	var wg sync.WaitGroup
	jobIDs := make([]string, 0, jobCount)
	jobNumbers := make(chan int)

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			jt, err := session.AllocateJobTemplate()
			if err != nil {
				fmt.Fprintf(os.Stderr, "allocating job template: %v\n", err)
				return
			}
			defer session.DeleteJobTemplate(&jt)
			jt.SetRemoteCommand("/bin/sleep")
			jt.SetArg("1")
			jt.SetOutputPath(":/dev/null")
			jt.SetJoinFiles(true)

			for n := range jobNumbers {
				jt.SetJobName(fmt.Sprintf("parallel-%d", n))
				jobID, err := session.RunJob(&jt)
				if err != nil {
					fmt.Fprintf(os.Stderr, "submitting job %d: %v\n", n, err)
					continue
				}
				mu.Lock()
				jobIDs = append(jobIDs, jobID)
				mu.Unlock()
			}
		}()
	}
	for n := 0; n < jobCount; n++ {
		jobNumbers <- n
	}
	close(jobNumbers)
	wg.Wait()
	return jobIDs
}

// waitForJobs waits for all jobs in one goroutine per job and returns the
// number of jobs which did not exit with 0.
func waitForJobs(session *drmaa.Session, jobIDs []string) int {
	var mu sync.Mutex
	var wg sync.WaitGroup
	failed := 0

	for _, jobID := range jobIDs {
		wg.Add(1)
		go func(jobID string) {
			defer wg.Done()
			info, err := session.Wait(jobID, drmaa.TimeoutWaitForever)
			if err == nil && info.HasExited() && info.ExitStatus() == 0 {
				return
			}
			mu.Lock()
			failed++
			mu.Unlock()
		}(jobID)
	}
	wg.Wait()
	return failed
}
