go-drmaa
========
[![GoDoc](http://img.shields.io/badge/godoc-reference-blue.svg)](http://godoc.org/github.com/dgruber/drmaa)
[![Apache V2 License](http://img.shields.io/badge/license-BSD-blue.svg)](https://github.com/dgruber/drmaa/blob/master/COPYING)
[![Go Report Card](http://goreportcard.com/badge/github.com/dgruber/drmaa)](https://goreportcard.com/report/github.com/dgruber/drmaa)

Submit, watch and control cluster jobs from Go. go-drmaa talks to the
cluster scheduler through its [DRMAA](http://drmaa.org) C library
(`libdrmaa.so`), so a program does not have to call `qsub` or `qstat` and
parse their output.

Tested with [Open Cluster Scheduler](https://github.com/hpc-gridware/clusterscheduler)
9.0.14 and 9.1.8 and [Gridware Cluster Scheduler](https://www.hpc-gridware.com/)
9.1.6: the complete test suite runs against a live cluster of each version.

## Why go-drmaa ##

* **Parallel without pain.** One session can be shared by many goroutines.
  Submitting jobs and waiting for them in parallel takes a few lines, see
  below and [examples/parallelsubmit](examples/parallelsubmit). In C the same
  needs pthreads, mutexes, fixed size buffers and manual cleanup.
* **As fast as C.** go-drmaa adds no measurable overhead to `libdrmaa.so`;
  the limit is the scheduler, not the language (see the table).
* **Small and easy to deploy.** One binary (2.4 MB) linked against
  `libdrmaa.so`, no JVM or Python installation on the submit host, and the
  smallest memory use after C.
* **Readable, maintainable code.** Go errors instead of error codes and
  diagnosis buffers, `defer` for cleanup, and the usual Go tooling (tests,
  race detector, static analysis).

```go
s, _ := drmaa.MakeSession()
defer s.Exit()

var wg sync.WaitGroup
for i := 0; i < 100; i++ {
    wg.Add(1)
    go func() {
        defer wg.Done()
        jt, _ := s.AllocateJobTemplate()
        defer s.DeleteJobTemplate(&jt)
        jt.SetRemoteCommand("/bin/sleep")
        jt.SetArg("10")
        jobID, err := s.RunJob(&jt)
        if err != nil {
            log.Print(err)
            return
        }
        info, err := s.Wait(jobID, drmaa.TimeoutWaitForever)
        if err == nil {
            fmt.Println(jobID, "exit status", info.ExitStatus())
        }
    }()
}
wg.Wait()
```

The same submission program in each language, all using `libdrmaa.so` of
Gridware Cluster Scheduler 9.1.6 on one node (14 cores, arm64). Each run
submits 2,000 jobs on hold; the jobs per second are the median of three runs:

| Binding                               | 1 thread | 8 threads | 32 threads | Memory  |
|---------------------------------------|---------:|----------:|-----------:|--------:|
| C                                     |      376 |       982 |        483 |    7 MB |
| **Go (go-drmaa)**                     |  **386** |   **921** |    **323** | **10 MB** |
| Python (drmaa-python 0.7.9)           |      396 |       652 |        471 |   19 MB |
| Java (Java DRMAA of GCS, OpenJDK 21)  |      495 |       395 |        475 |   47 MB |

Memory is the peak RSS of a process that submits 100 jobs with 8 threads.
Single runs differed by up to 5x, so the jobs per second of the bindings
are the same within the spread: the qmaster sets the limit. Moderate
parallelism helps (8 threads about doubled the rate of C and Go), many
threads do not.

## Supported schedulers ##

go-drmaa works with every cluster scheduler that provides a DRMAA 1.0
`libdrmaa.so`. It was originally developed with Univa Grid Engine and
earlier versions were tested with Torque and
[SLURM](https://github.com/natefoo/slurm-drmaa) (see the `--torque` and
`--slurm` options of `build.sh`).

The `gestatus` subpackage gives detailed job information from `qstat -xml`
and works only with Grid Engine based schedulers (Open Cluster Scheduler,
Gridware Cluster Scheduler).

DRMAA version 2 adds cluster monitoring and job session management. DRMAA
and DRMAA2 are not compatible; the Go DRMAA2 library is
[drmaa2os](https://github.com/dgruber/drmaa2os).

## Behaviour changes since v1.0.0 ##

The following bug fixes change what existing programs observe. No function
signature changed. Tested with Open Cluster Scheduler 9.0.14 and 9.1.8.

* `JobInfo.HasAborted()` now reports `drmaa_wifaborted()`. It used to return
  the value of `HasSignaled()`. With Open Cluster Scheduler:

  | Job ended by                              | `HasSignaled()` | `HasAborted()` before | `HasAborted()` now |
  |-------------------------------------------|-----------------|-----------------------|--------------------|
  | normal exit                               | false           | false                 | false              |
  | `TerminateJob()` / qdel while running     | false           | false                 | **true**           |
  | `TerminateJob()` / qdel while pending     | false           | no JobInfo, see below | **true**           |
  | a signal (`kill -9`, `h_rt` limit, ...)   | true            | **true**              | **false**          |

  Code which used `HasAborted()` to detect jobs killed by a signal has to
  use `HasSignaled()`.
* `Session.Wait()` returns the `JobInfo` together with the `NoRusage` error
  for a job without resource usage (a job deleted while pending). It used to
  return an empty `JobInfo`, and the job could not be waited for again.
  Code which checks `err != nil` first behaves as before.
* `JobTemplate.SetStartTime()` writes the DRMAA date format
  (`YYYY/MM/DD hh:mm:ss`, local time) instead of seconds since Epoch, which
  the DRM rejected at submission time. `StartTime()` reads both forms.
* `SetArgs()`, `SetEnv()` and `SetEmail()` with an empty slice clear the
  attribute. They used to keep the previous values.
* Job IDs with blanks, `,`, `*` or control characters are rejected with
  `InvalidArgument` by `JobPs()`, `Wait()`, `Control()` (and the
  `TerminateJob()`, `SuspendJob()`, ... helpers) and `Synchronize()`.
  libdrmaa used to act on the leading number only (`"12,13"` is job 12).
* `Control()` with an unknown action returns `InvalidArgument` instead of
  suspending the job.
* `SetNativeSpecification()` rejects line breaks, vertical tabs and form
  feeds (they make libdrmaa of Grid Engine overflow a buffer). Setters
  reject strings with NUL bytes, which used to be cut silently.
* `RunBulkJobs()` returns an error together with the job IDs read so far if
  the job ID list cannot be read completely.
* Job template values longer than 1024 bytes are read back completely.
* Errors without a diagnosis text from libdrmaa carry the standard error
  text; unknown error codes are reported as `InternalError`. `StrError()`
  of an unknown ID no longer returns the text for success.
* gestatus: `JobArgs()`, `MailAdresses()` and the `Destination*()` lists no
  longer start with empty entries, and `GetClusterJobs()` also returns
  pending jobs. Accessors which were empty with Open Cluster Scheduler 9.x
  (hard requests, parallel environment range, job type flags, resource
  usage, time stamps) return the values now.

## Compilation ##

First download the package:

~~~
   export GOPATH=${GOPATH:-~/src/go}
   mkdir -p $GOPATH
   go get -d github.com/dgruber/drmaa
   cd $GOPATH/github.com/dgruber/drmaa
~~~

Next, we need to compile the code.

For Univa Grid Engine and original SGE:

~~~
   source /path/to/grid/engine/installation/default/settings.sh
   ./build.sh
   cd examples/simplesubmit
   go build
   export LD_LIBRARY_PATH=$SGE_ROOT/lib/lx-amd64
   ./simplesubmit
~~~

For Son of Grid Engine ("loveshack"):

~~~
   source /path/to/grid/engine/installation/default/settings.sh
   ./build.sh --sog
   cd examples/simplesubmit
   go build
   export LD_LIBRARY_PATH=$SGE_ROOT/lib/lx-amd64
   ./simplesubmit
~~~


For [Torque](https://github.com/adaptivecomputing/torque/tree/master/src/drmaa):

If your Torque drmaa.h header file is not located under /usr/include/torque,
you will have to modify the build.sh script before running it.

~~~
   ./build.sh --torque
   cd examples/simplesubmit
   go build
   ./simplesubmit
~~~

For [SLURM](https://apps.man.poznan.pl/trac/slurm-drmaa) and [the updated 
SLURM C drmaa binding](https://github.com/natefoo/slurm-drmaa)

~~~
   ./build.sh --slurm /usr/local
~~~


The example program submits a sleep job into the system and prints out detailed
job information as soon as the job is started.

Other examples, built and run the same way:

* [simplesubmit](examples/simplesubmit): submit a job and wait for it
* [simplearrayjob](examples/simplearrayjob): submit an array job
* [parallelsubmit](examples/parallelsubmit): submit many jobs from goroutines
  sharing one session and wait for all of them
  (`./parallelsubmit -jobs 200 -workers 8`)

## Short Introduction in Go DRMAA ##

Go DRMAA applications need to open a DRMAA session before the DRMAA calls
can be executed. Opening a DRMAA session usually establishes a connection
to the cluster scheduler (distributed resource manager). Hence if no more
DRMAA calls are made the Exit() method of the session must be executed.
This tears down the connection. When an application does not call the Exit()
method this can leave a communication handle open on the cluster scheduler
side (which can take a while to be removed automatically). It should
be always avoided not to call Exit(). In Go the **defer** statement can be
used but remember that the function is not executed when an *os.Exit()* call 
is made.

Creating a DRMAA session:

    s, err := drmaa.MakeSession()

Usually jobs and job workflows are submitted within DRMAA applications.
In order to submit a job first a job template needs to be allocated:

    jt, errJT := s.AllocateJobTemplate()
    if errJT != nil {
       fmt.Printf("Error during allocating a new job template: %s\n", errJT)
       return
    }

Underneath a C job template is allocated which is out-of-scope of the
Go system. Hence it must be ensured that the job template is deleted
when it is not used anymore. Also here the Go **defer** statement is useful.

    // prevent memory leaks by freeing the allocated C job template at the end
    defer s.DeleteJobTemplate(&jt)

The job template contains the specification of the job, like the command
to be executed and its parameters. Those can be set by the setter methods
of the job.

    // set the application to submit
    jt.SetRemoteCommand("sleep")
    // set the parameter (use SetArgs() when having more parameters)
    jt.SetArg("1")

A job can be executed with the session **RunJob()** method. If the same
command should be executed many times, running it as a job array 
would make sense. In Grid Engine each instance gets a task ID assigned
which the job can see in the SGE_TASK_ID environment variable (which 
is set to **unknown** for normal jobs). This task ID can be used for 
finding the right data set the job (array job task) needs to process.
Submitting an array job is done with the **RunBulkJobs()** method.


    jobID, errSubmit := s.RunJob(&jt)

    // submitting 1000 instances of the same job
    jobIDs, errBulkSubmit := s.RunBulkJobs(&jt, 1, 1000, 1)

A job state can also be changed (suspended / resumed / put in hold / deleted):

    errTerm := s.TerminateJob(jobID)

The JobInfo data structure contains the runtime information of the 
job, like exit status or the amount of used resources (memory / IO / etc.).
The JobInfo data structure can be get with the **Wait()** method.

    jinfo, errWait := s.Wait(jobID, drmaa.TimeoutWaitForever)

For more details please consult the documentation and the DRMAA 
standard [specifications](https://www.ogf.org/ogf/doku.php/standards/standards).

More examples can be found on my blog at http://www.gridengine.eu.
