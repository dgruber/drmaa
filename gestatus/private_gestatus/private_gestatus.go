/*
   Copyright 2013 Daniel Gruber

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


   This module contains Grid Engine specific code for getting much
   more detailed job information than plain DRMAA1 is able to show.
   This is done by parsing the qstat -xml output.

   Note: This works on Univa Grid Engine 8.1 (tested with 8.1.7) and 8.2.
*/

// Package geparser contains functions for parsing Univa Grid Engine
// qstat -xml output. Note that those functions are not for using
// directly by the user of the gestatus library.
package geparser

/* Outsoure the XML parsing to a separate file,
   because the XML structs are exported but should not
   be visible for the user.
*/
import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/dgruber/drmaa"
)

// cacheValidity is how long a cached qstat result is handed out before
// a new qstat call is made.
const cacheValidity = 5 * time.Second

// qstatTimeout bounds every qstat call. Without a reachable qmaster qstat
// keeps retrying instead of failing. It is a variable for the tests.
var qstatTimeout = 60 * time.Second

// isoTimeLayout is the time stamp format of qstat -xml in Open Cluster
// Scheduler 9.x. The time is printed in the local time zone of the host
// qstat runs on and carries no zone information.
const isoTimeLayout = "2006-01-02T15:04:05.999999999"

// Bits of JB_type, see source/libs/sgeobj/sge_job.h of Open Cluster
// Scheduler. Open Cluster Scheduler 9.x reports the job type only in
// JB_type, older Grid Engine versions also in dedicated elements.
const (
	jobTypeImmediate = 0x01
	jobTypeBinary    = 0x40
	jobTypeArray     = 0x80
	jobTypeNoShell   = 0x100
)

// cachedJobStatus is shared by all callers of GetJobStatus, which are
// typically one goroutine per observed job, hence the mutex. Entries are
// dropped once they are older than cacheValidity, see storeJobStatusInCache.
var (
	cacheMutex      sync.RWMutex
	cachedJobStatus = map[string]jobStatusCache{}
)

func getValidJobStatusFromCache(jobID string) (ijs InternalJobStatus, found bool) {
	cacheMutex.RLock()
	defer cacheMutex.RUnlock()

	/* only running jobs are cached */
	if cjs, found := cachedJobStatus[jobID]; found {
		if time.Since(cjs.lastUpdate) <= cacheValidity {
			/* valid cache */
			return cjs.jobStatus, true
		}
	}
	return ijs, false
}

// storeJobStatusInCache remembers the job status of the given job and
// removes all entries which are expired. Reaping on write keeps the cache
// at the size of the set of jobs observed within cacheValidity, instead of
// growing with every job id ever queried.
func storeJobStatusInCache(jobID string, js InternalJobStatus) {
	cacheMutex.Lock()
	defer cacheMutex.Unlock()

	for id, cjs := range cachedJobStatus {
		if time.Since(cjs.lastUpdate) > cacheValidity {
			delete(cachedJobStatus, id)
		}
	}
	cachedJobStatus[jobID] = jobStatusCache{time.Now(), js}
}

// Unix converts a time from Epoch to Go time. It checks whether the
// timestamp is milliseconds or seconds since Epoch.
func Unix(value, unused int64) time.Time {
	// Open Cluster Scheduler (OCS) uses 6 digits more
	if value > 222001201000000 {
		return time.Unix(value/1000000, value%1000000*1000)
	}
	// Old Univa Grid Engine uses 3 digits more
	if value > 631152000000 {
		// must be millisecond time stamp (ms since Epoch at 1.1.1990)
		return time.Unix(int64(value/1000), 0)
	}
	// Sun Grid Engine uses seconds since Epoch
	return time.Unix(value, 0)
}

// parseTime converts a time stamp of the qstat -xml output into Go time.
// Up to Univa Grid Engine 8.x it is an integer (seconds, milliseconds or
// microseconds since Epoch, see Unix), Open Cluster Scheduler 9.x prints
// an ISO 8601 date without time zone. Empty or unknown values give the
// Epoch, which is what the integer value 0 gives.
func parseTime(value string) time.Time {
	value = strings.TrimSpace(value)
	if i, err := strconv.ParseInt(value, 10, 64); err == nil {
		return Unix(i, 0)
	}
	if t, err := time.ParseInLocation(isoTimeLayout, value, time.Local); err == nil {
		return t
	}
	return Unix(0, 0)
}

// JBEnvElem is a Grid Engine internal datatype
type JBEnvElem struct {
	// VAvariable is Grid Engine internal data
	VAvariable string `xml:"VA_variable"`
	// VAvalue is Grid Engine internal data
	VAvalue string `xml:"VA_value"`
	// VAaccessSpecifier is Grid Engine internal data
	VAaccessSpecifier int `xml:"VA_access_specifier"`
}

// JBEnvList is a Grid Engine internal datatype
type JBEnvList struct {
	// JBEnvElement is Grid Engine internal data
	JBEnvElement []JBEnvElem `xml:"element"`
}

// JBJobArgsElement is a Grid Engine internal datatype
type JBJobArgsElement struct {
	// STname is Grid Engine internal data
	STname string `xml:"ST_name"`
	// STpos  is Grid Engine internal data
	STpos int `xml:"ST_pos"`
	// STaccessSpecifier is Grid Engine internal data
	STaccessSpecifier int `xml:"ST_access_specifier"`
}

// JBJobArgs is a Grid Engine internal datatype
type JBJobArgs struct {
	// JBjobArgs is Grid Engine internal data
	JBjobArgs []JBJobArgsElement `xml:"element"`
}

// JATScaledElements is a Grid Engine internal datatype
type JATScaledElements struct {
	// UAname is Grid Engine internal data
	UAname string `xml:"UA_name"`
	// UAvalue  is Grid Engine internal data
	UAvalue string `xml:"UA_value"`
}

// JATScaledUsageList is a Grid Engine internal datatype
// This is 8.1.7 compatible but not 8.2 (use here Events)
type JATScaledUsageList struct {
	// JATscaled82 is Grid Engine internal data
	JATscaled82 []JATScaledElements `xml:"Events"`
	// JATscaled is Grid Engine internal data
	JATscaled []JATScaledElements `xml:"scaled"`
}

// JGBinding is a Grid Engine internal datatype
type JGBinding struct {
	// JGbindingElement is Grid Engine internal data
	JGbindingElement BNElement `xml:"binding"`
}

// GDILElement is a Grid Engine internal datatype
type GDILElement struct {
	// JGqname is Grid Engine internal data
	JGqname string `xml:"JG_qname"`
	// JGqversion is Grid Engine internal data
	JGqversion string `xml:"JG_qversion"`
	// JGqhostname is Grid Engine internal data
	JGqhostname string `xml:"JG_qhostname"`
	// JGslots is Grid Engine internal data
	JGslots int `xml:"JG_slots"`
	// JGqueue is Grid Engine internal data
	JGqueue string `xml:"JG_queue"`
	// JGtagslavejob is Grid Engine internal data
	JGtagslavejob int `xml:"JG_tag_slave_job"`
	// JGticket is Grid Engine internal data
	JGticket float64 `xml:"JG_ticket"`
	// JGoticket is Grid Engine internal data
	JGoticket float64 `xml:"JG_oticket"`
	// JGfticket is Grid Engine internal data
	JGfticket float64 `xml:"JG_fticket"`
	// JGsticket is Grid Engine internal data
	JGsticket float64 `xml:"JG_sticket"`
	// JGjcoticket is Grid Engine internal data
	JGjcoticket float64 `xml:"JG_jcoticket"`
	// JGjcfticket is Grid Engine internal data
	JGjcfticket float64 `xml:"JG_jcfticket"`
	// JGbinding is Grid Engine internal data
	JGbinding JGBinding `xml:"JG_binding"`
}

// JATGDIL is a Grid Engine internal datatype
type JATGDIL struct {
	// GdilElement is Grid Engine internal data
	GdilElement []GDILElement `xml:"element"`
}

// JBJaSublist is a Grid Engine internal datatype
type JBJaSublist struct {
	// JATstatus is Grid Engine internal data
	JATstatus int `xml:"JAT_status"`
	// JATtasknumber is Grid Engine internal data
	JATtasknumber int `xml:"JAT_task_number"`
	// JATscaledusagelist is Grid Engine internal data
	JATscaledusagelist JATScaledUsageList `xml:"JAT_scaled_usage_list"`
	// JATstarttime is Grid Engine internal data. It is an integer time
	// stamp up to Univa Grid Engine 8.x and an ISO 8601 date in Open
	// Cluster Scheduler 9.x, see parseTime.
	JATstarttime string `xml:"JAT_start_time"`
	// JATgranteddestinidentifierlist is Grid Engine internal data
	JATgranteddestinidentifierlist JATGDIL `xml:"JAT_granted_destin_identifier_list"`
}

// JBJaTasks is a Grid Engine internal datatype
// This is 8.1.7 compatible. In 8.2 it was changed to "element".
type JBJaTasks struct {
	// JaTaskSublist82 is Grid Engine internal data
	JaTaskSublist82 []JBJaSublist `xml:"element"`
	// JaTaskSublist is Grid Engine internal data
	JaTaskSublist []JBJaSublist `xml:"ulong_sublist"`
}

// TaskidRange is a Grid Engine internal datatype
type TaskidRange struct {
	// RNmin is Grid Engine internal data
	RNmin int `xml:"RN_min"`
	// RNmax is Grid Engine internal data
	RNmax int `xml:"RN_max"`
	// RNstep is Grid Engine internal data
	RNstep int `xml:"RN_step"`
}

// JBJAStructure is a Grid Engine internal datatype
type JBJAStructure struct {
	// TaskIDrange is Grid Engine internal data
	TaskIDrange TaskidRange `xml:"task_id_range"`
}

// BNElement is a Grid Engine internal datatype
type BNElement struct {
	// BNstrategy is Grid Engine internal data
	BNstrategy string `xml:"BN_strategy"`
	// BNtype is Grid Engine internal data
	BNtype int `xml:"BN_type"`
	// BNparameterN is Grid Engine internal data
	BNparameterN int `xml:"BN_parameter_n"`
	// BNparameterSocket is Grid Engine internal data
	BNparameterSocket int `xml:"BN_parameter_socket"`
	// BNparameterCoreOffset is Grid Engine internal data
	BNparameterCoreOffset int `xml:"BN_parameter_core_offset"`
	// BNparameterStridingStepSize is Grid Engine internal data
	BNparameterStridingStepSize int `xml:"BN_parameter_striding_step_size"`
	// BNparameterExplicit is Grid Engine internal data
	BNparameterExplicit string `xml:"BN_parameter_explicit"`
	// BNparameterNlocal is Grid Engine internal data
	BNparameterNlocal int `xml:"BN_parameter_nlocal"`
}

// JBBinding is a Grid Engine internal datatype
type JBBinding struct {
	// BindingElement is Grid Engine internal data
	BindingElement BNElement `xml:"element"`
}

// MRElement is a Grid Engine internal datatype
// one element of the mail address list
type MRElement struct {
	// User is Grid Engine internal data
	User string `xml:"MR_user"`
	// Host is Grid Engine internal data
	Host string `xml:"MR_host"`
}

// JBMailList is a Grid Engine internal datatype
// list of mail addresses
type JBMailList struct {
	// MailElement is Grid Engine internal data
	MailElement []MRElement `xml:"element"`
	// MailElement9 is Grid Engine internal data. Open Cluster Scheduler
	// 9.x uses this element name for addresses given with -M.
	MailElement9 []MRElement `xml:"mail_list"`
}

// JBHard is a Grid Engine internal datatype
// hard resource request list
type JBHard struct {
	// HardResourceRequest is Grid Engine internal data
	HardResourceRequest []HardElement `xml:"element"`
}

// JBRequestSetList is a Grid Engine internal datatype. Open Cluster
// Scheduler 9.x keeps the resource requests in request sets, one per
// scope (global, master, slave) instead of JB_hard_resource_list.
type JBRequestSetList struct {
	// RequestSets is Grid Engine internal data
	RequestSets []JRSElement `xml:"ulong_sublist"`
}

// JRSElement is a Grid Engine internal datatype
// one request set of Open Cluster Scheduler 9.x
type JRSElement struct {
	// Scope is Grid Engine internal data (0 is the global scope)
	Scope int `xml:"JRS_scope"`
	// HardResourceRequest is Grid Engine internal data
	HardResourceRequest []HardElement `xml:"JRS_hard_resource_list>qstat_l_requests"`
}

// HardElement is a Grid Engine internal datatype
// one element of a hard request -hard -l
type HardElement struct {
	// Name is Grid Engine internal data
	Name string `xml:"CE_name"`
	// ValType is Grid Engine internal data
	ValType int `xml:"CE_valtype"`
	// StringVal is Grid Engine internal data
	StringVal string `xml:"CE_stringval"`
	// DoubleVal is Grid Engine internal data
	DoubleVal float64 `xml:"CE_doubleval"`
	// Consumable is Grid Engine internal data
	Consumable int `xml:"CE_consumable"`
}

// RangeElement is a Grid Engine internal datatype
type RangeElement struct {
	// RnMin is Grid Engine internal data
	RnMin int64 `xml:"RN_min"`
	// RnMax is Grid Engine internal data
	RnMax int64 `xml:"RN_max"`
	// RnStep is Grid Engine internal data
	RnStep int64 `xml:"RN_step"`
}

// JBPERange is a Grid Engine internal datatype
type JBPERange struct {
	// Range is Grid Engine internal data
	Range RangeElement `xml:"element"`
	// Range9 is Grid Engine internal data (Open Cluster Scheduler 9.x)
	Range9 RangeElement `xml:"ranges"`
}

// Element is a Grid Engine internal datatype
type Element struct {
	// JbJobNumber is Grid Engine internal data
	JbJobNumber int64 `xml:"JB_job_number"`
	// JbAr is Grid Engine internal data
	JbAr int `xml:"JB_ar"`
	// JbExecFile is Grid Engine internal data
	JbExecFile string `xml:"JB_exec_file"`
	// JbSubmissionTime is Grid Engine internal data
	JbSubmissionTime string `xml:"JB_submission_time"`
	// JbOwner is Grid Engine internal data
	JbOwner string `xml:"JB_owner"`
	// JbUID is Grid Engine internal data
	JbUID int `xml:"JB_uid"`
	// JbGroup is Grid Engine internal data
	JbGroup string `xml:"JB_group"`
	// JbGid is Grid Engine internal data
	JbGid int `xml:"JB_gid"`
	// JbAccount is Grid Engine internal data
	JbAccount string `xml:"JB_account"`
	// JbMergeStderr is Grid Engine internal data
	JbMergeStderr bool `xml:"JB_merge_stderr"`
	// JbNotify is Grid Engine internal data
	JbNotify string `xml:"JB_notify"`
	// JbJobName is Grid Engine internal data
	JbJobName string `xml:"JB_job_name"`
	// JbJobShare is Grid Engine internal data
	JbJobShare int `xml:"JB_job_share"`
	// JbEnvList is Grid Engine internal data
	JbEnvList JBEnvList `xml:"JB_env_list"`
	// JbJobArgs is Grid Engine internal data
	JbJobArgs JBJobArgs `xml:"JB_job_args"`
	// JbScriptFile is Grid Engine internal data
	JbScriptFile string `xml:"JB_script_file"`
	// JbJaTasks is Grid Engine internal data
	JbJaTasks JBJaTasks `xml:"JB_ja_tasks"`
	// JbDeadline is Grid Engine internal data, see parseTime
	JbDeadline string `xml:"JB_deadline"`
	// JbExecutionTime is Grid Engine internal data, see parseTime
	JbExecutionTime string `xml:"JB_execution_time"`
	// JbCheckpointAttr is Grid Engine internal data
	JbCheckpointAttr string `xml:"JB_checkpoint_attr"`
	// JbCheckpointIntvl is Grid Engine internal data
	JbCheckpointIntvl int `xml:"JB_checkpoint_interval"`
	// JbReserve is Grid Engine internal data
	JbReserve bool `xml:"JB_reserve"`
	// JbMailOptions is Grid Engine internal data
	JbMailOptions string `xml:"JB_mail_options"`
	// JbPriority is Grid Engine internal data
	JbPriority int `xml:"JB_priority"`
	// JbRestart is Grid Engine internal data
	JbRestart int `xml:"JB_restart"`
	// JbVerify is Grid Engine internal data
	JbVerify int `xml:"JB_verify"`
	// JbScriptSize is Grid Engine internal data
	JbScriptSize int `xml:"JB_script_size"`
	// JbVerifySuitableQueues is Grid Engine internal data
	JbVerifySuitableQueues int `xml:"JB_verify_suitable_queues"`
	// JbSoftWallclockGmt is Grid Engine internal data
	JbSoftWallclockGmt int `xml:"JB_soft_wallclock_gmt"`
	// JbHardWallclockGmt is Grid Engine internal data
	JbHardWallclockGmt int `xml:"JB_hard_wallclock_gmt"`
	// JbHardResourceRequest is Grid Engine internal data
	JbHardResourceRequest JBHard `xml:"JB_hard_resource_list"`
	// JbRequestSetList is Grid Engine internal data (Open Cluster
	// Scheduler 9.x)
	JbRequestSetList JBRequestSetList `xml:"JB_request_set_list"`
	// JbOverrideTickets is Grid Engine internal data
	JbOverrideTickets int `xml:"JB_override_tickets"`
	// JbVersion is Grid Engine internal data
	JbVersion int `xml:"JB_version"`
	// JbJaStructure is Grid Engine internal data
	JbJaStructure JBJAStructure `xml:"JB_ja_structure"`
	// JbType is Grid Engine internal data
	JbType int `xml:"JB_type"`
	// JbBinding is Grid Engine internal data
	JbBinding JBBinding `xml:"JB_binding"`
	// JbMbind is Grid Engine internal data
	JbMbind int `xml:"JB_mbind"`
	// JbIsBinary is Grid Engine internal data
	JbIsBinary bool `xml:"JB_is_binary"`
	// JbNoShell is Grid Engine internal data
	JbNoShell bool `xml:"JB_no_shell"`
	// JbIsArray is Grid Engine internal data
	JbIsArray bool `xml:"JB_is_array"`
	// JbIsImmediate is Grid Engine internal data
	JbIsImmediate bool `xml:"JB_is_immediate"`
	// JbJcName is Grid Engine internal data
	JbJcName string `xml:"JB_jc_name"`
	// JbMailList is Grid Engine internal data
	JbMailList JBMailList `xml:"JB_mail_list"`
	// JbPe is Grid Engine internal data
	JbPe string `xml:"JB_pe"`
	// JbPeRange is Grid Engine internal data
	JbPeRange JBPERange `xml:"JB_pe_range"`
}

// DjobInfo is a Grid Engine internal datatype
type DjobInfo struct {
	// Element is Grid Engine internal data
	Element Element `xml:"element"`
}

// InternalJobStatus contains scheduler messages and djob_info
type InternalJobStatus struct {
	// XMLName is Grid Engine internal data
	XMLName xml.Name `xml:"detailed_job_info"`
	// Jobinf is Grid Engine internal data
	Jobinf DjobInfo `xml:"djob_info"`
}

// -----------------------------------------------

// GDIL is a Grid Engine internal datatype
type GDIL struct {
	// QueueName is Grid Engine internal data
	QueueName string
	// Slots is Grid Engine internal data
	Slots int
	// Ticket is Grid Engine internal data
	Ticket float64
	// OverrideTicket is Grid Engine internal data
	OverrideTicket float64
	// FunctionalTicket is Grid Engine internal data
	FunctionalTicket float64
	// SharetreeTicket is Grid Engine internal data
	SharetreeTicket float64
}

// -----------------------------------------------
// XML of "qstat -xml" without parameters
// -----------------------------------------------

// QstatJob is a Grid Engine internal datatype
type QstatJob struct {
	// JBjobnumber is Grid Engine internal data
	JBjobnumber int64 `xml:"JB_job_number"`
	// JATprio is Grid Engine internal data
	JATprio float64 `xml:"JAT_prio"`
	// JBname is Grid Engine internal data
	JBname string `xml:"JB_name"`
	// JBowner is Grid Engine internal data
	JBowner string `xml:"JB_owner"`
	// State is Grid Engine internal data
	State string `xml:"state"`
	// JATstarttime is Grid Engine internal data
	JATstarttime string `xml:"JAT_start_time"`
	// QueueName is Grid Engine internal data
	QueueName string `xml:"queue_name"`
	// JClassName is Grid Engine internal data
	JClassName string `xml:"jclass_name"`
	// Slots is Grid Engine internal data
	Slots int64 `xml:"slots"`
}

// QstatJobInfoList is a Grid Engine internal datatype
type QstatJobInfoList struct {
	// XMLName is Grid Engine internal data
	XMLName xml.Name `xml:"job_info"`
	// JobList is Grid Engine internal data
	// contains the jobs listed in queue_info (running jobs)
	JobList []QstatJob `xml:"queue_info>job_list"`
	// PendingJobList is Grid Engine internal data
	// contains the jobs listed in job_info (pending jobs)
	PendingJobList []QstatJob `xml:"job_info>job_list"`
}

// -----------------------------------------------
// Wrapper functions
// -----------------------------------------------

// GetJobName return the name of the job.
func GetJobName(v *InternalJobStatus) string {
	return v.Jobinf.Element.JbJobName
}

// GetJobNumber returns the ID of the job.
func GetJobNumber(v *InternalJobStatus) int64 {
	return v.Jobinf.Element.JbJobNumber
}

// GetExecFileName returns the command of the job.
func GetExecFileName(v *InternalJobStatus) string {
	return v.Jobinf.Element.JbExecFile
}

// GetJobArgs returns the arguments of the remote command.
func GetJobArgs(v *InternalJobStatus) []string {
	args := make([]string, 0, len(v.Jobinf.Element.JbJobArgs.JBjobArgs))
	for _, i := range v.Jobinf.Element.JbJobArgs.JBjobArgs {
		args = append(args, i.STname)
	}
	return args
}

// GetScriptFile return the job script executed.
func GetScriptFile(v *InternalJobStatus) string {
	return v.Jobinf.Element.JbScriptFile
}

// GetAdvanceReservationID returns the advance reservation ID the job has
// requested.
func GetAdvanceReservationID(v *InternalJobStatus) int {
	return v.Jobinf.Element.JbAr
}

// GetOwner returns the owner of the job.
func GetOwner(v *InternalJobStatus) string {
	return v.Jobinf.Element.JbOwner
}

// GetGroup returns the UNIX group the owner of the job is member of.
func GetGroup(v *InternalJobStatus) string {
	return v.Jobinf.Element.JbGroup
}

// GetUID return the job owner's UNIX user ID.
func GetUID(v *InternalJobStatus) int {
	return v.Jobinf.Element.JbUID
}

// GetGID returns the job owner's UNIX group ID.
func GetGID(v *InternalJobStatus) int {
	return v.Jobinf.Element.JbGid
}

// GetAR returns the advance reservation the job is running in.
func GetAR(v *InternalJobStatus) int {
	return v.Jobinf.Element.JbAr
}

// GetMailOptions returns the mail settings of the job.
func GetMailOptions(v *InternalJobStatus) string {
	return v.Jobinf.Element.JbMailOptions
}

// GetPosixPriority returns the posix priority requested or set to the job.
func GetPosixPriority(v *InternalJobStatus) int {
	return v.Jobinf.Element.JbPriority
}

// GetAccount returns the string set for acccounting for the job.
func GetAccount(v *InternalJobStatus) string {
	return v.Jobinf.Element.JbAccount
}

// IsImmediate returns if the job is tried to by scheduled just once.
func IsImmediate(v *InternalJobStatus) bool {
	return v.Jobinf.Element.JbIsImmediate || v.Jobinf.Element.JbType&jobTypeImmediate != 0
}

// IsReservation returns if the job had a reservation requested.
func IsReservation(v *InternalJobStatus) bool {
	return v.Jobinf.Element.JbReserve
}

// IsBinary returns if the job is a binary or not.
func IsBinary(v *InternalJobStatus) bool {
	return v.Jobinf.Element.JbIsBinary || v.Jobinf.Element.JbType&jobTypeBinary != 0
}

// IsNoShell returns if the job should be started without a starter shell.
func IsNoShell(v *InternalJobStatus) bool {
	return v.Jobinf.Element.JbNoShell || v.Jobinf.Element.JbType&jobTypeNoShell != 0
}

// IsArray returns if the job is a job array.
func IsArray(v *InternalJobStatus) bool {
	return v.Jobinf.Element.JbIsArray || v.Jobinf.Element.JbType&jobTypeArray != 0
}

// IsMergeStderr returns if the stdout and stderr streams are merged by
// the jobs.
func IsMergeStderr(v *InternalJobStatus) bool {
	return v.Jobinf.Element.JbMergeStderr
}

// GetMbind returns the memory binding requested by the job.
func GetMbind(v *InternalJobStatus) string {
	switch v.Jobinf.Element.JbMbind {
	case 1:
		return "no_bind"
	case 2:
		return "cores"
	case 3:
		return "cores:strict"
	case 4:
		return "round_robin"
	}
	return "no_bind"
}

// GetSubmissionTime returns when the job was submitted.
func GetSubmissionTime(v *InternalJobStatus) time.Time {
	return parseTime(v.Jobinf.Element.JbSubmissionTime)
}

// GetExecutionTime returns how long the job was running.
func GetExecutionTime(v *InternalJobStatus) time.Time {
	return parseTime(v.Jobinf.Element.JbExecutionTime)
}

// GetStartTime returns when the first task of the job was started.
func GetStartTime(v *InternalJobStatus) time.Time {
	return GetTaskStartTime(v, 0)
}

// taskList returns the array task list of the job. Only one of the two
// element names is used by a given Grid Engine version.
func taskList(v *InternalJobStatus) []JBJaSublist {
	if len(v.Jobinf.Element.JbJaTasks.JaTaskSublist) > 0 {
		return v.Jobinf.Element.JbJaTasks.JaTaskSublist
	}
	return v.Jobinf.Element.JbJaTasks.JaTaskSublist82
}

// GetTaskStartTime returns the start time of specific task of the
// job. taskID is the zero based position in the list of started
// tasks, not the array task number.
func GetTaskStartTime(v *InternalJobStatus, taskID int) time.Time {
	tasks := taskList(v)
	if taskID < 0 || taskID >= len(tasks) {
		return Unix(0, 0)
	}
	return parseTime(tasks[taskID].JATstarttime)
}

// GetDeadline returns the deadline time to be scheduled set for the job.
func GetDeadline(v *InternalJobStatus) time.Time {
	return parseTime(v.Jobinf.Element.JbDeadline)
}

// GetJobClassName returns the name of the requested job class for the job.
func GetJobClassName(v *InternalJobStatus) string {
	return v.Jobinf.Element.JbJcName
}

// GetMailingAdresses returns all mailing addresses which are informed when
// the state of the job is changing.
func GetMailingAdresses(v *InternalJobStatus) []string {
	mailList := v.Jobinf.Element.JbMailList
	list := make([]string, 0, len(mailList.MailElement)+len(mailList.MailElement9))
	for _, el := range mailList.MailElement {
		list = append(list, fmt.Sprintf("%s@%s", el.User, el.Host))
	}
	for _, el := range mailList.MailElement9 {
		list = append(list, fmt.Sprintf("%s@%s", el.User, el.Host))
	}
	return list
}

// GetParallelEnvironmentRequest returns if a parallel environment
// was requested by the job and hence the job is parallel meaning
// using multiple cores or even multiple hosts.
func GetParallelEnvironmentRequest(v *InternalJobStatus) string {
	return v.Jobinf.Element.JbPe
}

// peRange returns the slot range of the parallel environment request,
// whichever of the two element names the scheduler used.
func peRange(v *InternalJobStatus) RangeElement {
	if r := v.Jobinf.Element.JbPeRange.Range9; r != (RangeElement{}) {
		return r
	}
	return v.Jobinf.Element.JbPeRange.Range
}

// GetParallelEnvironmentMin returns the amount of slots the parallel
// application requires.
func GetParallelEnvironmentMin(v *InternalJobStatus) int64 {
	return peRange(v).RnMin
}

// GetParallelEnvironmentMax returns the amount of slots the parallel
// jobs wants at maximum.
func GetParallelEnvironmentMax(v *InternalJobStatus) int64 {
	return peRange(v).RnMax
}

// GetParallelEnvironmentStep returns the step size for searching
// between the minimum and max. amount of slots a job can use.
func GetParallelEnvironmentStep(v *InternalJobStatus) int64 {
	return peRange(v).RnStep
}

// GetUsageList returns the usage lists (resource[0] has value value[0])
// of the task at the zero based position task in the list of started
// tasks.
func GetUsageList(v *InternalJobStatus, task int) (resource []string, value []string) {
	tasks := taskList(v)
	if task < 0 || task >= len(tasks) {
		return nil, nil
	}
	scaled := tasks[task].JATscaledusagelist.JATscaled
	if len(scaled) == 0 {
		scaled = tasks[task].JATscaledusagelist.JATscaled82
	}
	for _, v := range scaled {
		resource = append(resource, v.UAname)
		value = append(value, v.UAvalue)
	}
	return resource, value
}

// GetHardRequests pairs of name and value from hard resource requests
// (-hard -l mem=1G) -> "mem" "1G". For Open Cluster Scheduler 9.x these
// are the requests of the global scope, requests limited to the master
// or slave tasks (-scope) are not returned.
func GetHardRequests(v *InternalJobStatus) (nm []string, val []string) {
	for _, request := range v.Jobinf.Element.JbHardResourceRequest.HardResourceRequest {
		nm = append(nm, request.Name)
		val = append(val, request.StringVal)
	}
	for _, requestSet := range v.Jobinf.Element.JbRequestSetList.RequestSets {
		if requestSet.Scope != 0 {
			continue
		}
		for _, request := range requestSet.HardResourceRequest {
			nm = append(nm, request.Name)
			val = append(val, request.StringVal)
		}
	}
	return nm, val
}

// GetTaskCount returns the amount of tasks found
func GetTaskCount(v *InternalJobStatus) int {
	taskList := v.Jobinf.Element.JbJaTasks.JaTaskSublist
	taskList82 := v.Jobinf.Element.JbJaTasks.JaTaskSublist82
	return len(taskList) + len(taskList82)
}

// GetGDIL returns an array of granted destination identifiers of the task
// at the zero based position task in the list of started tasks.
func GetGDIL(v *InternalJobStatus, task int) *[]GDIL {
	tasks := taskList(v)
	if task < 0 || task >= len(tasks) {
		return nil
	}

	gdil := make([]GDIL, len(tasks[task].JATgranteddestinidentifierlist.GdilElement))

	for i, gdi := range tasks[task].JATgranteddestinidentifierlist.GdilElement {
		gdil[i].FunctionalTicket = gdi.JGfticket
		gdil[i].OverrideTicket = gdi.JGoticket
		gdil[i].QueueName = gdi.JGqname
		gdil[i].SharetreeTicket = gdi.JGsticket
		gdil[i].Slots = gdi.JGslots
		gdil[i].Ticket = gdi.JGticket
	}

	return &gdil
}

// sanitizeXML makes qstat output readable for encoding/xml. qstat copies
// job names, arguments and environment values unchanged into the document,
// so invalid UTF-8 or a control character in one of them would make the
// whole document unreadable; both are replaced by "?". Open Cluster
// Scheduler 9.0 also writes "%lt;" instead of "&lt;" for "<", which is
// repaired here.
func sanitizeXML(doc []byte) []byte {
	doc = bytes.ToValidUTF8(doc, []byte("?"))
	doc = bytes.ReplaceAll(doc, []byte("%lt;"), []byte("&lt;"))
	return bytes.Map(func(r rune) rune {
		if r < 0x20 && r != '\t' && r != '\n' && r != '\r' {
			return '?'
		}
		return r
	}, doc)
}

// rootElement returns the name of the first element of the document.
func rootElement(doc []byte) string {
	decoder := xml.NewDecoder(bytes.NewReader(doc))
	for {
		token, err := decoder.Token()
		if err != nil {
			return ""
		}
		if start, ok := token.(xml.StartElement); ok {
			return start.Name.Local
		}
	}
}

// parseXML parses the qstat -j -xml output and fills
// the InternalJobStatus struct. A job unknown to the scheduler is
// reported with a drmaa.InvalidJob error.
func parseXML(xmlOutput []byte) (ijs InternalJobStatus, err error) {
	xmlOutput = sanitizeXML(xmlOutput)
	// Open Cluster Scheduler 9.x answers with an unknown_jobs document
	// and exit code 0 when the job does not exist (anymore).
	if rootElement(xmlOutput) == "unknown_jobs" {
		ce := makeError("Job is unknown to the cluster scheduler.", drmaa.InvalidJob)
		return ijs, &ce
	}
	if err := xml.Unmarshal(xmlOutput, &ijs); err != nil {
		return ijs, fmt.Errorf("XML unmarshall error: %w", err)
	}
	return ijs, nil
}

// parseQstatXML parses the qstat -xml output and fills
// the QstatJobInfoList struct
func parseQstatXML(xmlOutput []byte) (qjl QstatJobInfoList, err error) {
	if err := xml.Unmarshal(sanitizeXML(xmlOutput), &qjl); err != nil {
		return qjl, fmt.Errorf("XML unmarshall error: %w", err)
	}
	return qjl, nil
}

// makeError is a internal function which creates an GO DRMAA error
func makeError(msg string, id drmaa.ErrorID) drmaa.Error {
	var ce drmaa.Error
	ce.Message = msg
	ce.ID = id
	return ce
}

// isDigits returns true if s is not empty and contains only 0-9.
func isDigits(s string) bool {
	if s == "" {
		return false
	}
	for _, c := range s {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

// jobNumber returns the job number of a job ID. DRMAA returns the IDs of
// array job tasks as "<job>.<task>", which qstat -j of Open Cluster
// Scheduler 9.1 does not accept, and qstat -j shows all tasks of the job
// anyway. Any other form than "<digits>" or "<digits>.<digits>" is
// rejected, so that no option, job list or pattern reaches qstat.
func jobNumber(jobID string) (string, error) {
	job, task, hasTask := strings.Cut(jobID, ".")
	if !isDigits(job) || (hasTask && !isDigits(task)) {
		ce := makeError(fmt.Sprintf("Invalid job ID %q.", jobID), drmaa.InvalidArgument)
		return "", &ce
	}
	return job, nil
}

// runQstat executes qstat with the given arguments and returns its
// standard output. The call fails after qstatTimeout.
func runQstat(args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), qstatTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "qstat", args...)
	// Do not wait for processes qstat may have left running which keep
	// the output pipe open.
	cmd.WaitDelay = time.Second
	out, err := cmd.Output()
	if ctx.Err() != nil {
		return nil, fmt.Errorf("qstat did not finish within %s", qstatTimeout)
	}
	return out, err
}

// GetJobStatusByID makes a qstat -xml -j jobID call and returns
// the pared result. For an array task ID ("<job>.<task>") the
// result contains all tasks of the job.
func GetJobStatusByID(jobID string) (ijs InternalJobStatus, err error) {
	job, err := jobNumber(jobID)
	if err != nil {
		return ijs, err
	}
	out, err := runQstat("-xml", "-j", job)
	if err != nil {
		return ijs, err
	}
	return parseXML(out)
}

// GetJobStatus for use within Go DRMAA lib. It first queries the job
// status cache and if the entry is not found it makes a direct qstat -j -xml call
func GetJobStatus(s *drmaa.Session, jobID string) (ijs InternalJobStatus, er error) {
	/* check status of job - could slow down qmaster when having lots of clients.
	   Grid Engine DRMAA2 implementation will solve this. */
	pt, err := s.JobPs(jobID)
	if err != nil {
		return ijs, err
	}

	if pt != drmaa.PsRunning {
		err2 := makeError("Job is not in running state.", drmaa.InvalidJob)
		return ijs, &err2
	}

	// all tasks of an array job share one qstat result
	job, err := jobNumber(jobID)
	if err != nil {
		return ijs, err
	}

	cjs, found := getValidJobStatusFromCache(job)
	if found == false {
		/* job is not cached yet or outdated - we need to fetch it */
		out, err := runQstat("-xml", "-j", job)
		if err != nil {
			ce := makeError(fmt.Sprintf("Could not execute qstat: %s", err),
				drmaa.InternalError)
			return ijs, &ce
		}

		js, err := parseXML(out)
		if err != nil {
			var drmaaErr *drmaa.Error
			if errors.As(err, &drmaaErr) {
				return ijs, err
			}
			ce := makeError(fmt.Sprintf("Could not parse XML output of qstat: %s", err),
				drmaa.InternalError)
			return ijs, &ce
		}

		// Cache job status
		storeJobStatusInCache(job, js)
		return js, nil
	}
	// return cached job status
	return cjs, nil
}

// jobStatusCache is the global job status cache used for
// caching qstat results in order to reduce the actual amount
// of qstat calls.
type jobStatusCache struct {
	lastUpdate time.Time
	jobStatus  InternalJobStatus
}

// GetClusterJobsStatus returns the running and pending jobs qstat -xml
// lists (by default the jobs of the calling user) by executing and
// parsing the qstat -xml output.
func GetClusterJobsStatus() (ijs QstatJobInfoList, er error) {
	out, err := runQstat("-xml")
	if err != nil {
		ce := makeError(fmt.Sprintf("Could not execute qstat: %s", err),
			drmaa.InternalError)
		return ijs, &ce
	}
	qsjil, err := parseQstatXML(out)
	if err != nil {
		return ijs, err
	}
	return qsjil, nil
}
