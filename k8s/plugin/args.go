// Package plugin runs the policies of package sched as a Kubernetes scheduler
// plugin. A policy decides which job starts on which nodes, and which jobs
// stop; the plugin holds every pod back until its job's turn, sends it to the
// chosen node, and binds the pods of a job together.
package plugin

import (
	"fmt"
	"time"

	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/model"
	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/sched"
)

// Labels and annotations read from pods. A pod without LabelJob is a job of
// its own.
const (
	// LabelJob names the job a pod belongs to, within its namespace.
	LabelJob = "gpusched/job"
	// AnnPods is how many pods the job has. None starts before all can.
	AnnPods = "gpusched/pods"
	// AnnEstimate is how long the job is expected to run, such as "90m".
	AnnEstimate = "gpusched/estimate"
	// AnnQueuedSince (RFC 3339) keeps a job's place in the queue when its pods
	// are created again. Without it, the pods' age counts.
	AnnQueuedSince = "gpusched/queued-since"
	// AnnSavedAt (RFC 3339) is when the job last wrote a checkpoint. A job
	// that keeps it up to date is stopped right after one, if at all.
	AnnSavedAt = "gpusched/saved-at"
	// AnnPreemptions is how often the job was stopped before.
	AnnPreemptions = "gpusched/preemptions"

	// ResourceGPU is the resource the NVIDIA device plugin advertises.
	ResourceGPU = "nvidia.com/gpu"
	// LabelGPUType is set by NVIDIA GPU feature discovery.
	LabelGPUType = "nvidia.com/gpu.product"
)

// Args is the plugin's section of the scheduler configuration.
type Args struct {
	// Policy is a preset of package sched. Default: fair.
	Policy string `json:"policy,omitempty"`
	// Teams are namespaces with their GPU quota and weight. A namespace that
	// is not listed has no quota: its jobs run on what others leave.
	Teams []model.Team `json:"teams"`
	// RackLabel is the node label that names a node's rack.
	RackLabel string `json:"rackLabel,omitempty"`
	// DefaultEstimateSeconds is assumed for jobs that give no estimate.
	DefaultEstimateSeconds float64 `json:"defaultEstimateSeconds,omitempty"`
	// RestartCostSeconds is what resuming a stopped job costs it.
	RestartCostSeconds float64 `json:"restartCostSeconds,omitempty"`
	// TimeScale makes one second of the cluster count as this many in the
	// policy, for replaying a trace faster than it was recorded.
	TimeScale float64 `json:"timeScale,omitempty"`
	// BindTimeoutSeconds is how long the pods of a started job may take to
	// bind before the job is queued again.
	BindTimeoutSeconds float64 `json:"bindTimeoutSeconds,omitempty"`
}

func (a *Args) setDefaults() error {
	if a.Policy == "" {
		a.Policy = "fair"
	}
	if a.RackLabel == "" {
		a.RackLabel = "gpusched/rack"
	}
	if a.DefaultEstimateSeconds <= 0 {
		a.DefaultEstimateSeconds = 24 * 3600
	}
	if a.TimeScale <= 0 {
		a.TimeScale = 1
	}
	if a.BindTimeoutSeconds <= 0 {
		a.BindTimeoutSeconds = 60
	}
	for _, t := range a.Teams {
		if t.Name == "" || t.Weight <= 0 || t.Quota < 0 {
			return fmt.Errorf("team %q needs a name, a positive weight and a quota of zero or more", t.Name)
		}
	}
	_, err := sched.Preset(a.Policy)
	return err
}

func (a *Args) bindTimeout() time.Duration {
	return time.Duration(a.BindTimeoutSeconds * float64(time.Second))
}
