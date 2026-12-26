package sim

import "github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/internal/model"

// Observer is told what happens in a run, in order of time.
type Observer interface {
	// Queued: a job arrived, or came back after it lost its GPUs.
	Queued(now float64, j *model.Job)
	// Waiting: the reason a job waits is new. behind is the job it waits
	// for, if the reason names one.
	Waiting(now float64, j *model.Job, why Why, behind *model.Job)
	Started(now float64, r *Running)
	Stopped(now float64, r *Running, how End)
	// Node: a node failed (down) or was repaired.
	Node(now float64, node int, down bool)
}

// Why is the reason a policy gave for leaving a job in the queue.
type Why uint8

// Reasons to wait.
const (
	WhyNew       Why = iota // not looked at yet
	WhyQuota                // its team would exceed its quota or borrow cap
	WhyGPUs                 // fewer GPUs of its type are free than it needs
	WhyReserved             // it would delay a job that has a place reserved
	WhyPlacement            // free GPUs would split it; it waits for one node
	WhyNode                 // enough GPUs are free, but not where its pods fit
	WhyOrder                // nothing may pass the blocked job before it
	WhyLater                // too far down the queue to be looked at
	WhyNext                 // blocked, with a place reserved for it
)

// End is how a run ended.
type End uint8

// Ways a run ends.
const (
	EndDone      End = iota
	EndPreempted     // stopped for a team below its quota
	EndFailed        // its node failed
	EndReclaimed     // its GPUs were idle and somebody waited
)

type reason struct {
	why    Why
	behind *model.Job
	round  int
}

// Observed reports whether anybody listens, so a policy can skip the work of
// explaining itself.
func (st *State) Observed() bool { return st.obs != nil }

// Explain notes why the policy passed over a job in this round. The last
// reason of a round counts.
func (st *State) Explain(j *model.Job, why Why, behind *model.Job) {
	if st.obs == nil {
		return
	}
	r := &st.reasons[j.Seq]
	if r.why != why || r.behind != behind {
		// Kept back until the round ends: a round looks at jobs many times.
		st.changed = append(st.changed, j)
		r.why, r.behind = why, behind
	}
	r.round = st.round
}

// EndRound reports the reasons that changed. rest explains the jobs the
// policy did not get to.
func (st *State) EndRound(rest func(ts *TeamState, j *model.Job) (Why, *model.Job)) {
	if st.obs == nil {
		return
	}
	for _, ts := range st.TeamList {
		for _, j := range ts.Queue {
			if st.reasons[j.Seq].round != st.round {
				why, behind := rest(ts, j)
				st.Explain(j, why, behind)
			}
		}
	}
	st.round++
	for _, j := range st.changed {
		now := st.reasons[j.Seq]
		now.round = 0
		if _, runs := st.Running[j.ID]; runs || st.reported[j.Seq] == now {
			continue
		}
		st.reported[j.Seq] = now
		st.obs.Waiting(st.Now, j, now.why, now.behind)
	}
	st.changed = st.changed[:0]
}

func (st *State) observe(o Observer, jobs int) {
	st.obs = o
	st.reasons = make([]reason, jobs)
	st.reported = make([]reason, jobs)
	st.round = 1
}
