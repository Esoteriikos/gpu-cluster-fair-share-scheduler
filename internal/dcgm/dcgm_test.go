package dcgm

import (
	"bytes"
	"strings"
	"testing"
)

const scrape = `# HELP DCGM_FI_DEV_GPU_UTIL GPU utilization (in %).
# TYPE DCGM_FI_DEV_GPU_UTIL gauge
DCGM_FI_DEV_GPU_UTIL{gpu="0",UUID="GPU-aaa",device="nvidia0",modelName="NVIDIA A100-SXM4-80GB",Hostname="node-17",container="train",namespace="team-a",pod="run-42-worker-0"} 97
DCGM_FI_DEV_GPU_UTIL{gpu="1",UUID="GPU-bbb",device="nvidia1",modelName="NVIDIA A100-SXM4-80GB",Hostname="node-17",container="",namespace="",pod=""} 0 1700000000000
DCGM_FI_DEV_GPU_UTIL_SOMETHING_ELSE{gpu="2"} 5
DCGM_FI_DEV_MEM_COPY_UTIL{gpu="0",Hostname="node-17"} 12
`

func TestParseExporterScrape(t *testing.T) {
	ss, err := Parse(strings.NewReader(scrape), 42)
	if err != nil {
		t.Fatal(err)
	}
	if len(ss) != 2 {
		t.Fatalf("got %d samples, want 2", len(ss))
	}
	if ss[0].Hostname != "node-17" || ss[0].GPU != "0" || ss[0].Pod != "run-42-worker-0" || ss[0].Util != 97 || ss[0].Time != 42 {
		t.Fatalf("sample 0 = %+v", ss[0])
	}
	if ss[1].Util != 0 || ss[1].Time != 1700000000 || ss[1].Key() != (Key{"node-17", "1"}) {
		t.Fatalf("sample 1 = %+v", ss[1])
	}
}

func TestWriteThenParseRoundTrip(t *testing.T) {
	in := []Sample{{Hostname: "h1", GPU: "3", UUID: "GPU-x", ModelName: `NVIDIA "A100"`, Pod: "p}q", Namespace: "n", Container: "c", Util: 55.5, Time: 10}}
	var buf bytes.Buffer
	if err := Write(&buf, in); err != nil {
		t.Fatal(err)
	}
	out, err := Parse(&buf, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 1 || out[0] != in[0] {
		t.Fatalf("round trip changed sample: %+v -> %+v", in[0], out)
	}
}

func TestDetectorNeedsFullWindowOfLowSamples(t *testing.T) {
	d := &Detector{Window: 300, Threshold: 5, Interval: 60}
	s := Sample{Hostname: "h", GPU: "0"}
	// Four low samples: window of five not yet full.
	for i := 0; i < 4; i++ {
		s.Util = 1
		if st := d.Observe(s); st.Idle {
			t.Fatalf("flagged idle after %d samples", i+1)
		}
	}
	s.Util = 1
	if st := d.Observe(s); !st.Idle || st.IdleSince != 1 {
		t.Fatalf("expected idle after five low samples, got %+v", st)
	}
	// One busy sample lifts the mean above threshold: 4*1+90 = 94/5 = 18.8.
	s.Util = 90
	if st := d.Observe(s); st.Idle {
		t.Fatalf("still idle after a busy sample: %+v", st)
	}
	if len(d.Idle()) != 0 {
		t.Fatal("Idle() should be empty")
	}
	d.Forget(s.Key())
	s.Util = 0
	if st := d.Observe(s); st.Idle {
		t.Fatal("history should restart after Forget")
	}
}
