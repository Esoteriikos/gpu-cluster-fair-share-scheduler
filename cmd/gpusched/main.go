// Command gpusched replays GPU cluster traces through several scheduling
// policies and reports queue wait, fairness, starvation, utilisation and
// fragmentation. docs/writeup.md explains the design.
package main

import (
	"fmt"
	"os"
)

const usage = `gpusched: simulate fair-share GPU scheduling policies on cluster traces

Usage:
  gpusched simulate  --trace FILE [--cluster FILE] [--scheduler NAME|all] [--out FILE]
  gpusched ui        [--port 8080] [--trace FILE --cluster FILE --scheduler A,B]
  gpusched idle      --url http://NODE:9400/metrics [--window 30m]
  gpusched report    results/*.json
  gpusched gen       --out FILE [--teams N] [--jobs N] [--seed N] [--burst]
  gpusched cluster   --from-trace FILE --out FILE [--nodes N] [--gpus-per-node N]
  gpusched convert   philly --job-log FILE [--machine-list FILE] [--gpu-util FILE] --out FILE
  gpusched convert   pai --dir DIR --out FILE
  gpusched version

Run "gpusched <command> -h" for the flags of one command.
`

var version = "dev"

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "version":
		fmt.Println("gpusched", version)
	case "simulate":
		err = runSimulate(os.Args[2:])
	case "ui":
		err = runUI(os.Args[2:])
	case "idle":
		err = runIdle(os.Args[2:])
	case "report":
		err = runReport(os.Args[2:])
	case "gen":
		err = runGen(os.Args[2:])
	case "cluster":
		err = runCluster(os.Args[2:])
	case "convert":
		err = runConvert(os.Args[2:])
	case "-h", "--help", "help":
		fmt.Print(usage)
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n%s", os.Args[1], usage)
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "gpusched:", err)
		os.Exit(1)
	}
}
