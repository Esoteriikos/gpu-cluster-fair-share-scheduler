// Command kube-scheduler is the Kubernetes scheduler with the FairShare plugin
// compiled in. It takes the same flags and configuration as the original.
package main

import (
	"os"

	"k8s.io/component-base/cli"
	"k8s.io/kubernetes/cmd/kube-scheduler/app"

	"github.com/Esoteriikos/gpu-cluster-fair-share-scheduler/k8s/plugin"
)

func main() {
	os.Exit(cli.Run(app.NewSchedulerCommand(app.WithPlugin(plugin.Name, plugin.New))))
}
