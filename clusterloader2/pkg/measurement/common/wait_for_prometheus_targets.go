/*
Copyright The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package common

import (
	"context"
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/klog/v2"
	"k8s.io/perf-tests/clusterloader2/api"
	"k8s.io/perf-tests/clusterloader2/pkg/errors"
	"k8s.io/perf-tests/clusterloader2/pkg/measurement"
	"k8s.io/perf-tests/clusterloader2/pkg/prometheus"
	"k8s.io/perf-tests/clusterloader2/pkg/util"
)

const waitForPrometheusTargetsName = "WaitForPrometheusTargets"

func init() {
	create := func() measurement.Measurement { return &waitForPrometheusTargets{} }
	if err := measurement.Register(waitForPrometheusTargetsName, create); err != nil {
		klog.Fatalf("Cannot register %s: %v", waitForPrometheusTargetsName, err)
	}
}

type waitForPrometheusTargets struct{}

// Execute waits for Prometheus to discover and scrape the job before the measurement window starts.
func (*waitForPrometheusTargets) Execute(config *measurement.Config) ([]measurement.Summary, error) {
	if config.PrometheusFramework == nil {
		return nil, errors.NewErrCritical(fmt.Errorf("Prometheus is disabled"))
	}
	params := struct {
		Job        string
		MinTargets int
		Timeout    api.Duration
	}{Timeout: api.Duration(3 * time.Minute)}
	if err := util.ToStruct(config.Params, &params); err != nil {
		return nil, errors.NewErrCritical(err)
	}
	if params.Job == "" || params.MinTargets < 1 || params.Timeout <= 0 {
		return nil, errors.NewErrCritical(fmt.Errorf("job must be nonempty and minTargets and timeout must be positive"))
	}

	client := config.PrometheusFramework.GetClientSets().GetClient()
	match := func(t prometheus.Target) bool { return t.Labels["job"] == params.Job }
	ready := func(ctx context.Context) (bool, error) {
		return prometheus.CheckAllTargetsReady(ctx, client, match, params.MinTargets, false)
	}
	if err := wait.PollUntilContextTimeout(context.Background(), 5*time.Second, params.Timeout.ToTimeDuration(), true, ready); err != nil {
		return nil, errors.NewErrCritical(fmt.Errorf("waiting for %d Prometheus targets for job %q: %w", params.MinTargets, params.Job, err))
	}
	return nil, nil
}

func (*waitForPrometheusTargets) Dispose() {}

func (*waitForPrometheusTargets) String() string { return waitForPrometheusTargetsName }
