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

package etcd

import (
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/perf-tests/clusterloader2/api"
	"k8s.io/perf-tests/clusterloader2/pkg/config"
	"k8s.io/perf-tests/clusterloader2/pkg/errors"
	"k8s.io/perf-tests/clusterloader2/pkg/framework"
	"k8s.io/perf-tests/clusterloader2/pkg/measurement"
	"k8s.io/perf-tests/clusterloader2/pkg/measurement/common"
	"k8s.io/perf-tests/clusterloader2/pkg/measurement/common/executors"
	prom "k8s.io/perf-tests/clusterloader2/pkg/prometheus/clients"
	"k8s.io/perf-tests/clusterloader2/pkg/provider"
	"k8s.io/perf-tests/clusterloader2/pkg/util"
)

func moduleSteps(t *testing.T, path string, params map[string]any) []*api.Step {
	t.Helper()
	tp := config.NewTemplateProvider(os.DirFS("."))
	var module api.Module
	require.NoError(t, tp.TemplateInto(path, params, &module))
	return module.Steps
}

func TestClientMetricOverrides(t *testing.T) {
	// Quoted YAML overrides reach the template as strings, even for zero rates.
	for _, tc := range []struct {
		metrics, get, list string
		want               []string
	}{
		{"false", "0", "0.0", nil},
		{"true", "0", "0", []string{"EtcdClientPutLatency"}},
		{"false", "10", "0", []string{"EtcdClientPutLatency", "EtcdClientGetLatency"}},
		{"false", "0", "0.2", []string{"EtcdClientPutLatency", "EtcdClientListLatency", "EtcdClientListPageLatency"}},
	} {
		overrides := map[string]any{
			"CL2_ETCD_CLIENT_METRICS": tc.metrics,
			"CL2_ETCD_GET_QPS":        tc.get,
			"CL2_ETCD_LIST_QPS":       tc.list,
		}
		var got []string
		for _, step := range moduleSteps(t, "config.yaml", overrides) {
			if step.Module.Path != "modules/measurements.yaml" || step.Module.Params["action"] != "start" {
				continue
			}
			params := maps.Clone(overrides)
			maps.Copy(params, step.Module.Params)
			steps := moduleSteps(t, step.Module.Path, params)
			require.Len(t, steps, 1)
			for _, m := range steps[0].Measurements {
				if strings.HasPrefix(m.Identifier, "EtcdClient") && strings.HasSuffix(m.Identifier, "Latency") {
					got = append(got, m.Identifier)
				}
			}
		}
		require.ElementsMatch(t, tc.want, got, "overrides: %v", overrides)
	}
}

func TestClientImage(t *testing.T) {
	const image = "gcr.io/k8s-staging-perf-tests/perf-tests-util/request-benchmark:"
	for _, tc := range []struct {
		overrides map[string]any
		want      string
	}{
		{nil, image + "v0.0.23"},
		{map[string]any{"CL2_ETCD_CLIENT_METRICS": true}, image + "v0.0.26"},
		{map[string]any{"CL2_ETCD_LIST_QPS": 0.2}, image + "v0.0.26"},
		{map[string]any{"CL2_ETCD_CLIENT_METRICS": true, "CL2_BENCHMARK_IMAGE": "local:dev"}, "local:dev"},
	} {
		// The init Job, workload and scale-down must use the same client.
		var images []any
		for _, step := range moduleSteps(t, "config.yaml", tc.overrides) {
			switch step.Module.Path {
			case "modules/init/config.yaml", "modules/writer/config.yaml":
				images = append(images, step.Module.Params["image"])
			}
		}
		require.Equal(t, []any{tc.want, tc.want, tc.want}, images, "overrides: %v", tc.overrides)
	}
}

func TestClientMetricsRespectInitOverride(t *testing.T) {
	for _, tc := range []struct {
		init any
		want bool
	}{
		{nil, true},
		{false, false},
		{"false", false},
		{"0", false},
		{"true", true},
	} {
		steps := moduleSteps(t, "config.yaml", map[string]any{
			"CL2_ETCD_CLIENT_METRICS": true,
			"CL2_ETCD_INIT":           tc.init,
		})
		got := slices.ContainsFunc(steps, func(step *api.Step) bool {
			return step.Module.Path == "modules/init/config.yaml"
		})
		require.Equal(t, tc.want, got, "CL2_ETCD_INIT = %#v", tc.init)
	}
}

func TestWaitForClientScrapes(t *testing.T) {
	// Only one of the two healthy targets belongs to this run.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"data":{"activeTargets":[
			{"labels":{"job":"benchmark-write-a"},"health":"up"},
			{"labels":{"job":"benchmark-write-b"},"health":"up"}
		]}}`))
	}))
	defer server.Close()
	client, err := kubernetes.NewForConfig(&rest.Config{Host: server.URL})
	require.NoError(t, err)
	prometheus := framework.NewFrameworkFromClients(framework.NewMultiClientSetFromClients(client), nil)
	const method = "WaitForPrometheusTargets"
	wait, err := measurement.CreateMeasurement(method)
	require.NoError(t, err)
	defer wait.Dispose()

	for _, tc := range []struct {
		writers int
		listQPS float64
	}{
		{1, 0},
		{2, 0},
		{1, 0.2},
	} {
		params := map[string]any{
			"action": "create", "clientGroup": "benchmark-write-a",
			"replicas": tc.writers, "listQps": tc.listQPS,
		}
		steps := moduleSteps(t, "modules/writer/config.yaml", params)
		require.GreaterOrEqual(t, len(steps), 2)
		scrapes := steps[len(steps)-1].Measurements
		require.Len(t, scrapes, 1, "the scrape timeout must start after the pod wait")
		require.Equal(t, method, scrapes[0].Method)
		pods := steps[len(steps)-2].Measurements
		require.Len(t, pods, 1)
		require.Equal(t, "WaitForControlledPodsRunning", pods[0].Method)
		require.Equal(t, "gather", pods[0].Params["action"])

		scrapes[0].Params["timeout"] = "1s"
		_, err := wait.Execute(&measurement.Config{Params: scrapes[0].Params, PrometheusFramework: prometheus})
		if tc.writers > 1 || tc.listQPS > 0 {
			require.ErrorIs(t, err, errors.ErrCritical)
			require.ErrorContains(t, err, "waiting for 2 Prometheus targets")
		} else {
			require.NoError(t, err)
		}
	}

	for _, params := range []map[string]any{
		{"job": "benchmark-write-a", "minTargets": 1.5},
		{"job": "benchmark-write-a", "minTargets": 0},
		{"job": "benchmark-write-a", "minTargets": 1, "timeout": "invalid"},
		{"minTargets": 1},
	} {
		_, err := wait.Execute(&measurement.Config{Params: params, PrometheusFramework: prometheus})
		require.ErrorIs(t, err, errors.ErrCritical, "params: %v", params)
	}
}

func TestClientMetricsRequireSuccessfulInit(t *testing.T) {
	params := map[string]any{"clientGroup": "benchmark-write-a", "timeout": "5s"}
	var checks []*api.Measurement
	for _, step := range moduleSteps(t, "modules/init/config.yaml", params) {
		checks = append(checks, step.Measurements...)
	}
	require.Len(t, checks, 1)
	check := checks[0]

	scheme := runtime.NewScheme()
	require.NoError(t, batchv1.AddToScheme(scheme))
	for _, tc := range []struct {
		name      string
		condition batchv1.JobConditionType
		wantErr   string
	}{
		{"complete", batchv1.JobComplete, ""},
		{"failed", batchv1.JobFailed, "too many failed objects"},
		{"timeout", "", "timeout while waiting"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			params := maps.Clone(check.Params)
			job := &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "etcd-init-0",
					Namespace: "test-1",
					Labels:    map[string]string{"group": "benchmark-init"},
				},
			}
			if tc.condition == "" {
				params["timeout"] = "100ms"
			} else {
				job.Status.Conditions = []batchv1.JobCondition{{Type: tc.condition, Status: corev1.ConditionTrue}}
			}
			client := fake.NewSimpleDynamicClient(scheme, job)
			cluster := framework.NewFrameworkFromClients(nil, framework.NewMultiDynamicClientFromClients(client))
			cluster.SetAutomanagedNamespacePrefix("test")

			wait, err := measurement.CreateMeasurement(check.Method)
			require.NoError(t, err)
			defer wait.Dispose()
			cfg := &measurement.Config{ClusterFramework: cluster, Params: params}
			_, err = wait.Execute(cfg)
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.wantErr)
			require.ErrorIs(t, err, errors.ErrCritical)

			// Other scenarios continue after a failed wait by default.
			delete(params, "isFatal")
			_, err = wait.Execute(cfg)
			require.ErrorContains(t, err, tc.wantErr)
			require.NotErrorIs(t, err, errors.ErrCritical)
		})
	}
}

func clientMeasurements(t *testing.T) []*api.Measurement {
	t.Helper()
	steps := moduleSteps(t, "modules/measurements.yaml", map[string]any{
		"action": "start", "clientGroup": "benchmark-write-a", "writerReplicas": 2,
		"getQps": 10, "listQps": 0.2,
	})
	require.Len(t, steps, 1)
	return steps[0].Measurements
}

type emptyHistogram struct{ provider.Provider }

func (p emptyHistogram) GetManagedPrometheusClient() (prom.Client, error) {
	return p, nil
}

func (emptyHistogram) Query(string, time.Time) ([]byte, error) {
	// histogram_quantile returns NaN when no requests succeeded in the interval.
	return []byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[1,"NaN"]}]}}`), nil
}

func TestClientLatencyRequiresSamples(t *testing.T) {
	var checked []string
	for _, m := range clientMeasurements(t) {
		if !strings.HasPrefix(m.Identifier, "EtcdClient") || !strings.HasSuffix(m.Identifier, "Latency") {
			continue
		}
		checked = append(checked, m.Identifier)
		t.Run(m.Identifier, func(t *testing.T) {
			query, err := measurement.CreateMeasurement(m.Method)
			require.NoError(t, err)
			defer query.Dispose()
			m.Params["prometheusClient"] = "managed"
			cfg := &measurement.Config{Params: m.Params, CloudProvider: emptyHistogram{}}
			_, err = query.Execute(cfg)
			require.NoError(t, err)
			m.Params["action"] = "gather"
			_, err = query.Execute(cfg)
			require.ErrorContains(t, err, "Perc99")
		})
	}
	require.ElementsMatch(t, []string{
		"EtcdClientPutLatency", "EtcdClientGetLatency", "EtcdClientListLatency", "EtcdClientListPageLatency",
	}, checked)
}

func clientQueries(t *testing.T, identifiers ...string) map[string]string {
	t.Helper()
	queries := map[string]string{}
	for _, m := range clientMeasurements(t) {
		if !slices.Contains(identifiers, m.Identifier) {
			continue
		}
		var params common.StartParams
		require.NoError(t, util.ToStruct(m.Params, &params))
		for _, q := range params.Queries {
			queries[q.Name] = strings.ReplaceAll(q.Query, "%v", "90s")
		}
	}
	return queries
}

func TestClientScrapeOffsets(t *testing.T) {
	executor, err := executors.NewPromqlExecutor("testdata/warmup.yaml")
	require.NoError(t, err)
	defer executor.Close()

	queries := clientQueries(t, "EtcdClientPutRequests", "EtcdClientListThroughput")
	// At 10s, writer a's latest sample still comes from warm-up.
	for _, name := range []string{"InFlight_Avg", "InFlight_Max"} {
		samples, err := executor.Query(queries[name], time.Unix(98, 0))
		require.NoError(t, err)
		require.Len(t, samples, 1, name)
		require.Equal(t, 2.0, float64(samples[0].Value), name)
	}

	// The scrapes at 2.5s and 62.5s span one LIST. A range starting at 5s
	// misses the first scrape and reports zero completions.
	minimum := queries["ListThroughput_Min"]
	samples, err := executor.Query(minimum, time.Unix(65, 0))
	require.NoError(t, err)
	require.Len(t, samples, 1)
	require.InDelta(t, 1.0/60, float64(samples[0].Value), 1e-9)

	// Now the 2.5s scrape precedes the measurement. The next minute spans a reset.
	samples, err = executor.Query(minimum, time.Unix(93, 0))
	require.NoError(t, err)
	require.Empty(t, samples)
}

func TestClientPutQueries(t *testing.T) {
	executor, err := executors.NewPromqlExecutor("testdata/put.yaml")
	require.NoError(t, err)
	defer executor.Close()

	queries := clientQueries(t, "EtcdClientPutLatency", "EtcdClientPutRequests", "EtcdClientPutThroughput")
	checkMissing := func(end int64, names ...string) {
		t.Helper()
		for _, name := range names {
			require.Contains(t, queries, name)
			samples, err := executor.Query(queries[name], time.Unix(end, 0))
			require.NoError(t, err)
			require.Empty(t, samples, "%s at %ds", name, end)
		}
	}

	check := func(name string, end int64, want float64) {
		t.Helper()
		require.Contains(t, queries, name)
		samples, err := executor.Query(queries[name], time.Unix(end, 0))
		require.NoError(t, err)
		require.Len(t, samples, 1, "%s at %ds", name, end)
		require.InDelta(t, want, float64(samples[0].Value), 1e-9, "%s at %ds", name, end)
	}

	// Writer b has no samples at 0s and only one at 5s.
	for _, end := range []int64{0, 5} {
		checkMissing(end, "Perc50", "Perc90", "Perc99", "Succeeded", "TimedOut", "PutThroughput_Avg", "PutThroughput_Min")
	}
	// At 89s, b's first scrape is six seconds into the window. At 90s,
	// the gap is five seconds and Prometheus can extrapolate the full rate.
	checkMissing(89, "Perc99", "Started", "Succeeded", "PutThroughput_Avg")
	// 90 PUTs took at most 10 ms and 60 took 10–20 ms. Interpolate across both writers.
	check("Perc99", 90, 0.01975)
	check("Started", 90, 156)
	check("Succeeded", 90, 150)
	check("TimedOut", 90, 1)
	check("Canceled", 90, 2)
	check("OtherErrors", 90, 3)
	// At 95s, b's timeout counter is still fresh, but its 20 ms bucket
	// has one fewer sample than the other buckets.
	check("TimedOut", 95, 1)
	checkMissing(95, "Perc99")
	checkMissing(96, "TimedOut")
	checkMissing(100, "Perc99", "TimedOut")
	// Writer a has also stopped reporting the bucket.
	checkMissing(160, "Perc50", "Perc90", "Perc99", "TimedOut")
	check("Succeeded", 180, 60)
	// Only the 13 scrapes from 30s through 90s include both writers.
	check("InFlight_Avg", 90, 7.0/13)
	check("InFlight_Max", 90, 7)
	// Writer b's last value before the scrape gap must not count toward either result.
	check("InFlight_Avg", 495, 2)
	check("InFlight_Max", 495, 2)
	check("PutThroughput_Avg", 90, 150.0/90)
	// From 5s to 65s, a completes 60 PUTs and b completes 35.
	check("PutThroughput_Min", 90, 95.0/60)
	check("PutThroughput_Min", 180, 0) // Both writers stalled.
	// The stall ends at 160s. The first complete minute in [110s, 200s]
	// includes ten seconds of writes, and [160s, 250s] has no complete minute.
	check("PutThroughput_Min", 200, 20.0/60)
	// A start at 111s rules out the minute from 110s to 170s.
	check("PutThroughput_Min", 201, 30.0/60)
	// A stale marker at 215s invalidates b's previous sample immediately.
	checkMissing(215, "PutThroughput_Avg", "Succeeded")
	checkMissing(250, "PutThroughput_Min", "PutThroughput_Avg", "Succeeded")
	// Both windows start in a scrape gap. The sample before the gap
	// must not count, even without a stale marker at 360s.
	checkMissing(305, "Succeeded", "PutThroughput_Avg")
	checkMissing(450, "Succeeded", "PutThroughput_Avg")
	// The minimum recovers after a full minute of scrapes with or without a stale marker.
	check("PutThroughput_Min", 350, 2)
	check("PutThroughput_Min", 495, 2)
	// Every full minute in [450s, 540s] includes both b and its replacement.
	checkMissing(540, "Succeeded", "PutThroughput_Avg", "PutThroughput_Min")
	// Exclude the two overlapping scrapes. The 11 steps before them have
	// two requests in flight and the six after them have three.
	check("InFlight_Avg", 540, 40.0/17)
	check("InFlight_Max", 540, 3)
	check("InFlight_Avg", 605, 3)
	check("InFlight_Max", 605, 3)
	// The replacement and writer a each sustain one PUT/s after the overlap.
	check("PutThroughput_Min", 605, 2)
	check("PutThroughput_Avg", 605, 2)
}
