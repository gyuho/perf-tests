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

package measurement

import (
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestConcurrentSummaries(t *testing.T) {
	var manager measurementManager
	var wg sync.WaitGroup
	start := make(chan struct{})
	want := make([]Summary, 48)
	for i := range want {
		want[i] = CreateSummary(strconv.Itoa(i), "json", "{}")
		wg.Go(func() {
			<-start
			manager.addSummaries([]Summary{want[i]})
			// A caller can change its snapshot while other measurements finish.
			clear(manager.GetSummaries())
		})
	}
	close(start)
	wg.Wait()
	require.ElementsMatch(t, want, manager.GetSummaries())
}
