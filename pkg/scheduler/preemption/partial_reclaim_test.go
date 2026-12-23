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

package preemption

import (
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/component-base/featuregate"

	config "sigs.k8s.io/kueue/apis/config/v1beta2"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/constants"
	"sigs.k8s.io/kueue/pkg/features"
	utiltestingapi "sigs.k8s.io/kueue/pkg/util/testing/v1beta2"
)

// Scenario: reclaiming CPU from a borrower depends on reducing a lower-priority local workload.
// Guarantees: partial preemption preserves nominal quota and avoids unnecessary whole evictions.
func TestPartialPreemptionReclaimOnly(t *testing.T) {
	features.SetFeatureGatesDuringTest(t, map[featuregate.Feature]bool{
		features.PartialPreemption:      true,
		features.FairSharingReclaimOnly: true,
	})
	fs := &config.FairSharing{PreemptionStrategies: []config.PreemptionStrategy{config.ReclaimOnly}}
	queue := func(name, cpu string) *kueue.ClusterQueue {
		return utiltestingapi.MakeClusterQueue(name).
			Cohort("cohort").
			ResourceGroup(*utiltestingapi.MakeFlavorQuotas("default").Resource(corev1.ResourceCPU, cpu).Obj()).
			Preemption(kueue.ClusterQueuePreemption{
				WithinClusterQueue:  kueue.PreemptionPolicyLowerPriority,
				ReclaimWithinCohort: kueue.PreemptionPolicyAny,
			}).Obj()
	}
	now := time.Now().Truncate(time.Second)
	elastic := func(name string, cq kueue.ClusterQueueReference, count int, cpu string) *kueue.Workload {
		return utiltestingapi.MakeWorkload(name, "").Priority(0).
			Annotation(constants.PartialPreemptionAnnotation, "true").
			PodSets(*utiltestingapi.MakePodSet("main", count).
				Request(corev1.ResourceCPU, cpu).
				PartialPreemptionMinRetainedCount(1).Obj()).
			SimpleReserveQuota(cq, "default", now).Obj()
	}

	cases := map[string]struct {
		quotaA, quotaB  string
		local, borrower *kueue.Workload
		incomingCPU     string
		want            []planTarget
	}{
		"restoring the local pod fits the cohort but invalidates reclaim": {
			quotaA: "4", quotaB: "4",
			local:       elastic("local", "a", 2, "1"),
			borrower:    elastic("borrower", "b", 2, "3"),
			incomingCPU: "3",
			want:        []planTarget{shrink("local", 1), shrink("borrower", 1)},
		},
		"evict only the fixed borrower": {
			quotaA: "4", quotaB: "2",
			local: elastic("local", "a", 2, "1"),
			borrower: utiltestingapi.MakeWorkload("borrower", "").Priority(0).
				Request(corev1.ResourceCPU, "4").SimpleReserveQuota("b", "default", now).Obj(),
			incomingCPU: "3",
			want:        []planTarget{shrink("local", 1), evict("borrower")},
		},
		"both floors fit but the local workload must be evicted to reclaim": {
			quotaA: "4", quotaB: "4",
			local:       elastic("local", "a", 2, "1"),
			borrower:    elastic("borrower", "b", 2, "3"),
			incomingCPU: "4",
			want:        []planTarget{evict("local"), shrink("borrower", 1)},
		},
		"retain the largest local count within nominal quota": {
			quotaA: "6", quotaB: "6",
			local:       elastic("local", "a", 4, "1"),
			borrower:    elastic("borrower", "b", 2, "4"),
			incomingCPU: "4",
			want:        []planTarget{shrink("local", 2), shrink("borrower", 1)},
		},
		"evicting a fixed local workload exposes a shrinkable borrower": {
			quotaA: "4", quotaB: "4",
			local: utiltestingapi.MakeWorkload("local", "").Priority(0).
				PodSets(*utiltestingapi.MakePodSet("main", 2).Request(corev1.ResourceCPU, "1").Obj()).
				SimpleReserveQuota("a", "default", now).Obj(),
			borrower:    elastic("borrower", "b", 2, "3"),
			incomingCPU: "3",
			want:        []planTarget{evict("local"), shrink("borrower", 1)},
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			cqs := []*kueue.ClusterQueue{queue("a", tc.quotaA), queue("b", tc.quotaB)}
			incoming := utiltestingapi.MakeWorkload("incoming", "").Priority(10).Request(corev1.ResourceCPU, tc.incomingCPU).Obj()
			f := newPlanFixture(t, fs, cqs, []*kueue.Workload{tc.local, tc.borrower}, incoming)
			targets := f.search(t, f.preemptor.getPreemptionStrategyIterator(f.ctx, f.pCtx))
			if diff := cmp.Diff(tc.want, planTargets(t, targets), planTargetCmpOpts); diff != "" {
				t.Fatalf("Unexpected targets (-want,+got):\n%s", diff)
			}
			f.issue(t, targets)
		})
	}
}
