package reconcilers

import (
	"context"
	"net/http"
	"testing"
	"time"

	opsterv1 "github.com/Opster/opensearch-k8s-operator/opensearch-operator/api/v1"
	"github.com/Opster/opensearch-k8s-operator/opensearch-operator/mocks/github.com/Opster/opensearch-k8s-operator/opensearch-operator/pkg/reconcilers/k8s"
	"github.com/Opster/opensearch-k8s-operator/opensearch-operator/opensearch-gateway/services"
	"github.com/jarcoal/httpmock"
	"github.com/opensearch-project/opensearch-go"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
)

func TestEvictionDryRun(t *testing.T) {
	for _, path := range []string{"restart", "upgrade"} {
		for _, tc := range []struct {
			name  string
			drain bool
			err   error
		}{
			{"PDB exhausted", true, apierrors.NewTooManyRequests("disruption budget exhausted", 0)},
			{"API unavailable", false, apierrors.NewServiceUnavailable("unavailable")},
			{"allowed", false, nil},
		} {
			t.Run(path+"/"+tc.name, func(t *testing.T) {
				cluster := &opsterv1.OpenSearchCluster{ObjectMeta: metav1.ObjectMeta{Name: "test", Namespace: "ns"}}
				cluster.Spec.General.DrainDataNodes = tc.drain
				sts := appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: "test-data", Namespace: "ns"}}
				sts.Status.UpdateRevision = "new"
				target := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "test-data-0", Namespace: "ns"}}
				old := target.DeepCopy()
				old.Labels = map[string]string{appsv1.ControllerRevisionHashLabelKey: "old"}

				var steps []string
				transport := httpmock.NewMockTransport()
				transport.RegisterResponder("HEAD", "/", httpmock.NewStringResponder(200, ""))
				transport.RegisterResponder("GET", "/", httpmock.NewStringResponder(200, "{}"))
				transport.RegisterResponder("GET", "/_cluster/health", httpmock.NewStringResponder(200, `{"status":"green"}`))
				transport.RegisterResponder("PUT", "/_cluster/settings", func(*http.Request) (*http.Response, error) {
					steps = append(steps, "prepare")
					return httpmock.NewStringResponse(200, "{}"), nil
				})
				osClient, err := services.NewOsClusterClientFromConfig(opensearch.Config{Transport: transport})
				require.NoError(t, err)

				client := k8s.NewMockK8sClient(t)
				client.EXPECT().GetPod(target.Name, target.Namespace).Return(*old, nil).Once()
				client.EXPECT().DryRunEvictPod(target).Run(func(*corev1.Pod) {
					steps = append(steps, "dry-run")
				}).Return(tc.err).Once()
				expected := []string{"dry-run"}
				if tc.err == nil {
					client.EXPECT().EvictPod(target).Run(func(*corev1.Pod) {
						steps = append(steps, "evict")
					}).Return(nil).Once()
					expected = append(expected, "prepare", "evict")
				}

				if path == "restart" {
					r := RollingRestartReconciler{client: client, ctx: context.Background(), instance: cluster, osClient: osClient}
					result, err := r.restartStatefulSetPod(&sts)
					require.NoError(t, err)
					if tc.err != nil {
						require.Equal(t, ctrl.Result{Requeue: true, RequeueAfter: 10 * time.Second}, result)
					}
				} else {
					client.EXPECT().GetStatefulSet(sts.Name, sts.Namespace).Return(sts, nil)
					client.EXPECT().ListPods(mock.Anything).Return(corev1.PodList{Items: []corev1.Pod{*old}}, nil)
					if tc.err == nil {
						client.EXPECT().UpdateOpenSearchClusterStatus(mock.Anything, mock.Anything).Return(nil)
					}
					r := UpgradeReconciler{client: client, instance: cluster, osClient: osClient}
					require.NoError(t, r.doNodePoolUpgrade(opsterv1.NodePool{Component: "data"}))
				}
				require.Equal(t, expected, steps)
			})
		}
	}
}
