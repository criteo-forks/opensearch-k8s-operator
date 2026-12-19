package k8s

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestEvictionOptions(t *testing.T) {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "data-0", Namespace: "test"}}
	var requests [][]string
	c := interceptor.NewClient(nil, interceptor.Funcs{
		SubResourceCreate: func(_ context.Context, _ client.Client, name string, obj, body client.Object, opts ...client.SubResourceCreateOption) error {
			require.Equal(t, "eviction", name)
			require.Equal(t, pod, obj)
			require.IsType(t, &policyv1.Eviction{}, body)
			options := &client.SubResourceCreateOptions{}
			options.ApplyOptions(opts)
			requests = append(requests, options.DryRun)
			return nil
		},
	})
	kube := K8sClientImpl{Client: c, ctx: context.Background()}
	require.NoError(t, kube.DryRunEvictPod(pod))
	require.NoError(t, kube.EvictPod(pod))
	require.Equal(t, [][]string{{metav1.DryRunAll}, nil}, requests)
}
