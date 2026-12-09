package reconcilers

import (
	"context"

	opsterv1 "github.com/Opster/opensearch-k8s-operator/opensearch-operator/api/v1"
	"github.com/Opster/opensearch-k8s-operator/opensearch-operator/mocks/github.com/Opster/opensearch-k8s-operator/opensearch-operator/pkg/reconcilers/k8s"
	"github.com/Opster/opensearch-k8s-operator/opensearch-operator/pkg/helpers"
	"github.com/cisco-open/operator-tools/pkg/reconciler"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/stretchr/testify/mock"
	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
)

const scalerTestClusterName = "shared"

var _ = Describe("Scaler Reconciler", func() {
	var mockClient *k8s.MockK8sClient

	BeforeEach(func() {
		mockClient = k8s.NewMockK8sClient(GinkgoT())
	})

	When("a node pool already scaled to zero is removed from the spec with SmartScaler enabled", func() {
		It("should delete its statefulset", func() {
			// Arrange
			removedPoolSts := givenNodePoolStatefulSet("shared-masterdata-nvme", "masterdata-nvme", 0)
			setupListStatefulSets(mockClient, removedPoolSts)
			setupDeleteStatefulSet(mockClient, removedPoolSts.Name)
			underTest := newScalerReconciler(mockClient, givenSmartScalerClusterWithNodePool("masterdata-lvm"))
			result := &reconciler.CombinedResult{}

			// Act
			underTest.cleanupStatefulSets(result)

			// Assert
			Expect(result.Err).ToNot(HaveOccurred())
			assertStatefulSetDeleted(mockClient, removedPoolSts.Name)
		})
	})
})

func newScalerReconciler(k8sClient *k8s.MockK8sClient, cluster *opsterv1.OpenSearchCluster) *ScalerReconciler {
	return &ScalerReconciler{
		client:   k8sClient,
		ctx:      context.Background(),
		recorder: &helpers.MockEventRecorder{},
		instance: cluster,
	}
}

func givenSmartScalerClusterWithNodePool(nodePoolComponent string) *opsterv1.OpenSearchCluster {
	return &opsterv1.OpenSearchCluster{
		ObjectMeta: metav1.ObjectMeta{Name: scalerTestClusterName, Namespace: "opensearchs05"},
		Spec: opsterv1.ClusterSpec{
			ConfMgmt:  opsterv1.ConfMgmt{SmartScaler: true},
			NodePools: []opsterv1.NodePool{{Component: nodePoolComponent, Replicas: 3}},
		},
	}
}

func givenNodePoolStatefulSet(name string, nodePoolComponent string, replicas int32) appsv1.StatefulSet {
	return appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: "opensearchs05",
			Labels: map[string]string{
				helpers.ClusterLabel:  scalerTestClusterName,
				helpers.NodePoolLabel: nodePoolComponent,
			},
		},
		Spec: appsv1.StatefulSetSpec{Replicas: ptr.To(replicas)},
	}
}

func setupListStatefulSets(k8sClient *k8s.MockK8sClient, statefulSets ...appsv1.StatefulSet) {
	k8sClient.EXPECT().ListStatefulSets(mock.Anything, mock.Anything).
		Return(appsv1.StatefulSetList{Items: statefulSets}, nil)
}

func setupDeleteStatefulSet(k8sClient *k8s.MockK8sClient, name string) {
	k8sClient.EXPECT().ReconcileResource(statefulSetNamed(name), reconciler.StateAbsent).
		Return(&ctrl.Result{}, nil)
}

func assertStatefulSetDeleted(k8sClient *k8s.MockK8sClient, name string) {
	k8sClient.AssertCalled(GinkgoT(), "ReconcileResource", statefulSetNamed(name), reconciler.StateAbsent)
}

func statefulSetNamed(name string) interface{} {
	return mock.MatchedBy(func(object runtime.Object) bool {
		sts, isStatefulSet := object.(*appsv1.StatefulSet)
		return isStatefulSet && sts.Name == name
	})
}
