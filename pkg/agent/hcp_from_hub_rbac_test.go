package agent

import (
	"context"
	"testing"

	"github.com/go-logr/zapr"
	"github.com/stolostron/hypershift-addon-operator/pkg/util"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clusterv1 "open-cluster-management.io/api/cluster/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func newHCPFromHubRBACScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, rbacv1.AddToScheme(scheme), "failed to add rbac scheme")
	require.NoError(t, clusterv1.AddToScheme(scheme), "failed to add cluster scheme")
	return scheme
}

func newHCPFromHubRBACLogger(t *testing.T) *zap.Logger {
	t.Helper()
	log, err := zap.NewDevelopment()
	require.NoError(t, err, "failed to create logger")
	return log
}

func hubManagedCluster(name string, selfManaged bool) *clusterv1.ManagedCluster {
	mc := &clusterv1.ManagedCluster{ObjectMeta: metav1.ObjectMeta{Name: name}}
	if selfManaged {
		mc.Labels = map[string]string{localClusterLabelName: localClusterLabelValue}
	}
	return mc
}

func newHCPFromHubRBACController(t *testing.T, clusterName, hubNS string, objs ...client.Object) *AddonStatusController {
	t.Helper()
	scheme := newHCPFromHubRBACScheme(t)
	cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
	return &AddonStatusController{
		spokeClient:         cl,
		hubClient:           cl,
		log:                 zapr.NewLogger(newHCPFromHubRBACLogger(t)),
		clusterName:         clusterName,
		localClusterName:    util.LocalClusterName,
		hubManagerNamespace: hubNS,
	}
}

func Test_ensureHCPFromHubProxyRBAC_WhenRemoteHostingCluster_ItShouldBindHubManagerSA(t *testing.T) {
	c := newHCPFromHubRBACController(t, "yikim-hosting", "my-mce-ns", hubManagedCluster("yikim-hosting", false))
	require.NoError(t, c.ensureHCPFromHubProxyRBAC(context.Background()),
		"expected ensureHCPFromHubProxyRBAC to succeed on a remote hosting cluster")

	crb := &rbacv1.ClusterRoleBinding{}
	require.NoError(t, c.spokeClient.Get(context.Background(),
		types.NamespacedName{Name: util.HCPFromHubProxyClusterRoleBinding}, crb),
		"expected hypershift-addon-hcp-from-hub ClusterRoleBinding to exist")
	assert.Equal(t, util.ACMHCPHostingAdminClusterRole, crb.RoleRef.Name,
		"binding must use acm-hcp-hosting:admin")
	require.Len(t, crb.Subjects, 1, "binding must have one subject")
	assert.Equal(t, util.HubManagerClusterProxyUser("my-mce-ns"), crb.Subjects[0].Name,
		"subject must use the hub manager namespace")
	assert.Equal(t, rbacv1.UserKind, crb.Subjects[0].Kind, "subject kind must be User")

	require.NoError(t, deleteHCPFromHubProxyRBAC(context.Background(), c.spokeClient),
		"expected deleteHCPFromHubProxyRBAC to succeed")
	err := c.spokeClient.Get(context.Background(),
		types.NamespacedName{Name: util.HCPFromHubProxyClusterRoleBinding}, crb)
	assert.True(t, apierrors.IsNotFound(err), "ClusterRoleBinding should be removed on cleanup")
}

func Test_ensureHCPFromHubProxyRBAC_WhenLocalCluster_ItShouldSkip(t *testing.T) {
	c := newHCPFromHubRBACController(t, util.LocalClusterName, "", hubManagedCluster(util.LocalClusterName, true))
	require.NoError(t, c.ensureHCPFromHubProxyRBAC(context.Background()),
		"expected ensureHCPFromHubProxyRBAC to skip local-cluster without error")

	crb := &rbacv1.ClusterRoleBinding{}
	err := c.spokeClient.Get(context.Background(),
		types.NamespacedName{Name: util.HCPFromHubProxyClusterRoleBinding}, crb)
	assert.True(t, apierrors.IsNotFound(err), "local-cluster must not create the remote proxy binding")
}

func Test_ensureHCPFromHubProxyRBAC_WhenRenamedSelfManagedCluster_ItShouldSkip(t *testing.T) {
	c := newHCPFromHubRBACController(t, "hub-a", "", hubManagedCluster("hub-a", true))
	c.localClusterName = "hub-a"
	require.NoError(t, c.ensureHCPFromHubProxyRBAC(context.Background()),
		"expected skip when the hub ManagedCluster has local-cluster=true")

	crb := &rbacv1.ClusterRoleBinding{}
	err := c.spokeClient.Get(context.Background(),
		types.NamespacedName{Name: util.HCPFromHubProxyClusterRoleBinding}, crb)
	assert.True(t, apierrors.IsNotFound(err), "renamed self-managed hub must not create the remote proxy binding")
}

func Test_ensureHCPFromHubProxyRBAC_WhenNestedHubImportedAsOwnName_ItShouldBind(t *testing.T) {
	// clusterName equals the spoke's own local-cluster name, but the parent hub
	// ManagedCluster is not labeled local-cluster=true — same topology as a nested
	// ACM hub imported under its self-managed name.
	c := newHCPFromHubRBACController(t, "hub-a", "multicluster-engine", hubManagedCluster("hub-a", false))
	c.localClusterName = "hub-a"
	require.NoError(t, c.ensureHCPFromHubProxyRBAC(context.Background()),
		"nested hub imported under its own name must still get the remote proxy binding")

	crb := &rbacv1.ClusterRoleBinding{}
	require.NoError(t, c.spokeClient.Get(context.Background(),
		types.NamespacedName{Name: util.HCPFromHubProxyClusterRoleBinding}, crb),
		"expected hypershift-addon-hcp-from-hub ClusterRoleBinding on nested hub")
}

func Test_ensureHCPFromHubProxyRBAC_WhenHubLookupFails_ItShouldReturnError(t *testing.T) {
	c := newHCPFromHubRBACController(t, "hub-a", "")
	err := c.ensureHCPFromHubProxyRBAC(context.Background())
	require.Error(t, err, "missing hub ManagedCluster must not skip or bind silently")
	assert.Contains(t, err.Error(), "lookup hosting cluster hub-a",
		"error must identify the hosting cluster")

	crb := &rbacv1.ClusterRoleBinding{}
	getErr := c.spokeClient.Get(context.Background(),
		types.NamespacedName{Name: util.HCPFromHubProxyClusterRoleBinding}, crb)
	assert.True(t, apierrors.IsNotFound(getErr), "lookup failure must not create the binding")
}
