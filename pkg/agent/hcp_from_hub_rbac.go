package agent

import (
	"context"
	"fmt"
	"strings"

	"github.com/stolostron/hypershift-addon-operator/pkg/util"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	clusterv1 "open-cluster-management.io/api/cluster/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

// ensureHCPFromHubProxyRBAC grants the hub HCP proxy ServiceAccount (as mapped by
// cluster-proxy on a remote spoke) the acm-hcp-hosting:admin ClusterRole.
//
// That ClusterRole is installed on spokes by multicluster-role-assignment fine-grained RBAC.
//
// cluster-proxy service-proxy impersonates
// cluster:hub:system:serviceaccount:<hub-ns>:<sa> when the request has no
// Impersonate-* headers. The HCP proxy must omit those headers for remote
// hosting clusters (hub tokens are not valid on the spoke). This binding is
// skipped when the hub ManagedCluster is self-managed (local-cluster=true),
// matching shouldImpersonateCallerOnSpoke — not when clusterName equals the
// spoke's own local-cluster name (a nested hub imported under that name).
func (c *AddonStatusController) ensureHCPFromHubProxyRBAC(ctx context.Context) error {
	skip, err := c.shouldSkipHCPFromHubProxyRBAC(ctx)
	if err != nil {
		return err
	}
	if skip {
		return nil
	}

	crb := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name: util.HCPFromHubProxyClusterRoleBinding,
		},
	}
	_, err = controllerutil.CreateOrUpdate(ctx, c.spokeClient, crb, func() error {
		crb.RoleRef = rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName,
			Kind:     "ClusterRole",
			Name:     util.ACMHCPHostingAdminClusterRole,
		}
		crb.Subjects = []rbacv1.Subject{
			{
				APIGroup: rbacv1.GroupName,
				Kind:     rbacv1.UserKind,
				Name:     util.HubManagerClusterProxyUser(c.hubManagerNamespace),
			},
		}
		return nil
	})
	return err
}

// shouldSkipHCPFromHubProxyRBAC reports whether this agent is on the hub's
// self-managed cluster. Same rule as the HCP proxy: well-known name
// local-cluster, otherwise the hub ManagedCluster has local-cluster=true.
func (c *AddonStatusController) shouldSkipHCPFromHubProxyRBAC(ctx context.Context) (bool, error) {
	if strings.EqualFold(c.clusterName, util.LocalClusterName) {
		return true, nil
	}
	mc := &clusterv1.ManagedCluster{}
	if err := c.hubClient.Get(ctx, types.NamespacedName{Name: c.clusterName}, mc); err != nil {
		return false, fmt.Errorf("lookup hosting cluster %s: %w", c.clusterName, err)
	}
	return mc.Labels[localClusterLabelName] == localClusterLabelValue, nil
}

// deleteHCPFromHubProxyRBAC removes the remote-spoke binding created by ensureHCPFromHubProxyRBAC.
func deleteHCPFromHubProxyRBAC(ctx context.Context, spokeClient client.Client) error {
	crb := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: util.HCPFromHubProxyClusterRoleBinding},
	}
	if err := spokeClient.Delete(ctx, crb); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return nil
}
