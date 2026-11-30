package server

import (
	"testing"

	"github.com/containerd/nri/pkg/api"
	rspec "github.com/opencontainers/runtime-spec/specs-go"
	"github.com/stretchr/testify/require"
	types "k8s.io/cri-api/pkg/apis/runtime/v1"
)

func nsMode(infos []*api.LinuxNamespaceInfo, nsType string) api.NamespaceMode {
	for _, i := range infos {
		if i.GetType() == nsType {
			return i.GetMode()
		}
	}

	return api.NamespaceMode_NAMESPACE_UNKNOWN
}

func nsPath(infos []*api.LinuxNamespaceInfo, nsType string) string {
	for _, i := range infos {
		if i.GetType() == nsType {
			return i.GetPath()
		}
	}

	return ""
}

func specWithNamespaces(nss ...rspec.LinuxNamespace) *rspec.Spec {
	return &rspec.Spec{
		Linux: &rspec.Linux{
			Namespaces: nss,
		},
	}
}

func TestEffectivePodNamespaces(t *testing.T) {
	t.Run("pod namespaces", func(t *testing.T) {
		infos := effectivePodNamespaces(podNamespaces{
			nsOpts:   &types.NamespaceOption{},
			netPath:  "/var/run/netns/pod",
			ipcPath:  "/var/run/ipcns/pod",
			pidPath:  "/var/run/pidns/pod",
			userPath: "",
		})

		require.Equal(t, api.NamespaceMode_NAMESPACE_POD, nsMode(infos, api.NamespaceTypeNetwork))
		require.Equal(t, api.NamespaceMode_NAMESPACE_POD, nsMode(infos, api.NamespaceTypeIPC))
		require.Equal(t, api.NamespaceMode_NAMESPACE_POD, nsMode(infos, api.NamespaceTypePID))
		require.Equal(t, api.NamespaceMode_NAMESPACE_NODE, nsMode(infos, api.NamespaceTypeUser))
		require.Equal(t, "/var/run/netns/pod", nsPath(infos, api.NamespaceTypeNetwork))
		require.Equal(t, api.NamespaceMode_NAMESPACE_UNKNOWN, nsMode(infos, api.NamespaceTypeCgroup),
			"a pod has no cgroup namespace entry")
	})

	t.Run("host namespaces", func(t *testing.T) {
		infos := effectivePodNamespaces(podNamespaces{
			hostNetwork: true,
			nsOpts: &types.NamespaceOption{
				Network: types.NamespaceMode_NODE,
				Ipc:     types.NamespaceMode_NODE,
				Pid:     types.NamespaceMode_NODE,
			},
			netPath: "/proc/1/ns/net",
		})

		require.Equal(t, api.NamespaceMode_NAMESPACE_NODE, nsMode(infos, api.NamespaceTypeNetwork))
		require.Equal(t, api.NamespaceMode_NAMESPACE_NODE, nsMode(infos, api.NamespaceTypeIPC))
		require.Equal(t, api.NamespaceMode_NAMESPACE_NODE, nsMode(infos, api.NamespaceTypePID))
		require.Equal(t, "/proc/1/ns/net", nsPath(infos, api.NamespaceTypeNetwork),
			"the pinned path of the host network namespace is still reported")
	})

	t.Run("user namespace of the pod", func(t *testing.T) {
		infos := effectivePodNamespaces(podNamespaces{
			nsOpts:   &types.NamespaceOption{},
			userns:   true,
			userPath: "/var/run/userns/pod",
		})

		require.Equal(t, api.NamespaceMode_NAMESPACE_POD, nsMode(infos, api.NamespaceTypeUser))
		require.Equal(t, "/var/run/userns/pod", nsPath(infos, api.NamespaceTypeUser))
	})

	t.Run("user namespace of the node", func(t *testing.T) {
		// CRI-O reports the user namespace of the infra container even for a
		// pod without a user namespace of its own, so the path alone does not
		// tell the two apart.
		infos := effectivePodNamespaces(podNamespaces{
			nsOpts:   &types.NamespaceOption{},
			userPath: "/proc/4242/ns/user",
		})

		require.Equal(t, api.NamespaceMode_NAMESPACE_NODE, nsMode(infos, api.NamespaceTypeUser))
	})
}

func TestEffectiveContainerNamespaces(t *testing.T) {
	pod := podNamespaces{
		hostNetwork: true,
		nsOpts:      &types.NamespaceOption{Network: types.NamespaceMode_NODE},
		pidPath:     "/var/run/pidns/pod",
	}

	t.Run("namespaces of the pod", func(t *testing.T) {
		infos := effectiveContainerNamespaces(pod, specWithNamespaces())

		require.Equal(t, api.NamespaceMode_NAMESPACE_NODE, nsMode(infos, api.NamespaceTypeNetwork),
			"a container of a pod on the host network is on the host network")
		require.Equal(t, api.NamespaceMode_NAMESPACE_POD, nsMode(infos, api.NamespaceTypeIPC))
		require.Equal(t, api.NamespaceMode_NAMESPACE_NODE, nsMode(infos, api.NamespaceTypeUser))
	})

	t.Run("pid namespace modes", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			spec     *rspec.Spec
			expected api.NamespaceMode
		}{
			{
				"of the node",
				specWithNamespaces(),
				api.NamespaceMode_NAMESPACE_NODE,
			},
			{
				"private",
				specWithNamespaces(rspec.LinuxNamespace{Type: rspec.PIDNamespace}),
				api.NamespaceMode_NAMESPACE_CONTAINER,
			},
			{
				"shared with the pod",
				specWithNamespaces(rspec.LinuxNamespace{
					Type: rspec.PIDNamespace,
					Path: "/var/run/pidns/pod",
				}),
				api.NamespaceMode_NAMESPACE_POD,
			},
			{
				"of another container",
				specWithNamespaces(rspec.LinuxNamespace{
					Type: rspec.PIDNamespace,
					Path: "/proc/4242/ns/pid",
				}),
				api.NamespaceMode_NAMESPACE_UNKNOWN,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				infos := effectiveContainerNamespaces(pod, tc.spec)
				require.Equal(t, tc.expected, nsMode(infos, api.NamespaceTypePID))
			})
		}
	})

	t.Run("without a spec", func(t *testing.T) {
		infos := effectiveContainerNamespaces(pod, nil)

		require.Equal(t, api.NamespaceMode_NAMESPACE_UNKNOWN, nsMode(infos, api.NamespaceTypePID),
			"a container without a spec reports nothing about its own namespaces")
		require.Equal(t, api.NamespaceMode_NAMESPACE_UNKNOWN, nsMode(infos, api.NamespaceTypeCgroup))
		require.Equal(t, api.NamespaceMode_NAMESPACE_NODE, nsMode(infos, api.NamespaceTypeNetwork),
			"the namespaces of the pod are known without a spec")
	})

	t.Run("cgroup namespace", func(t *testing.T) {
		infos := effectiveContainerNamespaces(pod,
			specWithNamespaces(rspec.LinuxNamespace{Type: rspec.CgroupNamespace}))
		require.Equal(t, api.NamespaceMode_NAMESPACE_CONTAINER, nsMode(infos, api.NamespaceTypeCgroup))

		infos = effectiveContainerNamespaces(pod, specWithNamespaces())
		require.Equal(t, api.NamespaceMode_NAMESPACE_NODE, nsMode(infos, api.NamespaceTypeCgroup))
	})
}

func TestUsernsIDMappings(t *testing.T) {
	t.Run("mappings of a user namespace", func(t *testing.T) {
		spec := &rspec.Spec{
			Linux: &rspec.Linux{
				UIDMappings: []rspec.LinuxIDMapping{
					{HostID: 65536, ContainerID: 0, Size: 65536},
				},
				GIDMappings: []rspec.LinuxIDMapping{
					{HostID: 65536, ContainerID: 0, Size: 65536},
				},
			},
		}

		uids, gids := usernsIDMappings(spec)
		require.Equal(t, []*api.LinuxIDMapping{
			{HostId: 65536, ContainerId: 0, Length: 65536},
		}, uids)
		require.Equal(t, []*api.LinuxIDMapping{
			{HostId: 65536, ContainerId: 0, Length: 65536},
		}, gids)
	})

	t.Run("no user namespace", func(t *testing.T) {
		uids, gids := usernsIDMappings(&rspec.Spec{})
		require.Nil(t, uids)
		require.Nil(t, gids)
	})
}
