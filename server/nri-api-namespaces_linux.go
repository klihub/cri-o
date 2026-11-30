package server

import (
	"github.com/containerd/nri/pkg/api"
	rspec "github.com/opencontainers/runtime-spec/specs-go"
	types "k8s.io/cri-api/pkg/apis/runtime/v1"
)

type podNamespaces struct {
	hostNetwork bool
	userns      bool
	nsOpts      *types.NamespaceOption
	netPath     string
	ipcPath     string
	pidPath     string
	userPath    string
}

func effectivePodNamespaces(pod podNamespaces) []*api.LinuxNamespaceInfo {
	return []*api.LinuxNamespaceInfo{
		{
			Type: api.NamespaceTypeNetwork,
			Path: pod.netPath,
			Mode: pod.networkMode(),
		},
		{
			Type: api.NamespaceTypePID,
			Path: pod.pidPath,
			Mode: podMode(pod.nsOpts.GetPid()),
		},
		{
			Type: api.NamespaceTypeIPC,
			Path: pod.ipcPath,
			Mode: podMode(pod.nsOpts.GetIpc()),
		},
		{
			Type: api.NamespaceTypeUser,
			Path: pod.userPath,
			Mode: pod.userMode(),
		},
	}
}

func effectiveContainerNamespaces(pod podNamespaces, spec *rspec.Spec) []*api.LinuxNamespaceInfo {
	pidMode, pidPath := containerPidNamespace(pod, spec)

	// A container always uses the network, ipc and user namespaces of its pod.
	return []*api.LinuxNamespaceInfo{
		{
			Type: api.NamespaceTypeNetwork,
			Path: specNamespacePath(spec, api.NamespaceTypeNetwork),
			Mode: pod.networkMode(),
		},
		{
			Type: api.NamespaceTypePID,
			Path: pidPath,
			Mode: pidMode,
		},
		{
			Type: api.NamespaceTypeIPC,
			Path: specNamespacePath(spec, api.NamespaceTypeIPC),
			Mode: podMode(pod.nsOpts.GetIpc()),
		},
		{
			Type: api.NamespaceTypeUser,
			Path: specNamespacePath(spec, api.NamespaceTypeUser),
			Mode: pod.userMode(),
		},
		{
			Type: api.NamespaceTypeCgroup,
			Mode: containerCgroupMode(spec),
		},
	}
}

func usernsIDMappings(spec *rspec.Spec) ([]*api.LinuxIDMapping, []*api.LinuxIDMapping) {
	if spec == nil || spec.Linux == nil {
		return nil, nil
	}

	return fromOCIIDMappings(spec.Linux.UIDMappings), fromOCIIDMappings(spec.Linux.GIDMappings)
}

func fromOCIIDMappings(mappings []rspec.LinuxIDMapping) []*api.LinuxIDMapping {
	var idMappings []*api.LinuxIDMapping

	for _, m := range mappings {
		idMappings = append(idMappings, &api.LinuxIDMapping{
			HostId:      m.HostID,
			ContainerId: m.ContainerID,
			Length:      m.Size,
		})
	}

	return idMappings
}

func (pod podNamespaces) networkMode() api.NamespaceMode {
	if pod.hostNetwork {
		return api.NamespaceMode_NAMESPACE_NODE
	}

	return api.NamespaceMode_NAMESPACE_POD
}

func (pod podNamespaces) userMode() api.NamespaceMode {
	// CRI-O has a user namespace path for every pod, so the id mappings decide.
	if pod.userns {
		return api.NamespaceMode_NAMESPACE_POD
	}

	return api.NamespaceMode_NAMESPACE_NODE
}

func podMode(mode types.NamespaceMode) api.NamespaceMode {
	if mode == types.NamespaceMode_NODE {
		return api.NamespaceMode_NAMESPACE_NODE
	}

	return api.NamespaceMode_NAMESPACE_POD
}

func containerPidNamespace(pod podNamespaces, spec *rspec.Spec) (api.NamespaceMode, string) {
	if !specHasLinux(spec) {
		return api.NamespaceMode_NAMESPACE_UNKNOWN, ""
	}

	ns, ok := specNamespace(spec, api.NamespaceTypePID)
	switch {
	case !ok:
		return api.NamespaceMode_NAMESPACE_NODE, ""
	case ns.Path == "":
		return api.NamespaceMode_NAMESPACE_CONTAINER, ""
	case pod.pidPath != "" && ns.Path == pod.pidPath:
		return api.NamespaceMode_NAMESPACE_POD, ns.Path
	}

	// CRI-O drops the id of the target container, so the mode stays unknown.
	return api.NamespaceMode_NAMESPACE_UNKNOWN, ns.Path
}

func containerCgroupMode(spec *rspec.Spec) api.NamespaceMode {
	if !specHasLinux(spec) {
		return api.NamespaceMode_NAMESPACE_UNKNOWN
	}

	if _, ok := specNamespace(spec, api.NamespaceTypeCgroup); ok {
		return api.NamespaceMode_NAMESPACE_CONTAINER
	}

	return api.NamespaceMode_NAMESPACE_NODE
}

func specHasLinux(spec *rspec.Spec) bool {
	return spec != nil && spec.Linux != nil
}

func specHasUserns(spec *rspec.Spec) bool {
	return specHasLinux(spec) && len(spec.Linux.UIDMappings) > 0
}

func specNamespace(spec *rspec.Spec, nsType string) (rspec.LinuxNamespace, bool) {
	if spec == nil || spec.Linux == nil {
		return rspec.LinuxNamespace{}, false
	}

	for _, ns := range spec.Linux.Namespaces {
		if string(ns.Type) == nsType {
			return ns, true
		}
	}

	return rspec.LinuxNamespace{}, false
}

func specNamespacePath(spec *rspec.Spec, nsType string) string {
	ns, _ := specNamespace(spec, nsType)

	return ns.Path
}
