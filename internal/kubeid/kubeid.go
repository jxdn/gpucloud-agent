// Package kubeid holds the shape of the Kubernetes identities the hub sends
// (doc 10 §9.1), shared by the kube proxy and the apply guard.
package kubeid

import "regexp"

// UserRe matches an impersonated user, hub:<providerId>:<username>. The kube
// proxy accepts only these, and a pod's RoleBinding may name only one of
// them (spec 13 §3.1).
var UserRe = regexp.MustCompile(`^hub:[a-z0-9-]+:[^,\s]{1,256}$`)
