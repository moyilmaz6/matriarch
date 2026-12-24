// Package endpoint is what an application connects with: the service names, the ports and the keys of its Secret.
package endpoint

import "fmt"

// ClusterDomain is assumed, not read from the platform.
const ClusterDomain = "cluster.local"

func WriteService(endpoint string) string { return endpoint }
func ReadService(endpoint string) string  { return endpoint + "-read" }

// WriteName is the endpoint's name for writes, an alias of the serving cluster's WritersName.
func WriteName(endpoint, namespace string) string {
	return fmt.Sprintf("%s.%s.svc.%s", WriteService(endpoint), namespace, ClusterDomain)
}

// ReadName is the endpoint's name for reads, an alias of the serving cluster's ReadersName.
func ReadName(endpoint, namespace string) string {
	return fmt.Sprintf("%s.%s.svc.%s", ReadService(endpoint), namespace, ClusterDomain)
}

func AppSecret(endpoint string) string { return endpoint + "-app" }

// AppDir is the one fixed path where a member and the application mount the application's Secret.
const AppDir = "/etc/matriarch/app"

// The keys of the application's Secret.
const (
	KeyURI           = "uri"
	KeyReadURI       = "read-uri"
	KeyUsername      = "username"
	KeyPassword      = "password"
	KeyDatabase      = "dbname"
	KeyAuthorityCert = "ca.crt"
)

// The operator's port and the paths it serves there: every database's metrics, and one database's status at PathStatus/<namespace>/<name>.
const (
	MetricsPort = 9090
	PathStatus  = "/status"
	PathMetrics = "/metrics"
)
