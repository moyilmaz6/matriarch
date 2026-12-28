// Package endpoint is what an application connects with: service names, ports and Secret keys.
package endpoint

import "fmt"

const ClusterDomain = "cluster.local"

func WriteService(endpoint string) string { return endpoint }
func ReadService(endpoint string) string  { return endpoint + "-read" }

// WriteName is the endpoint's name for writes.
func WriteName(endpoint, namespace string) string {
	return fmt.Sprintf("%s.%s.svc.%s", WriteService(endpoint), namespace, ClusterDomain)
}

// ReadName is the endpoint's name for reads.
func ReadName(endpoint, namespace string) string {
	return fmt.Sprintf("%s.%s.svc.%s", ReadService(endpoint), namespace, ClusterDomain)
}

func AppSecret(endpoint string) string { return endpoint + "-app" }

// AppDir is where the application's Secret is mounted.
const AppDir = "/etc/matriarch/app"

const (
	KeyURI           = "uri"
	KeyReadURI       = "read-uri"
	KeyUsername      = "username"
	KeyPassword      = "password"
	KeyDatabase      = "dbname"
	KeyAuthorityCert = "ca.crt"
)

// A database's status is at PathStatus/<namespace>/<name>.
const (
	MetricsPort = 9090
	PathStatus  = "/status"
	PathMetrics = "/metrics"
)
