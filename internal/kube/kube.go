package kube

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"time"
)

var (
	ErrNotFound = errors.New("not found")
	// ErrConflict says the object exists already, or changed since it was read.
	ErrConflict = errors.New("conflict")
)

// In-cluster authentication: the service account's files and the API server's address from the environment.
const (
	TokenFile     = "/var/run/secrets/kubernetes.io/serviceaccount/token"
	AuthorityFile = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
	NamespaceFile = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"
	HostEnv       = "KUBERNETES_SERVICE_HOST"
	PortEnv       = "KUBERNETES_SERVICE_PORT"
)

const (
	podsPath       = "pods"
	claimsPath     = "persistentvolumeclaims"
	servicesPath   = "services"
	secretsPath    = "secrets"
	configMapsPath = "configmaps"
	eventsPath     = "events"
	budgetsPath    = "poddisruptionbudgets"
	policyGroup    = "/apis/policy/v1"
	coreGroup      = "/api/v1"
)

// Client reaches one namespace and nothing else. The controller polls: it lists what it owns every round, so no watch is kept.
type Client struct {
	base      string
	namespace string
	http      *http.Client
}

// InCluster reads the token again on every request, so a rotated token is picked up.
func InCluster() (*Client, error) {
	host, port := os.Getenv(HostEnv), os.Getenv(PortEnv)
	if host == "" || port == "" {
		return nil, fmt.Errorf("not in a cluster: %s and %s are not set", HostEnv, PortEnv)
	}
	authority, err := os.ReadFile(AuthorityFile)
	if err != nil {
		return nil, fmt.Errorf("reading the authority file: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(authority) {
		return nil, fmt.Errorf("authority file %s holds no certificate", AuthorityFile)
	}
	namespace, err := os.ReadFile(NamespaceFile)
	if err != nil {
		return nil, fmt.Errorf("reading the namespace file: %w", err)
	}
	if _, err := os.ReadFile(TokenFile); err != nil {
		return nil, fmt.Errorf("reading the token file: %w", err)
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	transport.DialContext = (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext
	return &Client{
		base:      "https://" + net.JoinHostPort(host, port),
		namespace: strings.TrimSpace(string(namespace)),
		http:      &http.Client{Transport: transport},
	}, nil
}

func (c *Client) Namespace() string { return c.namespace }

func (c *Client) ListPods(ctx context.Context, selector Labels) ([]Pod, error) {
	var list struct{ Items []Pod }
	err := c.do(ctx, http.MethodGet, c.collection(podsPath), selectorQuery(selector), "", nil, &list)
	return list.Items, err
}

func (c *Client) CreatePod(ctx context.Context, pod Pod) error {
	pod.TypeMeta = TypeMeta{APIVersion: "v1", Kind: "Pod"}
	return c.do(ctx, http.MethodPost, c.collection(podsPath), nil, "", pod, nil)
}

// DeletePod deletes exactly the pod with this UID, never a newer one under the same name; now deletes it with no grace period.
func (c *Client) DeletePod(ctx context.Context, name, uid string, now bool) error {
	options := map[string]any{"preconditions": map[string]string{"uid": uid}}
	if now {
		options["gracePeriodSeconds"] = 0
	}
	return c.remove(ctx, podsPath, name, options)
}

// UpdatePod turns the pod's labels and annotations from what was read into want; it fails with ErrConflict when the pod changed since it was read.
func (c *Client) UpdatePod(ctx context.Context, read, want Meta) error {
	return c.patchMeta(ctx, podsPath, read, want)
}

func (c *Client) ListClaims(ctx context.Context, selector Labels) ([]Claim, error) {
	var list struct{ Items []Claim }
	err := c.do(ctx, http.MethodGet, c.collection(claimsPath), selectorQuery(selector), "", nil, &list)
	return list.Items, err
}

func (c *Client) CreateClaim(ctx context.Context, claim Claim) error {
	claim.TypeMeta = TypeMeta{APIVersion: "v1", Kind: "PersistentVolumeClaim"}
	return c.do(ctx, http.MethodPost, c.collection(claimsPath), nil, "", claim, nil)
}

// DeleteClaim deletes exactly the claim with this UID.
func (c *Client) DeleteClaim(ctx context.Context, name, uid string) error {
	return c.remove(ctx, claimsPath, name, map[string]any{"preconditions": map[string]string{"uid": uid}})
}

// UpdateClaim turns the claim's labels and annotations from what was read into want; it fails with ErrConflict when the claim changed since it was read.
func (c *Client) UpdateClaim(ctx context.Context, read, want Meta) error {
	return c.patchMeta(ctx, claimsPath, read, want)
}

// patchMeta carries the resourceVersion read, so the server refuses the patch when the object changed since.
func (c *Client) patchMeta(ctx context.Context, resource string, read, want Meta) error {
	patch := map[string]any{"metadata": map[string]any{
		"resourceVersion": read.ResourceVersion,
		"labels":          mergePatch(read.Labels, want.Labels),
		"annotations":     mergePatch(read.Annotations, want.Annotations),
	}}
	return c.do(ctx, http.MethodPatch, c.object(resource, read.Name), nil, "application/merge-patch+json", patch, nil)
}

func (c *Client) ListServices(ctx context.Context, selector Labels) ([]Service, error) {
	var list struct{ Items []Service }
	err := c.do(ctx, http.MethodGet, c.collection(servicesPath), selectorQuery(selector), "", nil, &list)
	return list.Items, err
}

func (c *Client) GetService(ctx context.Context, name string) (Service, error) {
	var service Service
	err := c.do(ctx, http.MethodGet, c.object(servicesPath, name), nil, "", nil, &service)
	return service, err
}

func (c *Client) CreateService(ctx context.Context, service Service) error {
	service.TypeMeta = TypeMeta{APIVersion: "v1", Kind: "Service"}
	return c.do(ctx, http.MethodPost, c.collection(servicesPath), nil, "", service, nil)
}

// UpdateService fails with ErrConflict when the service changed since it was read.
func (c *Client) UpdateService(ctx context.Context, service Service) error {
	service.TypeMeta = TypeMeta{APIVersion: "v1", Kind: "Service"}
	return c.do(ctx, http.MethodPut, c.object(servicesPath, service.Meta.Name), nil, "", service, nil)
}

func (c *Client) ListSecrets(ctx context.Context, selector Labels) ([]Secret, error) {
	var list struct{ Items []Secret }
	err := c.do(ctx, http.MethodGet, c.collection(secretsPath), selectorQuery(selector), "", nil, &list)
	return list.Items, err
}

func (c *Client) GetSecret(ctx context.Context, name string) (Secret, error) {
	var secret Secret
	err := c.do(ctx, http.MethodGet, c.object(secretsPath, name), nil, "", nil, &secret)
	return secret, err
}

func (c *Client) CreateSecret(ctx context.Context, secret Secret) error {
	secret.TypeMeta = TypeMeta{APIVersion: "v1", Kind: "Secret"}
	return c.do(ctx, http.MethodPost, c.collection(secretsPath), nil, "", secret, nil)
}

// UpdateSecret fails with ErrConflict when the secret changed since it was read.
func (c *Client) UpdateSecret(ctx context.Context, secret Secret) error {
	secret.TypeMeta = TypeMeta{APIVersion: "v1", Kind: "Secret"}
	return c.do(ctx, http.MethodPut, c.object(secretsPath, secret.Meta.Name), nil, "", secret, nil)
}

// DeleteService deletes the Service of the name.
func (c *Client) DeleteService(ctx context.Context, name string) error {
	return c.remove(ctx, servicesPath, name, nil)
}

// DeleteSecret deletes the Secret of the name.
func (c *Client) DeleteSecret(ctx context.Context, name string) error {
	return c.remove(ctx, secretsPath, name, nil)
}

func (c *Client) ListConfigMaps(ctx context.Context, selector Labels) ([]ConfigMap, error) {
	var list struct{ Items []ConfigMap }
	err := c.do(ctx, http.MethodGet, c.collection(configMapsPath), selectorQuery(selector), "", nil, &list)
	return list.Items, err
}

func (c *Client) CreateConfigMap(ctx context.Context, configMap ConfigMap) error {
	configMap.TypeMeta = TypeMeta{APIVersion: "v1", Kind: "ConfigMap"}
	return c.do(ctx, http.MethodPost, c.collection(configMapsPath), nil, "", configMap, nil)
}

// UpdateConfigMap fails with ErrConflict when the ConfigMap changed since it was read.
func (c *Client) UpdateConfigMap(ctx context.Context, configMap ConfigMap) error {
	configMap.TypeMeta = TypeMeta{APIVersion: "v1", Kind: "ConfigMap"}
	return c.do(ctx, http.MethodPut, c.object(configMapsPath, configMap.Meta.Name), nil, "", configMap, nil)
}

// DeleteConfigMap deletes exactly the ConfigMap with this UID.
func (c *Client) DeleteConfigMap(ctx context.Context, name, uid string) error {
	return c.remove(ctx, configMapsPath, name, map[string]any{"preconditions": map[string]string{"uid": uid}})
}

func (c *Client) GetBudget(ctx context.Context, name string) (PodDisruptionBudget, error) {
	var budget PodDisruptionBudget
	err := c.do(ctx, http.MethodGet, c.in(policyGroup, budgetsPath)+"/"+url.PathEscape(name), nil, "", nil, &budget)
	return budget, err
}

func (c *Client) CreateBudget(ctx context.Context, budget PodDisruptionBudget) error {
	budget.TypeMeta = TypeMeta{APIVersion: "policy/v1", Kind: "PodDisruptionBudget"}
	return c.do(ctx, http.MethodPost, c.in(policyGroup, budgetsPath), nil, "", budget, nil)
}

// UpdateBudget fails with ErrConflict when the budget changed since it was read.
func (c *Client) UpdateBudget(ctx context.Context, budget PodDisruptionBudget) error {
	budget.TypeMeta = TypeMeta{APIVersion: "policy/v1", Kind: "PodDisruptionBudget"}
	return c.do(ctx, http.MethodPut, c.in(policyGroup, budgetsPath)+"/"+url.PathEscape(budget.Meta.Name), nil, "", budget, nil)
}

func (c *Client) DeleteBudget(ctx context.Context, name string) error {
	err := c.do(ctx, http.MethodDelete, c.in(policyGroup, budgetsPath)+"/"+url.PathEscape(name), nil, "", nil, nil)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	return err
}

func (c *Client) CreateEvent(ctx context.Context, event Event) error {
	event.TypeMeta = TypeMeta{APIVersion: "v1", Kind: "Event"}
	if event.Meta.Name == "" {
		event.Meta.GenerateName = event.InvolvedObject.Name + "."
	}
	if event.InvolvedObject.Namespace == "" {
		event.InvolvedObject.Namespace = c.namespace
	}
	return c.do(ctx, http.MethodPost, c.collection(eventsPath), nil, "", event, nil)
}

func (c *Client) collection(resource string) string { return c.in(coreGroup, resource) }

func (c *Client) in(group, resource string) string {
	return group + "/namespaces/" + url.PathEscape(c.namespace) + "/" + resource
}

func (c *Client) object(resource, name string) string {
	return c.collection(resource) + "/" + url.PathEscape(name)
}

// remove treats a missing object as deleted: gone is gone.
func (c *Client) remove(ctx context.Context, resource, name string, options map[string]any) error {
	err := c.do(ctx, http.MethodDelete, c.object(resource, name), nil, "", options, nil)
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	return err
}

// do sends one request; a 404 is ErrNotFound and a 409 ErrConflict.
func (c *Client) do(ctx context.Context, method, path string, query url.Values, contentType string, in, out any) error {
	var body io.Reader
	if in != nil {
		encoded, err := json.Marshal(in)
		if err != nil {
			return fmt.Errorf("%s %s: %w", method, path, err)
		}
		body = bytes.NewReader(encoded)
	}
	target := c.base + path
	if len(query) > 0 {
		target += "?" + query.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, method, target, body)
	if err != nil {
		return fmt.Errorf("%s %s: %w", method, path, err)
	}
	token, err := os.ReadFile(TokenFile)
	if err != nil {
		return fmt.Errorf("reading the token file: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(token)))
	req.Header.Set("Accept", "application/json")
	if in != nil {
		if contentType == "" {
			contentType = "application/json"
		}
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("%s %s: %w", method, path, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return refusal(method+" "+path, resp)
	}
	if out == nil {
		return nil
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return fmt.Errorf("%s %s: decoding the answer: %w", method, path, err)
	}
	return nil
}

func refusal(what string, resp *http.Response) error {
	answer, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<16))
	var status struct{ Message string }
	json.Unmarshal(answer, &status)
	switch resp.StatusCode {
	case http.StatusNotFound:
		return fmt.Errorf("%s: %w", what, ErrNotFound)
	case http.StatusConflict:
		return fmt.Errorf("%s: %w: %s", what, ErrConflict, status.Message)
	}
	return fmt.Errorf("%s: kubernetes refused: status %d: %s", what, resp.StatusCode, status.Message)
}

func selectorQuery(selector Labels) url.Values {
	if len(selector) == 0 {
		return nil
	}
	pairs := make([]string, 0, len(selector))
	for k, v := range selector {
		pairs = append(pairs, k+"="+v)
	}
	sort.Strings(pairs)
	return url.Values{"labelSelector": {strings.Join(pairs, ",")}}
}

// mergePatch is the merge patch that turns current into want: every wanted key, and null for each current key that is not wanted.
func mergePatch(current, want map[string]string) map[string]*string {
	patch := make(map[string]*string, len(current)+len(want))
	for k := range current {
		patch[k] = nil
	}
	for k, v := range want {
		patch[k] = &v
	}
	return patch
}
