package s3

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// A 404 is ErrNotFound, a 412 ErrExists, and a failed connection or a 409 or 5xx that persists ErrUnreachable; any other refusal carries its status and code.
var (
	ErrNotFound    = errors.New("no such object")
	ErrExists      = errors.New("object already exists")
	ErrUnreachable = errors.New("s3 is unreachable")
)

const (
	defaultRegion = "us-east-1"
	attempts      = 4
	retryPause    = 200 * time.Millisecond
	firstPartSize = 16 << 20
	partsPerStep  = 2000
	maxParts      = 10000
	abortTimeout  = 30 * time.Second
)

// Place is one location in S3, written as a path-style URL: https://host[:port]/bucket[/prefix][?region=name]. The region defaults to us-east-1.
type Place struct {
	Endpoint string
	Bucket   string
	Prefix   string
	Region   string
}

func ParsePlace(s string) (Place, error) {
	u, err := url.Parse(s)
	if err != nil {
		return Place{}, fmt.Errorf("place %q: %w", s, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" || u.Host == "" {
		return Place{}, fmt.Errorf("place %q: want http(s)://host[:port]/bucket[/prefix]", s)
	}
	bucket, prefix, _ := strings.Cut(strings.Trim(u.Path, "/"), "/")
	if bucket == "" {
		return Place{}, fmt.Errorf("place %q: no bucket", s)
	}
	region := u.Query().Get("region")
	if region == "" {
		region = defaultRegion
	}
	return Place{Endpoint: u.Scheme + "://" + u.Host, Bucket: bucket, Prefix: strings.Trim(prefix, "/"), Region: region}, nil
}

func (p Place) String() string {
	s := p.Endpoint + "/" + p.Bucket
	if p.Prefix != "" {
		s += "/" + p.Prefix
	}
	if p.Region != "" && p.Region != defaultRegion {
		s += "?region=" + url.QueryEscape(p.Region)
	}
	return s
}

type Credentials struct {
	AccessKey    string
	SecretKey    string
	SessionToken string
}

// Condition says whether a write may replace an object: IfAbsent sends If-None-Match: *, IfMatch sends If-Match with the object's ETag.
type Condition struct{ ifNoneMatch, ifMatch string }

var (
	Always   = Condition{}
	IfAbsent = Condition{ifNoneMatch: "*"}
)

func IfMatch(etag string) Condition { return Condition{ifMatch: etag} }

// Client signs every request with AWS Signature Version 4. Keys are relative to the place's prefix.
type Client struct {
	place    Place
	creds    func() Credentials
	http     *http.Client
	attempts int
}

// New takes creds as a function so a rotated credential is used by the next request; an https store is checked against roots, or against the roots the binary carries when roots is nil.
func New(place Place, creds func() Credentials, roots *x509.CertPool) *Client {
	if place.Region == "" {
		place.Region = defaultRegion
	}
	return &Client{place: place, creds: creds, http: &http.Client{Transport: transportFor(roots)}, attempts: attempts}
}

// transports holds one transport for each roots pool, so every client of a store shares its connections.
var transports sync.Map

func transportFor(roots *x509.CertPool) *http.Transport {
	if t, ok := transports.Load(roots); ok {
		return t.(*http.Transport)
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DialContext = (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext
	transport.ResponseHeaderTimeout = time.Minute
	if roots != nil {
		transport.TLSClientConfig = &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
	}
	t, _ := transports.LoadOrStore(roots, transport)
	return t.(*http.Transport)
}

// Once is the client making one attempt at each request.
func (c *Client) Once() *Client {
	once := *c
	once.attempts = 1
	return &once
}

func (c *Client) Put(ctx context.Context, key string, body []byte, cond Condition) error {
	resp, err := c.do(ctx, http.MethodPut, c.keyPath(key), nil, condition(cond), body)
	if err != nil {
		return fmt.Errorf("put %s: %w", key, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return refusal("put "+key, resp)
	}
	return nil
}

// Upload sends a body of unknown length as one put when it fits the first part and as a large upload in parts otherwise.
func (c *Client) Upload(ctx context.Context, key string, body io.Reader, cond Condition) (err error) {
	var (
		uploadID string
		etags    []string
	)
	defer func() {
		if err != nil && uploadID != "" {
			c.abort(key, uploadID)
		}
	}()
	buf := make([]byte, firstPartSize)
	for {
		size := partSize(len(etags))
		if len(buf) < size {
			buf = make([]byte, size)
		}
		n, readErr := io.ReadFull(body, buf[:size])
		last := readErr == io.EOF || readErr == io.ErrUnexpectedEOF
		if readErr != nil && !last {
			return fmt.Errorf("upload %s: reading the body: %w", key, readErr)
		}
		if uploadID == "" && !last {
			var next [1]byte
			switch m, err := io.ReadFull(body, next[:]); {
			case m == 0 && err == io.EOF:
				last = true
			case err != nil:
				return fmt.Errorf("upload %s: reading the body: %w", key, err)
			default:
				body = io.MultiReader(bytes.NewReader(next[:]), body)
			}
		}
		if last && uploadID == "" {
			return c.Put(ctx, key, buf[:n], cond)
		}
		if uploadID == "" {
			if uploadID, err = c.initiate(ctx, key); err != nil {
				return err
			}
		}
		if n > 0 {
			if len(etags) == maxParts {
				return fmt.Errorf("upload %s: more than %d parts", key, maxParts)
			}
			etag, err := c.uploadPart(ctx, key, uploadID, len(etags)+1, buf[:n])
			if err != nil {
				return err
			}
			etags = append(etags, etag)
		}
		if last {
			return c.complete(ctx, key, uploadID, etags, cond)
		}
	}
}

func partSize(parts int) int { return firstPartSize << (parts / partsPerStep) }

func (c *Client) initiate(ctx context.Context, key string) (string, error) {
	resp, err := c.do(ctx, http.MethodPost, c.keyPath(key), map[string]string{"uploads": ""}, nil, nil)
	if err != nil {
		return "", fmt.Errorf("upload %s: %w", key, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", refusal("upload "+key, resp)
	}
	var result struct {
		UploadID string `xml:"UploadId"`
	}
	if err := xml.NewDecoder(resp.Body).Decode(&result); err != nil || result.UploadID == "" {
		return "", fmt.Errorf("upload %s: no upload id in the answer: %v", key, err)
	}
	return result.UploadID, nil
}

func (c *Client) uploadPart(ctx context.Context, key, uploadID string, number int, part []byte) (string, error) {
	query := map[string]string{"partNumber": strconv.Itoa(number), "uploadId": uploadID}
	resp, err := c.do(ctx, http.MethodPut, c.keyPath(key), query, nil, part)
	if err != nil {
		return "", fmt.Errorf("upload %s part %d: %w", key, number, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", refusal(fmt.Sprintf("upload %s part %d", key, number), resp)
	}
	return resp.Header.Get("ETag"), nil
}

func (c *Client) complete(ctx context.Context, key, uploadID string, etags []string, cond Condition) error {
	var list bytes.Buffer
	list.WriteString("<CompleteMultipartUpload>")
	for i, etag := range etags {
		fmt.Fprintf(&list, "<Part><PartNumber>%d</PartNumber><ETag>%s</ETag></Part>", i+1, strings.ReplaceAll(etag, `"`, "&quot;"))
	}
	list.WriteString("</CompleteMultipartUpload>")
	resp, err := c.do(ctx, http.MethodPost, c.keyPath(key), map[string]string{"uploadId": uploadID}, condition(cond), list.Bytes())
	if err != nil {
		return fmt.Errorf("upload %s: completing: %w", key, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return refusal("upload "+key+": completing", resp)
	}
	// S3 may answer 200 and carry an error in the body.
	answer, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<16))
	if !bytes.Contains(answer, []byte("<Error>")) {
		return nil
	}
	code, message := errorCode(answer)
	if code == "PreconditionFailed" {
		return fmt.Errorf("upload %s: %w", key, ErrExists)
	}
	return fmt.Errorf("upload %s: completing: s3 refused: code %s: %s", key, code, message)
}

func (c *Client) abort(key, uploadID string) {
	ctx, cancel := context.WithTimeout(context.Background(), abortTimeout)
	defer cancel()
	resp, err := c.do(ctx, http.MethodDelete, c.keyPath(key), map[string]string{"uploadId": uploadID}, nil, nil)
	if err == nil {
		resp.Body.Close()
	}
}

func (c *Client) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	body, _, err := c.GetETag(ctx, key)
	return body, err
}

// GetETag reads an object and the ETag a conditional write names it by.
func (c *Client) GetETag(ctx context.Context, key string) (io.ReadCloser, string, error) {
	resp, err := c.do(ctx, http.MethodGet, c.keyPath(key), nil, nil, nil)
	if err != nil {
		return nil, "", fmt.Errorf("get %s: %w", key, err)
	}
	if resp.StatusCode != http.StatusOK {
		defer resp.Body.Close()
		return nil, "", refusal("get "+key, resp)
	}
	return resp.Body, resp.Header.Get("ETag"), nil
}

// GetRange reads length bytes of an object from offset; a server that does not answer the range is an error.
func (c *Client) GetRange(ctx context.Context, key string, from, length int64) (io.ReadCloser, error) {
	if from < 0 || length <= 0 {
		return nil, fmt.Errorf("get %s: range %d+%d", key, from, length)
	}
	header := http.Header{"Range": {fmt.Sprintf("bytes=%d-%d", from, from+length-1)}}
	resp, err := c.do(ctx, http.MethodGet, c.keyPath(key), nil, header, nil)
	if err != nil {
		return nil, fmt.Errorf("get %s: %w", key, err)
	}
	if resp.StatusCode != http.StatusPartialContent {
		defer resp.Body.Close()
		if resp.StatusCode == http.StatusOK {
			return nil, fmt.Errorf("get %s: the store ignored the range", key)
		}
		return nil, refusal("get "+key, resp)
	}
	return resp.Body, nil
}

// Object is one object in a listing; Modified is the store's own time of its write, and Size how many bytes it holds.
type Object struct {
	Key      string
	Modified time.Time
	Size     int64
}

// List returns every object under prefix in key order, following continuation itself.
func (c *Client) List(ctx context.Context, prefix string) ([]Object, error) {
	var objects []Object
	strip := c.fullKey("")
	token := ""
	for {
		query := map[string]string{"list-type": "2", "prefix": c.fullKey(prefix)}
		if token != "" {
			query["continuation-token"] = token
		}
		page, err := c.listPage(ctx, query)
		if err != nil {
			return nil, fmt.Errorf("list %s: %w", prefix, err)
		}
		for _, o := range page.Contents {
			objects = append(objects, Object{Key: strings.TrimPrefix(o.Key, strip), Modified: o.LastModified, Size: o.Size})
		}
		if !page.Truncated || page.Next == "" {
			return objects, nil
		}
		token = page.Next
	}
}

// First is the first object under prefix whose key sorts after after; ErrNotFound when there is none.
func (c *Client) First(ctx context.Context, prefix, after string) (Object, error) {
	page, err := c.listPage(ctx, map[string]string{"list-type": "2", "prefix": c.fullKey(prefix), "start-after": c.fullKey(after), "max-keys": "1"})
	if err != nil {
		return Object{}, fmt.Errorf("list %s after %s: %w", prefix, after, err)
	}
	if len(page.Contents) == 0 {
		return Object{}, fmt.Errorf("list %s after %s: %w", prefix, after, ErrNotFound)
	}
	o := page.Contents[0]
	return Object{Key: strings.TrimPrefix(o.Key, c.fullKey("")), Modified: o.LastModified, Size: o.Size}, nil
}

// Now is the store's own time: the Date of its answer to a listing.
func (c *Client) Now(ctx context.Context) (time.Time, error) {
	resp, err := c.do(ctx, http.MethodGet, "/"+c.place.Bucket, map[string]string{"list-type": "2", "prefix": c.fullKey(""), "max-keys": "1"}, nil, nil)
	if err != nil {
		return time.Time{}, fmt.Errorf("list: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return time.Time{}, refusal("list", resp)
	}
	now, err := http.ParseTime(resp.Header.Get("Date"))
	if err != nil {
		return time.Time{}, fmt.Errorf("the store's answer to a listing carries no Date: %w", err)
	}
	return now, nil
}

type listPage struct {
	Truncated bool   `xml:"IsTruncated"`
	Next      string `xml:"NextContinuationToken"`
	Contents  []struct {
		Key          string
		LastModified time.Time
		Size         int64
	}
}

func (c *Client) listPage(ctx context.Context, query map[string]string) (listPage, error) {
	resp, err := c.do(ctx, http.MethodGet, "/"+c.place.Bucket, query, nil, nil)
	if err != nil {
		return listPage{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return listPage{}, refusal("list", resp)
	}
	var page listPage
	if err := xml.NewDecoder(resp.Body).Decode(&page); err != nil {
		return listPage{}, fmt.Errorf("reading the listing: %w", err)
	}
	return page, nil
}

func (c *Client) Delete(ctx context.Context, key string) error {
	resp, err := c.do(ctx, http.MethodDelete, c.keyPath(key), nil, nil, nil)
	if err != nil {
		return fmt.Errorf("delete %s: %w", key, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK {
		return refusal("delete "+key, resp)
	}
	return nil
}

func condition(cond Condition) http.Header {
	switch {
	case cond.ifNoneMatch != "":
		return http.Header{"If-None-Match": {cond.ifNoneMatch}}
	case cond.ifMatch != "":
		return http.Header{"If-Match": {cond.ifMatch}}
	}
	return nil
}

func (c *Client) fullKey(key string) string {
	if c.place.Prefix == "" {
		return key
	}
	return c.place.Prefix + "/" + key
}

func (c *Client) keyPath(key string) string { return "/" + c.place.Bucket + "/" + c.fullKey(key) }

func (c *Client) do(ctx context.Context, method, path string, query map[string]string, header http.Header, body []byte) (*http.Response, error) {
	target := c.place.Endpoint + encode(path, true)
	if q := canonicalQuery(query); q != "" {
		target += "?" + q
	}
	payloadHash := hashHex(body)
	var last error
	for attempt := range c.attempts {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(retryPause << (attempt - 1)):
			}
		}
		req, err := http.NewRequestWithContext(ctx, method, target, bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		for name, values := range header {
			req.Header[name] = values
		}
		sign(req, c.creds(), c.place.Region, payloadHash, time.Now())
		resp, err := c.http.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			last = err
			continue
		}
		if resp.StatusCode == http.StatusConflict || resp.StatusCode >= 500 {
			last = fmt.Errorf("status %d", resp.StatusCode)
			io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<16))
			resp.Body.Close()
			continue
		}
		return resp, nil
	}
	return nil, fmt.Errorf("%w: %s %s: %w", ErrUnreachable, method, path, last)
}

func refusal(what string, resp *http.Response) error {
	answer, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<16))
	code, message := errorCode(answer)
	switch {
	case resp.StatusCode == http.StatusNotFound && code != "NoSuchBucket":
		return fmt.Errorf("%s: %w", what, ErrNotFound)
	case resp.StatusCode == http.StatusPreconditionFailed:
		return fmt.Errorf("%s: %w", what, ErrExists)
	}
	return fmt.Errorf("%s: s3 refused: status %d, code %s: %s", what, resp.StatusCode, code, message)
}

func errorCode(answer []byte) (code, message string) {
	var e struct{ Code, Message string }
	xml.Unmarshal(answer, &e)
	return e.Code, e.Message
}

func hashHex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func mac(key []byte, data string) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(data))
	return h.Sum(nil)
}

func encode(s string, path bool) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		ch := s[i]
		switch {
		case ch >= 'A' && ch <= 'Z', ch >= 'a' && ch <= 'z', ch >= '0' && ch <= '9', ch == '-', ch == '_', ch == '.', ch == '~', ch == '/' && path:
			b.WriteByte(ch)
		default:
			fmt.Fprintf(&b, "%%%02X", ch)
		}
	}
	return b.String()
}

func canonicalQuery(query map[string]string) string {
	pairs := make([]string, 0, len(query))
	for k, v := range query {
		pairs = append(pairs, encode(k, false)+"="+encode(v, false))
	}
	sort.Strings(pairs)
	return strings.Join(pairs, "&")
}

func sign(req *http.Request, creds Credentials, region, payloadHash string, now time.Time) {
	now = now.UTC()
	day, stamp := now.Format("20060102"), now.Format("20060102T150405Z")
	req.Header.Set("X-Amz-Date", stamp)
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)
	if creds.SessionToken != "" {
		req.Header.Set("X-Amz-Security-Token", creds.SessionToken)
	}
	headers := map[string]string{"host": req.URL.Host}
	for name, values := range req.Header {
		headers[strings.ToLower(name)] = strings.TrimSpace(strings.Join(values, ","))
	}
	names := make([]string, 0, len(headers))
	for name := range headers {
		names = append(names, name)
	}
	sort.Strings(names)
	var canonicalHeaders strings.Builder
	for _, name := range names {
		canonicalHeaders.WriteString(name + ":" + headers[name] + "\n")
	}
	signed := strings.Join(names, ";")
	canonical := strings.Join([]string{req.Method, req.URL.EscapedPath(), req.URL.RawQuery, canonicalHeaders.String(), signed, payloadHash}, "\n")
	scope := day + "/" + region + "/s3/aws4_request"
	toSign := "AWS4-HMAC-SHA256\n" + stamp + "\n" + scope + "\n" + hashHex([]byte(canonical))
	key := mac(mac(mac(mac([]byte("AWS4"+creds.SecretKey), day), region), "s3"), "aws4_request")
	req.Header.Set("Authorization", fmt.Sprintf("AWS4-HMAC-SHA256 Credential=%s/%s,SignedHeaders=%s,Signature=%s",
		creds.AccessKey, scope, signed, hex.EncodeToString(mac(key, toSign))))
}
