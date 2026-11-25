// Package s3test is a store in memory that answers as much of S3 as Matriarch speaks, for tests.
package s3test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

type object struct {
	body     []byte
	etag     string
	modified time.Time
}

type store struct {
	mu      sync.Mutex
	objects map[string]object
}

// NewServer serves an empty store; its URL and a bucket name are a place. Writes are conditional as S3's are, one at a time.
func NewServer() *httptest.Server {
	return httptest.NewServer(&store{objects: map[string]object{}})
}

type listing struct {
	XMLName     xml.Name `xml:"ListBucketResult"`
	IsTruncated bool
	Contents    []content
}

type content struct {
	Key          string
	LastModified time.Time
	Size         int64
}

func (s *store) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	bucket, key, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
	s.mu.Lock()
	defer s.mu.Unlock()
	name := bucket + "/" + key
	switch {
	case r.Method == http.MethodGet && key == "":
		query := r.URL.Query()
		prefix, after := bucket+"/"+query.Get("prefix"), bucket+"/"+query.Get("start-after")
		limit := -1
		if n := query.Get("max-keys"); n != "" {
			var err error
			if limit, err = strconv.Atoi(n); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
		}
		var l listing
		for _, k := range slices.Sorted(func(yield func(string) bool) {
			for k := range s.objects {
				if strings.HasPrefix(k, prefix) && k > after && !yield(k) {
					return
				}
			}
		}) {
			if len(l.Contents) == limit {
				break
			}
			o := s.objects[k]
			l.Contents = append(l.Contents, content{Key: strings.TrimPrefix(k, bucket+"/"), LastModified: o.modified, Size: int64(len(o.body))})
		}
		w.Header().Set("Content-Type", "application/xml")
		xml.NewEncoder(w).Encode(l)
	case r.Method == http.MethodGet:
		o, ok := s.objects[name]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			io.WriteString(w, "<Error><Code>NoSuchKey</Code></Error>")
			return
		}
		w.Header().Set("ETag", o.etag)
		w.Write(o.body)
	case r.Method == http.MethodPut:
		o, exists := s.objects[name]
		if r.Header.Get("If-None-Match") == "*" && exists || r.Header.Get("If-Match") != "" && r.Header.Get("If-Match") != o.etag {
			w.WriteHeader(http.StatusPreconditionFailed)
			io.WriteString(w, "<Error><Code>PreconditionFailed</Code></Error>")
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		sum := sha256.Sum256(body)
		s.objects[name] = object{body: body, etag: `"` + hex.EncodeToString(sum[:16]) + `"`, modified: time.Now().UTC()}
		w.Header().Set("ETag", s.objects[name].etag)
	case r.Method == http.MethodDelete:
		delete(s.objects, name)
		w.WriteHeader(http.StatusNoContent)
	default:
		w.WriteHeader(http.StatusNotImplemented)
	}
}
