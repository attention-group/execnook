package objectstore

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeS3 is an in-memory S3-compatible endpoint. It is deliberately strict about
// the parts of the protocol the adapter relies on: every part body must hash to
// the x-amz-content-sha256 the request was signed with, a commit must list the
// parts that were actually received, and an abort must remove them. A test can
// inject one transient failure per operation label to exercise retries.
type fakeS3 struct {
	t      *testing.T
	bucket string

	mu      sync.Mutex
	objects map[string]*fakeObject
	uploads map[string]*fakeUpload
	nextID  int
	calls   []string
	failOne map[string]int
	health  int

	listPageSize  int
	listDropToken bool
	listFail      int
}

type fakeObject struct {
	body        []byte
	meta        map[string]string
	contentType string
	etag        string
	modified    time.Time
}

// fakeObjectTime is the deterministic modification time of objects the fake
// service stores; tests compare it against an injected sweep clock.
var fakeObjectTime = time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)

type fakeUpload struct {
	key     string
	meta    map[string]string
	parts   map[int][]byte
	ordered []int
}

func newFakeS3(t *testing.T, bucket string) (*fakeS3, *httptest.Server) {
	t.Helper()
	f := &fakeS3{
		t:       t,
		bucket:  bucket,
		objects: map[string]*fakeObject{},
		uploads: map[string]*fakeUpload{},
		failOne: map[string]int{},
		health:  http.StatusOK,
	}
	server := httptest.NewServer(http.HandlerFunc(f.handle))
	t.Cleanup(server.Close)
	return f, server
}

// failOnce makes the next request of this operation answer 503.
func (f *fakeS3) failOnce(label string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failOne[label]++
}

func (f *fakeS3) record(label string) {
	f.calls = append(f.calls, label)
}

func (f *fakeS3) callCount(label string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.calls {
		if c == label {
			n++
		}
	}
	return n
}

func (f *fakeS3) putObject(key string, body []byte, meta map[string]string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	sum := sha256.Sum256(body)
	stored := map[string]string{"sha256": hex.EncodeToString(sum[:])}
	for k, v := range meta {
		stored[k] = v
	}
	copied := make([]byte, len(body))
	copy(copied, body)
	f.objects[key] = &fakeObject{body: copied, meta: stored, contentType: "application/octet-stream", etag: "etag-" + key, modified: fakeObjectTime}
}

func (f *fakeS3) object(key string) (*fakeObject, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	obj, ok := f.objects[key]
	return obj, ok
}

func (f *fakeS3) startUpload(key string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextID++
	id := fmt.Sprintf("upload-%d", f.nextID)
	f.uploads[id] = &fakeUpload{key: key, parts: map[int][]byte{}, meta: map[string]string{}}
	return id
}

func (f *fakeS3) openUploads() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.uploads)
}

func (f *fakeS3) handle(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()

	kind := f.kind(r)
	f.record(kind)
	if n := f.failOne[kind]; n > 0 {
		f.failOne[kind] = n - 1
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}

	if err := f.checkSignature(r); err != nil {
		f.t.Errorf("signature check failed for %s: %v", kind, err)
		w.WriteHeader(http.StatusForbidden)
		return
	}

	query := r.URL.Query()
	key := f.objectKey(r.URL.Path)

	switch kind {
	case "health":
		w.WriteHeader(f.health)
	case "list":
		f.listUploads(w, query)
	case "list-objects":
		f.listObjects(w, r, query)
	case "create":
		f.create(w, r, key)
	case "complete":
		f.complete(w, r, key, query.Get("uploadId"))
	case "abort":
		f.abort(w, key, query.Get("uploadId"))
	case "put":
		f.putWhole(w, r, key)
	case "head":
		f.head(w, key)
	case "get":
		f.get(w, key)
	case "delete":
		f.delete(w, key)
	default:
		if strings.HasPrefix(kind, "part") {
			f.putPart(w, r, key, query)
			return
		}
		w.WriteHeader(http.StatusNotImplemented)
	}
}

// kind names the operation so a test can inject one transient failure into a
// specific step (a part, the commit, the create) instead of "some request".
func (f *fakeS3) objectKey(path string) string {
	trimmed := strings.TrimPrefix(path, "/")
	if trimmed == f.bucket || !strings.HasPrefix(trimmed, f.bucket+"/") {
		return ""
	}
	return strings.TrimPrefix(trimmed, f.bucket+"/")
}

func (f *fakeS3) kind(r *http.Request) string {
	query := r.URL.Query()
	key := f.objectKey(r.URL.Path)
	switch {
	case r.Method == http.MethodPost && query.Has("uploads"):
		return "create"
	case r.Method == http.MethodPut && query.Has("partNumber"):
		return "part" + query.Get("partNumber")
	case r.Method == http.MethodPost && query.Has("uploadId"):
		return "complete"
	case r.Method == http.MethodDelete && query.Has("uploadId"):
		return "abort"
	case r.Method == http.MethodGet && query.Has("uploads"):
		return "list"
	case r.Method == http.MethodGet && query.Get("list-type") == "2":
		return "list-objects"
	case r.Method == http.MethodHead && key == "":
		return "health"
	case r.Method == http.MethodPut:
		return "put"
	case r.Method == http.MethodHead:
		return "head"
	case r.Method == http.MethodGet:
		return "get"
	case r.Method == http.MethodDelete:
		return "delete"
	}
	return "unknown"
}

// checkSignature proves the request was signed over the payload it carries and
// with the scope the credentials call for. It is not a second S3 verifier; the
// signature arithmetic itself is covered by a fixed vector in sigv4_test.go.
func (f *fakeS3) checkSignature(r *http.Request) error {
	auth := r.Header.Get("Authorization")
	if !strings.HasPrefix(auth, sigV4Algorithm+" Credential=") {
		return fmt.Errorf("authorization header %q is not SigV4", auth)
	}
	if r.Header.Get("X-Amz-Date") == "" {
		return fmt.Errorf("x-amz-date missing")
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return err
	}
	r.Body = io.NopCloser(strings.NewReader(string(body)))
	claimed := r.Header.Get("X-Amz-Content-Sha256")
	actual := sha256Hex(body)
	if claimed != actual {
		return fmt.Errorf("payload hash %s does not match body %s", claimed, actual)
	}
	if !strings.Contains(auth, "SignedHeaders=host;x-amz-content-sha256;x-amz-date") &&
		!strings.Contains(auth, "SignedHeaders=content-type;host;x-amz-content-sha256;x-amz-date") &&
		!strings.Contains(auth, "SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-meta-") &&
		!strings.Contains(auth, "SignedHeaders=content-type;host;x-amz-content-sha256;x-amz-date;x-amz-meta-") {
		return fmt.Errorf("unexpected signed headers in %q", auth)
	}
	if !strings.Contains(auth, "Credential=test-access/") || !strings.Contains(auth, "/us-east-1/s3/aws4_request") {
		return fmt.Errorf("unexpected credential scope in %q", auth)
	}
	return nil
}

func (f *fakeS3) create(w http.ResponseWriter, r *http.Request, key string) {
	f.nextID++
	id := fmt.Sprintf("upload-%d", f.nextID)
	upload := &fakeUpload{key: key, parts: map[int][]byte{}, meta: map[string]string{}}
	for name, values := range r.Header {
		lower := strings.ToLower(name)
		if strings.HasPrefix(lower, "x-amz-meta-") {
			upload.meta[strings.TrimPrefix(lower, "x-amz-meta-")] = values[0]
		}
	}
	f.uploads[id] = upload
	w.Header().Set("Content-Type", "application/xml")
	_, _ = io.WriteString(w, `<InitiateMultipartUploadResult><Bucket>`+f.bucket+`</Bucket><Key>`+
		key+`</Key><UploadId>`+id+`</UploadId></InitiateMultipartUploadResult>`)
}

func (f *fakeS3) putPart(w http.ResponseWriter, r *http.Request, key string, query url.Values) {
	id := query.Get("uploadId")
	upload, ok := f.uploads[id]
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `<Error><Code>NoSuchUpload</Code><Message>gone</Message></Error>`)
		return
	}
	number, err := strconv.Atoi(query.Get("partNumber"))
	if err != nil || number < 1 {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	body, _ := io.ReadAll(r.Body)
	upload.parts[number] = body
	upload.ordered = append(upload.ordered, number)
	w.Header().Set("ETag", fmt.Sprintf(`"part-%d-%s"`, number, sha256Hex(body)[:8]))
}

func (f *fakeS3) complete(w http.ResponseWriter, r *http.Request, key, id string) {
	upload, ok := f.uploads[id]
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `<Error><Code>NoSuchUpload</Code><Message>gone</Message></Error>`)
		return
	}
	body, _ := io.ReadAll(r.Body)
	var req completeRequest
	if err := xml.Unmarshal(body, &req); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	var joined []byte
	for i, part := range req.Parts {
		got, ok := upload.parts[part.PartNumber]
		if !ok {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, `<Error><Code>InvalidPart</Code><Message>missing part</Message></Error>`)
			return
		}
		want := fmt.Sprintf(`"part-%d-%s"`, part.PartNumber, sha256Hex(got)[:8])
		if part.ETag != want {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, `<Error><Code>InvalidPart</Code><Message>etag mismatch</Message></Error>`)
			return
		}
		if i > 0 && part.PartNumber != req.Parts[i-1].PartNumber+1 {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, `<Error><Code>InvalidPartOrder</Code><Message>order</Message></Error>`)
			return
		}
		joined = append(joined, got...)
	}
	meta := upload.meta
	f.objects[key] = &fakeObject{body: joined, meta: meta, contentType: "application/octet-stream", etag: `"final-` + id + `"`, modified: fakeObjectTime}
	delete(f.uploads, id)
	w.Header().Set("Content-Type", "application/xml")
	_, _ = io.WriteString(w, `<CompleteMultipartUploadResult><Key>`+key+
		`</Key><ETag>"final-`+id+`"</ETag></CompleteMultipartUploadResult>`)
}

func (f *fakeS3) abort(w http.ResponseWriter, key, id string) {
	delete(f.uploads, id)
	w.WriteHeader(http.StatusNoContent)
}

func (f *fakeS3) putWhole(w http.ResponseWriter, r *http.Request, key string) {
	body, _ := io.ReadAll(r.Body)
	meta := map[string]string{}
	for name, values := range r.Header {
		lower := strings.ToLower(name)
		if strings.HasPrefix(lower, "x-amz-meta-") {
			meta[strings.TrimPrefix(lower, "x-amz-meta-")] = values[0]
		}
	}
	f.objects[key] = &fakeObject{body: body, meta: meta, contentType: r.Header.Get("Content-Type"), etag: `"whole-` + key + `"`, modified: fakeObjectTime}
	w.Header().Set("ETag", `"whole-`+key+`"`)
}

func (f *fakeS3) head(w http.ResponseWriter, key string) {
	obj, ok := f.objects[key]
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	f.writeObjectHeaders(w, obj)
	w.Header().Set("Content-Length", strconv.Itoa(len(obj.body)))
	w.WriteHeader(http.StatusOK)
}

func (f *fakeS3) get(w http.ResponseWriter, key string) {
	obj, ok := f.objects[key]
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `<Error><Code>NoSuchKey</Code><Message>absent</Message></Error>`)
		return
	}
	f.writeObjectHeaders(w, obj)
	w.Header().Set("Content-Length", strconv.Itoa(len(obj.body)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(obj.body)
}

func (f *fakeS3) writeObjectHeaders(w http.ResponseWriter, obj *fakeObject) {
	w.Header().Set("ETag", obj.etag)
	w.Header().Set("Content-Type", obj.contentType)
	for k, v := range obj.meta {
		w.Header().Set("x-amz-meta-"+k, v)
	}
	w.Header().Set("x-amz-version-id", "v1")
}

func (f *fakeS3) delete(w http.ResponseWriter, key string) {
	if _, ok := f.objects[key]; !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	delete(f.objects, key)
	w.WriteHeader(http.StatusNoContent)
}

func (f *fakeS3) listUploads(w http.ResponseWriter, query url.Values) {
	prefix := query.Get("prefix")
	var b strings.Builder
	b.WriteString(`<ListMultipartUploadsResult><IsTruncated>false</IsTruncated>`)
	for id, upload := range f.uploads {
		if prefix != "" && !strings.HasPrefix(upload.key, prefix) {
			continue
		}
		b.WriteString(`<Upload><Key>` + upload.key + `</Key><UploadId>` + id +
			`</UploadId><Initiated>2026-05-01T12:00:00.000Z</Initiated></Upload>`)
	}
	b.WriteString(`</ListMultipartUploadsResult>`)
	w.Header().Set("Content-Type", "application/xml")
	_, _ = io.WriteString(w, b.String())
}

// listObjectsV2 answers a ListObjectsV2 request over the fake bucket with
// deterministic XML, including pagination and the two malformed-listing cases
// the cleanup safety rules depend on.
func (f *fakeS3) listObjects(w http.ResponseWriter, r *http.Request, query url.Values) {
	if f.listFail > 0 {
		f.listFail--
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	prefix := query.Get("prefix")
	limit := f.listPageSize
	if raw := query.Get("max-keys"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 && (limit == 0 || n < limit) {
			limit = n
		}
	}
	var keys []string
	for key := range f.objects {
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	start := query.Get("continuation-token")
	if start != "" {
		cut := len(keys)
		for i, key := range keys {
			if key > start {
				cut = i
				break
			}
		}
		keys = keys[cut:]
	}
	truncated := false
	next := ""
	if limit > 0 && len(keys) > limit {
		keys = keys[:limit]
		truncated = true
		next = keys[len(keys)-1]
	}
	var b strings.Builder
	b.WriteString(`<ListBucketResult><Name>` + f.bucket + `</Name><IsTruncated>` + strconv.FormatBool(truncated) + `</IsTruncated>`)
	if truncated && !f.listDropToken {
		b.WriteString(`<NextContinuationToken>` + next + `</NextContinuationToken>`)
	}
	for _, key := range keys {
		obj := f.objects[key]
		b.WriteString(`<Contents><Key>` + key + `</Key><LastModified>` + obj.modified.UTC().Format(time.RFC3339) +
			`</LastModified><ETag>&quot;` + obj.etag + `&quot;</ETag><Size>` + strconv.Itoa(len(obj.body)) + `</Size></Contents>`)
	}
	b.WriteString(`</ListBucketResult>`)
	w.Header().Set("Content-Type", "application/xml")
	_, _ = io.WriteString(w, b.String())
}
