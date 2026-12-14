package transport

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"sharedir/internal/folder"
)

type testState struct{ f *folder.Folder }

func (s testState) Hello() Hello {
	return Hello{Protocol: 2, StoreEpoch: "store", PeerSetEpoch: "peers", Features: []string{"files", "gzip"}}
}
func (s testState) Index(ctx context.Context, epoch string, since uint64, wait time.Duration, name string) (IndexResponse, error) {
	if name == "" {
		s.f.Wait(since, wait)
	}
	files, seq := s.f.Snapshot()
	if name != "" {
		files = nil
		if fi, _, ok := s.f.Lookup(name); ok {
			files = append(files, fi)
		}
	}
	return IndexResponse{Protocol: 2, StoreEpoch: "store", Cursor: seq, Reset: epoch != "store", Files: files}, nil
}

type emptyIndexState struct{}

func (emptyIndexState) Hello() Hello {
	return Hello{Protocol: ProtocolVersion, StoreEpoch: "store", PeerSetEpoch: "peers"}
}

func (emptyIndexState) Index(_ context.Context, epoch string, _ uint64, _ time.Duration, name string) (IndexResponse, error) {
	return IndexResponse{
		Protocol:   ProtocolVersion,
		StoreEpoch: "store",
		Reset:      name == "" && epoch != "store",
	}, nil
}

func v2Request(method, target string, body io.Reader) *http.Request {
	r := httptest.NewRequest(method, target, body)
	r.Header.Set(ProtocolHeader, "2")
	return r
}
func readyHandler(s *Server) http.Handler {
	h := s.Handler()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.sessions.Store(connectionKey(r), struct{}{})
		h.ServeHTTP(w, r)
	})
}
func v2Get(target string) (*http.Response, error) {
	r, _ := http.NewRequest("GET", target, nil)
	r.Header.Set(ProtocolHeader, "2")
	return http.DefaultClient.Do(r)
}
func testV2HelloRequired(t *testing.T, f *folder.Folder) {
	s := &Server{Folder: f, State: testState{f}}
	h := s.Handler()
	for _, tc := range []struct {
		version string
		want    int
	}{{"", 426}, {"1", 426}, {"2", 428}} {
		r := httptest.NewRequest("GET", "/index", nil)
		r.Header.Set(ProtocolHeader, tc.version)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		requireEqualf(t, w.Code, tc.want, "version %q: %d", tc.version, w.Code)
	}
	r := v2Request("POST", "/hello", strings.NewReader(`{"protocol":2,"storeEpoch":"client","peerSetEpoch":"peers","features":[]}`))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	requireEqual(t, w.Code, 200, w.Code)
	r = v2Request("GET", "/index?name=a&since=999", nil)
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"cursor":`) || strings.Contains(w.Body.String(), `"seq":`) {
		t.Fatal(w.Code, w.Body.String())
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func respondStatus(code int, body string) *http.Response {
	return &http.Response{
		StatusCode: code,
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

// Вытеснение hello-сессии на сервере (428) — не несовместимость протокола:
// клиент повторяет hello и исходный запрос один раз.
func TestHelloRetriesAfterSessionEviction(t *testing.T) {
	hellos, requests := 0, 0
	base := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == ProtocolHelloPath {
			hellos++
			return respondStatus(200, `{"protocol":2,"storeEpoch":"store"}`), nil
		}
		requests++
		if requests == 1 {
			return respondStatus(http.StatusPreconditionRequired, "hello required"), nil
		}
		return respondStatus(200, `{}`), nil
	})
	req, err := http.NewRequest("GET", "https://peer/index", nil)
	requireNoError(t, err)
	resp, err := (&helloTransport{base: base}).RoundTrip(req)
	requireNoError(t, err)
	defer resp.Body.Close()
	requireEqualf(t, resp.StatusCode, 200, "status=%d", resp.StatusCode)
	requireEqualf(t, hellos, 2, "hellos=%d", hellos)
	requireEqualf(t, requests, 2, "requests=%d", requests)
}

// Повтор 428 после повторного hello возвращается вызывающему коду как есть.
func TestHelloRetryGivesUpAfterOneRetry(t *testing.T) {
	hellos := 0
	base := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == ProtocolHelloPath {
			hellos++
			return respondStatus(200, `{"protocol":2}`), nil
		}
		return respondStatus(http.StatusPreconditionRequired, "hello required"), nil
	})
	req, err := http.NewRequest("GET", "https://peer/index", nil)
	requireNoError(t, err)
	resp, err := (&helloTransport{base: base}).RoundTrip(req)
	requireNoError(t, err)
	defer resp.Body.Close()
	requireEqualf(t, resp.StatusCode, http.StatusPreconditionRequired, "status=%d", resp.StatusCode)
	requireEqualf(t, hellos, 2, "hellos=%d", hellos)
}

// Повтор воспроизводит тело исходного POST-запроса через GetBody.
func TestHelloRetryReplaysRequestBody(t *testing.T) {
	payload := `{"protocol":2,"items":[]}`
	var bodies []string
	base := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == ProtocolHelloPath {
			return respondStatus(200, `{"protocol":2}`), nil
		}
		b, _ := io.ReadAll(r.Body)
		bodies = append(bodies, string(b))
		if len(bodies) == 1 {
			return respondStatus(http.StatusPreconditionRequired, "hello required"), nil
		}
		return respondStatus(200, ``), nil
	})
	req, err := http.NewRequest("POST", "https://peer/files", strings.NewReader(payload))
	requireNoError(t, err)
	resp, err := (&helloTransport{base: base}).RoundTrip(req)
	requireNoError(t, err)
	resp.Body.Close()
	if len(bodies) != 2 || bodies[0] != payload || bodies[1] != payload {
		t.Fatalf("replayed bodies = %q", bodies)
	}
}

// Folder == nil (папка ещё не открыта): все хендлеры отказывают 503, а не паникуют.
func TestServerNilFolderHandlersRefuse(t *testing.T) {
	f, _ := fileFixture(t)
	s := &Server{State: testState{f}} // Folder намеренно nil
	h := readyHandler(s)
	for _, tc := range []struct{ method, target, body string }{
		{"GET", "/index", ""},
		{"GET", "/file?name=a&hash=b", ""},
		{"POST", "/files", `{"protocol":2,"items":[]}`},
		{"POST", "/delta", "{}"},
	} {
		t.Run(tc.method+" "+tc.target, func(t *testing.T) {
			var body io.Reader
			if tc.body != "" {
				body = strings.NewReader(tc.body)
			}
			r := v2Request(tc.method, tc.target, body)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			requireEqualf(t, w.Code, 503, "%s: %d %s", tc.target, w.Code, w.Body.String())
		})
	}
}

func TestV2GzipSingleFile(t *testing.T) {
	f, _ := fileFixture(t)
	plain := strings.Repeat("compressible text\n", 4096)
	writeTestFile(t, filepath.Join(f.Root, "a"), []byte(plain), 0600)
	mustScan(t, f)
	files, _ := f.Snapshot()
	srv := httptest.NewTLSServer((&Server{Folder: f, State: testState{f}}).Handler())
	defer srv.Close()
	hc := srv.Client()
	base := hc.Transport
	var encoding string
	hc.Transport = &helloTransport{base: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		u := *r.URL
		u.Host = strings.TrimPrefix(srv.URL, "https://")
		r = r.Clone(r.Context())
		r.URL = &u
		resp, err := base.RoundTrip(r)
		if err == nil && r.URL.Path == "/file" {
			encoding = resp.Header.Get("Content-Encoding")
		}
		return resp, err
	})}
	c := &Client{http: hc}
	var out bytes.Buffer
	requireNoError(t, c.Fetcher(RelayHost)(context.Background(), files[0], &out))
	if encoding != "gzip" || out.String() != plain {
		t.Fatalf("encoding %q decoded length %d", encoding, out.Len())
	}
}
func testNamedIndexRefresh(t *testing.T, f *folder.Folder, fi folder.FileInfo) {
	srv := httptest.NewTLSServer((&Server{Folder: f, State: testState{f}}).Handler())
	defer srv.Close()
	hc := srv.Client()
	hc.Transport = &helloTransport{base: hc.Transport}
	c := &Client{http: hc}
	out, err := c.IndexSince(context.Background(), strings.TrimPrefix(srv.URL, "https://"), "store", 999, "a")
	requireNoError(t, err)
	if out.Reset || out.StoreEpoch != "store" || len(out.Files) != 1 || out.Files[0].Hash != fi.Hash || out.Cursor == 999 {
		t.Fatalf("%+v", out)
	}
}

func TestIndexServerClientResetEvidence(t *testing.T) {
	f, fi := fileFixture(t)
	emptyServer := &Server{Folder: f, State: emptyIndexState{}}
	addressCases := []struct {
		epoch, name string
		reset       bool
	}{
		{"old", "", true},
		{"store", "", false},
		{"old", "missing", false},
	}

	// Verify Server.index writes [] in full, unchanged, and named responses.
	for _, tc := range addressCases {
		target := "/index?epoch=" + tc.epoch + "&since=0"
		if tc.name != "" {
			target += "&name=" + tc.name
		}
		w := httptest.NewRecorder()
		readyHandler(emptyServer).ServeHTTP(w, v2Request("GET", target, nil))
		if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"files":[]`) {
			t.Fatalf("wire response for %q: %d %s", target, w.Code, w.Body.String())
		}
	}

	emptyHTTP := httptest.NewTLSServer(emptyServer.Handler())
	defer emptyHTTP.Close()
	emptyClientHTTP := emptyHTTP.Client()
	emptyClientHTTP.Transport = &helloTransport{base: emptyClientHTTP.Transport}
	emptyClient := &Client{http: emptyClientHTTP}
	addr := strings.TrimPrefix(emptyHTTP.URL, "https://")
	for _, tc := range addressCases {
		out, err := emptyClient.IndexSince(context.Background(), addr, tc.epoch, 0, tc.name)
		requireNoError(t, err)
		if out.Protocol != ProtocolVersion || out.StoreEpoch != "store" || out.Cursor != 0 || out.Reset != tc.reset || out.Files == nil || len(out.Files) != 0 {
			t.Fatalf("response for epoch %q name %q: %+v", tc.epoch, tc.name, out)
		}
	}

	populatedServer := &Server{Folder: f, State: testState{f}, PollTimeout: time.Millisecond}
	populatedHTTP := httptest.NewTLSServer(populatedServer.Handler())
	defer populatedHTTP.Close()
	populatedHTTPClient := populatedHTTP.Client()
	populatedHTTPClient.Transport = &helloTransport{base: populatedHTTPClient.Transport}
	populatedClient := &Client{http: populatedHTTPClient}
	out, err := populatedClient.IndexSince(context.Background(), strings.TrimPrefix(populatedHTTP.URL, "https://"), "", 0, "")
	requireNoError(t, err)
	if out.Protocol != ProtocolVersion || !out.Reset || out.StoreEpoch == "" || out.Files == nil || len(out.Files) != 1 || out.Files[0].Hash != fi.Hash {
		t.Fatalf("nonempty reset response: %+v", out)
	}
}
