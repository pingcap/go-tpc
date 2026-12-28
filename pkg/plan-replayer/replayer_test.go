package plan_replayer

import (
	"archive/zip"
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPlanReplayerDump(t *testing.T) {
	const token = "replayer_single_test.zip"
	const localPath = "/plan_replayer/dump/" + token
	const downloadPath = "/download?signature=test"
	legacyColumns := []string{"File_token"}
	newColumns := []string{"Item", "Value"}
	legacyRows := [][]driver.Value{{token}}
	newRows := [][]driver.Value{{"File token", token}}
	validZIP := makeDumpZIP(t, false)
	emptyZIP := makeDumpZIP(t, true)
	corruptZIP := bytes.Replace(validZIP, []byte("TiDB dump contents"), []byte("bad! dump contents"), 1)

	tests := []struct {
		name         string
		columns      []string
		rows         [][]driver.Value
		queryErr     error
		rowsErr      error
		presignedURL bool
		status       int
		body         []byte
		wantPath     string
		wantErr      string
	}{
		{name: "legacy_file_token", columns: legacyColumns, rows: legacyRows, wantPath: localPath},
		{name: "item_value_file_token", columns: newColumns, rows: newRows, wantPath: localPath},
		{name: "item_value_with_null_guidance", columns: newColumns, rows: [][]driver.Value{{"Note", nil}, {nil, nil}, {"File token", token}, {"Unknown", nil}}, wantPath: localPath},
		{name: "item_value_download_url", columns: newColumns, presignedURL: true, wantPath: downloadPath},
		{name: "query_error", queryErr: errors.New("query failed"), wantErr: "query failed"},
		{name: "unexpected_columns", columns: []string{"Unknown", "Value"}, rows: newRows, wantErr: "unexpected PLAN REPLAYER DUMP columns"},
		{name: "no_rows", columns: legacyColumns, wantErr: "returned no token"},
		{name: "empty_token", columns: newColumns, rows: [][]driver.Value{{"File token", ""}}, wantErr: "returned no token"},
		{name: "blank_token", columns: newColumns, rows: [][]driver.Value{{"File token", "  "}}, wantErr: "returned no token"},
		{name: "null_token", columns: newColumns, rows: [][]driver.Value{{"File token", nil}}, wantErr: "returned no token"},
		{name: "null_download_url", columns: newColumns, rows: [][]driver.Value{{"Download URL", nil}}, wantErr: "returned no token"},
		{name: "only_guidance", columns: newColumns, rows: [][]driver.Value{{"Note", "rerun the dump"}}, wantErr: "returned no token"},
		{name: "rows_error", columns: newColumns, rows: newRows, rowsErr: errors.New("read rows failed"), wantErr: "read rows failed"},
		{name: "http_error", columns: newColumns, rows: newRows, status: http.StatusNotFound, wantPath: localPath, wantErr: "HTTP status 404"},
		{name: "non_zip_response", columns: legacyColumns, rows: legacyRows, body: []byte("server error"), wantPath: localPath, wantErr: "not a valid zip file"},
		{name: "empty_zip_response", columns: newColumns, rows: newRows, body: emptyZIP, wantPath: localPath, wantErr: "ZIP contains no members"},
		{name: "corrupt_zip_response", columns: newColumns, rows: newRows, body: corruptZIP, wantPath: localPath, wantErr: "checksum error"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				if r.URL.RequestURI() != tc.wantPath {
					t.Errorf("unexpected download URL: %v", r.URL.RequestURI())
					http.NotFound(w, r)
					return
				}
				if tc.status != 0 {
					w.WriteHeader(tc.status)
				}
				body := tc.body
				if body == nil {
					body = validZIP
				}
				_, _ = w.Write(body)
			}))
			defer server.Close()

			rows := tc.rows
			if tc.presignedURL {
				url := server.URL + downloadPath
				rows = [][]driver.Value{
					{"Download URL", url},
					{"Expires in", "1h0m0s"},
					{"Browser", "Open the Download URL directly before it expires"},
					{"curl", "curl -L '" + url + "' -o plan_replayer.zip"},
					{"Note", "If the URL expires, rerun PLAN REPLAYER DUMP to get a new one"},
				}
			}
			runner, filename := newDumpRunner(t, server)
			conn := newDumpConn(t, &dumpDriver{columns: tc.columns, rows: rows, queryErr: tc.queryErr, rowsErr: tc.rowsErr})
			err := runner.Dump(context.Background(), conn, "plan replayer dump explain select 1", "q1")
			if tc.wantPath == "" {
				require.Zero(t, requests.Load())
			} else {
				require.EqualValues(t, 1, requests.Load())
			}
			require.NoFileExists(t, filename)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.ErrorContains(t, runner.Finish(), "contains no dumps")
				require.ErrorContains(t, runner.Finish(), "contains no dumps")
				require.NoFileExists(t, filename)
				require.NoFileExists(t, runner.zf.Name())
				return
			}

			require.NoError(t, err)
			require.NoError(t, runner.Finish())
			require.NoError(t, runner.Finish())
			require.NoFileExists(t, runner.zf.Name())
			checkDumpZIP(t, filename, validZIP)
		})
	}
}

func TestPlanReplayerErrorLog(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", "/bad%zz?signature=TEST")
		w.WriteHeader(http.StatusFound)
	}))
	defer server.Close()
	runner, _ := newDumpRunner(t, server)
	conn := newDumpConn(t, &dumpDriver{queryErr: errors.New("diagnostic failed")})
	output, err := os.CreateTemp(t.TempDir(), "stdout")
	require.NoError(t, err)
	defer output.Close()

	stdout := os.Stdout
	os.Stdout = output
	defer func() { os.Stdout = stdout }()
	runner.DumpAndLogError(context.Background(), conn, "plan replayer dump explain select 1", "q1")
	fmt.Println("Finished")
	conn = newDumpConn(t, &dumpDriver{columns: []string{"Item", "Value"}, rows: [][]driver.Value{{"Download URL", server.URL + "/dump?signature=TEST"}}})
	runner.DumpAndLogError(context.Background(), conn, "plan replayer dump explain select 1", "q1")
	fmt.Println("[2026-12-21 10:00:00] execute run failed, err query timeout")
	os.Stdout = stdout

	_, err = output.Seek(0, io.SeekStart)
	require.NoError(t, err)
	contents, err := io.ReadAll(output)
	require.NoError(t, err)
	const diagnosticLine = "dump query q1 plan replayer failed execute query plan replayer dump explain select 1 failed diagnostic failed\n"
	const downloadLine = "dump query q1 plan replayer failed get plan replayer for query q1 failed: plan replayer HTTP request failed\n"
	require.Equal(t, diagnosticLine+"Finished\n"+downloadLine+"[2026-12-21 10:00:00] execute run failed, err query timeout\n", string(contents))
}

func TestPlanReplayerPartialArchive(t *testing.T) {
	payload := makeDumpZIP(t, false)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/plan_replayer/dump/valid.zip" {
			_, _ = w.Write(payload)
			return
		}
		http.Error(w, "dump unavailable", http.StatusInternalServerError)
	}))
	defer server.Close()
	runner, filename := newDumpRunner(t, server)
	columns := []string{"Item", "Value"}
	query := "plan replayer dump explain select 1"
	failed := newDumpConn(t, &dumpDriver{columns: columns, rows: [][]driver.Value{{"File token", "missing.zip"}}})
	require.ErrorContains(t, runner.Dump(context.Background(), failed, query, "q0"), "HTTP status 500")
	valid := newDumpConn(t, &dumpDriver{columns: columns, rows: [][]driver.Value{{"File token", "valid.zip"}}})
	require.NoError(t, runner.Dump(context.Background(), valid, query, "q1"))
	require.NoError(t, runner.Finish())
	checkDumpZIP(t, filename, payload)
}

func TestPlanReplayerFinishWriteError(t *testing.T) {
	payload := makeDumpZIP(t, false)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(payload)
	}))
	defer server.Close()
	runner, filename := newDumpRunner(t, server)
	conn := newDumpConn(t, &dumpDriver{columns: []string{"File_token"}, rows: [][]driver.Value{{"valid.zip"}}})
	require.NoError(t, runner.Dump(context.Background(), conn, "plan replayer dump explain select 1", "q1"))
	require.NoError(t, runner.zf.Close())
	require.Error(t, runner.Finish())
	require.Error(t, runner.Finish())
	require.NoFileExists(t, filename)
	require.NoFileExists(t, runner.zf.Name())
}

func TestPlanReplayerIPv6(t *testing.T) {
	listener, err := net.Listen("tcp6", "[::1]:0")
	if err != nil {
		t.Skipf("IPv6 loopback unavailable: %v", err)
	}
	payload := makeDumpZIP(t, false)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/plan_replayer/dump/valid.zip" {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write(payload)
	}))
	require.NoError(t, server.Listener.Close())
	server.Listener = listener
	server.Start()
	defer server.Close()
	runner, filename := newDumpRunner(t, server)
	runner.Config.Host = "[::1]"
	conn := newDumpConn(t, &dumpDriver{columns: []string{"File_token"}, rows: [][]driver.Value{{"valid.zip"}}})
	require.NoError(t, runner.Dump(context.Background(), conn, "plan replayer dump explain select 1", "q1"))
	require.NoError(t, runner.Finish())
	checkDumpZIP(t, filename, payload)
}

func TestPlanReplayerRedirect(t *testing.T) {
	const signature = "signature=TEST"
	t.Run("malformed_location", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Location", "/bad%zz?"+signature)
			w.WriteHeader(http.StatusFound)
		}))
		defer server.Close()
		runner, filename := newDumpRunner(t, server)
		conn := newDumpConn(t, &dumpDriver{columns: []string{"Item", "Value"}, rows: [][]driver.Value{{"Download URL", server.URL + "/dump?" + signature}}})
		err := runner.Dump(context.Background(), conn, "plan replayer dump explain select 1", "q1")
		require.ErrorContains(t, err, "HTTP request failed")
		require.NotContains(t, err.Error(), signature)
		require.NotContains(t, err.Error(), server.URL)
		require.NotContains(t, err.Error(), "/bad%zz")
		require.ErrorContains(t, runner.Finish(), "contains no dumps")
		require.NoFileExists(t, filename)
	})
	t.Run("no_referer", func(t *testing.T) {
		payload := makeDumpZIP(t, false)
		target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if referer := r.Referer(); referer != "" {
				t.Errorf("redirect sent Referer: %q", referer)
			}
			_, _ = w.Write(payload)
		}))
		defer target.Close()
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, target.URL+"/download", http.StatusFound)
		}))
		defer server.Close()
		runner, filename := newDumpRunner(t, server)
		conn := newDumpConn(t, &dumpDriver{columns: []string{"Item", "Value"}, rows: [][]driver.Value{{"Download URL", server.URL + "/dump?" + signature}}})
		require.NoError(t, runner.Dump(context.Background(), conn, "plan replayer dump explain select 1", "q1"))
		require.NoError(t, runner.Finish())
		checkDumpZIP(t, filename, payload)
	})
}

func TestPlanReplayerDownloadTimeout(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	defer server.Close()
	endpoint, err := url.Parse(server.URL + "/dump?signature=TEST")
	require.NoError(t, err)
	// A background context has no deadline. The download must impose its own.
	_, err = downloadDump(context.Background(), endpoint, 100*time.Millisecond, maxDumpBytes, maxExpandedBytes)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NotContains(t, err.Error(), "signature")
}

func TestPlanReplayerConcurrentDump(t *testing.T) {
	payload := makeDumpZIP(t, false)
	started := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/plan_replayer/dump/slow.zip" {
			w.WriteHeader(http.StatusOK)
			w.(http.Flusher).Flush()
			close(started)
			<-r.Context().Done()
			return
		}
		_, _ = w.Write(payload)
	}))
	defer server.Close()
	runner, filename := newDumpRunner(t, server)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	columns := []string{"File_token"}
	slow := newDumpConn(t, &dumpDriver{columns: columns, rows: [][]driver.Value{{"slow.zip"}}})
	fast := newDumpConn(t, &dumpDriver{columns: columns, rows: [][]driver.Value{{"fast.zip"}}})
	slowResult := make(chan error, 1)
	go func() { slowResult <- runner.Dump(ctx, slow, "plan replayer dump explain select 1", "q0") }()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("slow download did not start")
	}
	fastResult := make(chan error, 1)
	go func() {
		fastResult <- runner.Dump(context.Background(), fast, "plan replayer dump explain select 1", "q1")
	}()
	select {
	case err := <-fastResult:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("slow download blocked another dump")
	}
	require.NoFileExists(t, filename)
	finishResult := make(chan error, 1)
	go func() { finishResult <- runner.Finish() }()
	require.Eventually(t, func() bool {
		runner.Lock()
		defer runner.Unlock()
		return runner.finished
	}, 5*time.Second, 10*time.Millisecond)
	select {
	case <-finishResult:
		t.Fatal("Finish returned before the admitted dump completed")
	default:
	}
	require.ErrorContains(t, runner.Dump(context.Background(), fast, "plan replayer dump explain select 1", "q2"), "archive is not open")
	repeatedFinish := make(chan error, 1)
	go func() { repeatedFinish <- runner.Finish() }()
	cancel()
	select {
	case err := <-slowResult:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("cancelled download did not return")
	}
	for _, result := range []chan error{finishResult, repeatedFinish} {
		select {
		case err := <-result:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("Finish did not return after the download completed")
		}
	}
	require.NoError(t, runner.Finish())
	checkDumpZIP(t, filename, payload)
}

func TestPlanReplayerDownloadConcurrencyLimit(t *testing.T) {
	payload := makeDumpZIP(t, false)
	started := make(chan struct{}, maxConcurrentDumps+2)
	served := make(chan struct{}, maxConcurrentDumps+2)
	release := make(chan struct{})
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.URL.Path == "/plan_replayer/dump/missing.zip" {
			http.NotFound(w, r)
			return
		}
		started <- struct{}{}
		select {
		case <-release:
			_, _ = w.Write(payload)
			served <- struct{}{}
		case <-r.Context().Done():
		}
	}))
	defer server.Close()
	runner, filename := newDumpRunner(t, server)
	require.Equal(t, 4, cap(runner.downloadSlots))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	query := "plan replayer dump explain select 1"
	newConn := func(token string) *sql.Conn {
		return newDumpConn(t, &dumpDriver{columns: []string{"File_token"}, rows: [][]driver.Value{{token}}})
	}
	results := make(chan error, maxConcurrentDumps)
	for i := 0; i < maxConcurrentDumps; i++ {
		conn := newConn("valid.zip")
		go func() { results <- runner.Dump(ctx, conn, query, "q1") }()
	}
	for i := 0; i < maxConcurrentDumps; i++ {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("downloads did not fill the available slots")
		}
	}
	require.Len(t, runner.downloadSlots, maxConcurrentDumps)
	queuedCtx, cancelQueued := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancelQueued()
	require.ErrorIs(t, runner.Dump(queuedCtx, newConn("queued.zip"), query, "q2"), context.DeadlineExceeded)
	require.EqualValues(t, maxConcurrentDumps, requests.Load())

	// Even after the HTTP handlers send their payloads, the slots must remain
	// held while the downloaded bytes wait for the outer ZIP writer.
	func() {
		runner.Lock()
		defer runner.Unlock()
		close(release)
		for i := 0; i < maxConcurrentDumps; i++ {
			select {
			case <-served:
			case <-ctx.Done():
				t.Fatal("download handlers did not finish")
			}
		}
		require.Never(t, func() bool {
			return len(runner.downloadSlots) < maxConcurrentDumps
		}, 100*time.Millisecond, 10*time.Millisecond)
	}()
	for i := 0; i < maxConcurrentDumps; i++ {
		select {
		case err := <-results:
			require.NoError(t, err)
		case <-ctx.Done():
			t.Fatal("downloads did not complete after releasing the writer")
		}
	}
	require.Empty(t, runner.downloadSlots)
	require.ErrorContains(t, runner.Dump(ctx, newConn("missing.zip"), query, "q3"), "HTTP status 404")
	require.Empty(t, runner.downloadSlots)
	require.NoError(t, runner.Dump(ctx, newConn("valid.zip"), query, "q4"))
	require.Empty(t, runner.downloadSlots)
	require.NoError(t, runner.Finish())
	outer, err := zip.OpenReader(filename)
	require.NoError(t, err)
	defer outer.Close()
	require.Len(t, outer.File, maxConcurrentDumps+1)
}

func TestPlanReplayerSameNameRerun(t *testing.T) {
	payload := makeDumpZIP(t, false)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/plan_replayer/dump/valid.zip" {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write(payload)
	}))
	defer server.Close()
	first, filename := newDumpRunner(t, server)
	query := "plan replayer dump explain select 1"
	valid := newDumpConn(t, &dumpDriver{columns: []string{"File_token"}, rows: [][]driver.Value{{"valid.zip"}}})
	require.NoError(t, first.Dump(context.Background(), valid, query, "q1"))
	require.NoError(t, first.Finish())
	checkDumpZIP(t, filename, payload)

	second := &PlanReplayerRunner{Config: first.Config}
	require.NoError(t, second.Prepare())
	t.Cleanup(func() { _ = second.Finish() })
	require.NoFileExists(t, filename)
	failed := newDumpConn(t, &dumpDriver{columns: []string{"File_token"}, rows: [][]driver.Value{{"missing.zip"}}})
	require.ErrorContains(t, second.Dump(context.Background(), failed, query, "q1"), "HTTP status 404")
	require.ErrorContains(t, second.Finish(), "contains no dumps")
	require.NoFileExists(t, filename)
	require.NoFileExists(t, second.zf.Name())
}

func TestPlanReplayerDownloadLimits(t *testing.T) {
	var buf bytes.Buffer
	writer := zip.NewWriter(&buf)
	for _, name := range []string{"first.txt", "second.txt"} {
		file, err := writer.Create(name)
		require.NoError(t, err)
		_, err = io.WriteString(file, strings.Repeat("a", 32))
		require.NoError(t, err)
	}
	require.NoError(t, writer.Close())
	payload := buf.Bytes()
	for _, chunked := range []bool{false, true} {
		t.Run(fmt.Sprintf("chunked_%t", chunked), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if chunked {
					w.(http.Flusher).Flush()
				} else {
					w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
				}
				_, _ = w.Write(payload)
			}))
			defer server.Close()
			endpoint, err := url.Parse(server.URL)
			require.NoError(t, err)
			_, err = downloadDump(context.Background(), endpoint, dumpDownloadTimeout, int64(len(payload)-1), maxExpandedBytes)
			require.ErrorContains(t, err, "download exceeds size limit")
			_, err = downloadDump(context.Background(), endpoint, dumpDownloadTimeout, int64(len(payload)), 63)
			require.ErrorContains(t, err, "ZIP exceeds expanded size limit")
			data, err := downloadDump(context.Background(), endpoint, dumpDownloadTimeout, int64(len(payload)), 64)
			require.NoError(t, err)
			require.Equal(t, payload, data)
		})
	}
	ctx, cancel := context.WithCancel(context.Background())
	reader := contextReader{ctx: ctx, r: strings.NewReader("data")}
	_, err := reader.Read(make([]byte, 1))
	require.NoError(t, err)
	cancel()
	_, err = reader.Read(make([]byte, 1))
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, validateDump(ctx, payload, maxExpandedBytes), context.Canceled)
}

func TestPlanReplayerRenameFailure(t *testing.T) {
	payload := makeDumpZIP(t, false)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(payload)
	}))
	defer server.Close()
	runner, filename := newDumpRunner(t, server)
	conn := newDumpConn(t, &dumpDriver{columns: []string{"File_token"}, rows: [][]driver.Value{{"valid.zip"}}})
	require.NoError(t, runner.Dump(context.Background(), conn, "plan replayer dump explain select 1", "q1"))
	require.NoFileExists(t, filename)
	require.NoError(t, os.Mkdir(filename, 0700))
	require.Error(t, runner.Finish())
	require.DirExists(t, filename)
	require.NoFileExists(t, runner.zf.Name())
}

func newDumpRunner(t *testing.T, server *httptest.Server) (*PlanReplayerRunner, string) {
	t.Helper()
	addr := server.Listener.Addr().(*net.TCPAddr)
	runner := &PlanReplayerRunner{Config: PlanReplayerConfig{
		Host:                 addr.IP.String(),
		StatusPort:           addr.Port,
		PlanReplayerDir:      t.TempDir(),
		PlanReplayerFileName: "replayer",
	}}
	require.NoError(t, runner.Prepare())
	t.Cleanup(func() { _ = runner.Finish() })
	filename := filepath.Join(runner.Config.PlanReplayerDir, "replayer.zip")
	require.NoFileExists(t, filename)
	require.Equal(t, filepath.Dir(filename), filepath.Dir(runner.zf.Name()))
	return runner, filename
}

func makeDumpZIP(t *testing.T, empty bool) []byte {
	t.Helper()
	var buf bytes.Buffer
	writer := zip.NewWriter(&buf)
	if !empty {
		file, err := writer.CreateHeader(&zip.FileHeader{Name: "meta.txt", Method: zip.Store})
		require.NoError(t, err)
		_, err = io.WriteString(file, "TiDB dump contents")
		require.NoError(t, err)
	}
	require.NoError(t, writer.Close())
	return buf.Bytes()
}

func checkDumpZIP(t *testing.T, filename string, want []byte) {
	t.Helper()
	outer, err := zip.OpenReader(filename)
	require.NoError(t, err)
	defer outer.Close()
	require.Len(t, outer.File, 1)
	require.Contains(t, outer.File[0].Name, "q1_")
	require.NotZero(t, outer.File[0].UncompressedSize64)
	member, err := outer.File[0].Open()
	require.NoError(t, err)
	innerBytes, err := io.ReadAll(member)
	require.NoError(t, err)
	require.NoError(t, member.Close())
	require.Equal(t, want, innerBytes)
	inner, err := zip.NewReader(bytes.NewReader(innerBytes), int64(len(innerBytes)))
	require.NoError(t, err)
	require.Len(t, inner.File, 1)
	require.Equal(t, "meta.txt", inner.File[0].Name)
	reader, err := inner.File[0].Open()
	require.NoError(t, err)
	contents, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.NoError(t, reader.Close())
	require.Equal(t, "TiDB dump contents", string(contents))
}

type dumpDriver struct {
	columns  []string
	rows     [][]driver.Value
	queryErr error
	rowsErr  error
}

func (d *dumpDriver) Open(string) (driver.Conn, error)             { return &dumpConn{dumpDriver: d}, nil }
func (d *dumpDriver) Connect(context.Context) (driver.Conn, error) { return d.Open("") }
func (d *dumpDriver) Driver() driver.Driver                        { return d }

func newDumpConn(t *testing.T, d *dumpDriver) *sql.Conn {
	t.Helper()
	db := sql.OpenDB(d)
	t.Cleanup(func() { _ = db.Close() })
	conn, err := db.Conn(context.Background())
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

type dumpConn struct {
	*dumpDriver
}

func (*dumpConn) Prepare(string) (driver.Stmt, error) { return nil, driver.ErrSkip }
func (*dumpConn) Begin() (driver.Tx, error)           { return nil, driver.ErrSkip }
func (*dumpConn) Close() error                        { return nil }
func (c *dumpConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	if query != "plan replayer dump explain select 1" {
		return nil, errors.New("unexpected SQL")
	}
	if c.queryErr != nil {
		return nil, c.queryErr
	}
	return &dumpRows{columns: c.columns, rows: c.rows, err: c.rowsErr}, nil
}

type dumpRows struct {
	columns []string
	rows    [][]driver.Value
	err     error
}

func (r *dumpRows) Columns() []string { return r.columns }
func (*dumpRows) Close() error        { return nil }
func (r *dumpRows) Next(dest []driver.Value) error {
	if len(r.rows) == 0 {
		if r.err != nil {
			return r.err
		}
		return io.EOF
	}
	copy(dest, r.rows[0])
	r.rows = r.rows[1:]
	return nil
}
