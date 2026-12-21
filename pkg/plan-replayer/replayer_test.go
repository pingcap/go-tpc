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
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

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
		{name: "item_value_download_url", columns: newColumns, presignedURL: true, wantPath: downloadPath},
		{name: "query_error", queryErr: errors.New("query failed"), wantErr: "query failed"},
		{name: "unexpected_columns", columns: []string{"Unknown", "Value"}, rows: newRows, wantErr: "unexpected PLAN REPLAYER DUMP columns"},
		{name: "no_rows", columns: legacyColumns, wantErr: "returned no token"},
		{name: "empty_token", columns: newColumns, rows: [][]driver.Value{{"File token", ""}}, wantErr: "returned no token"},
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
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.ErrorContains(t, runner.Finish(), "contains no dumps")
				require.ErrorContains(t, runner.Finish(), "contains no dumps")
				_, err := os.Stat(filename)
				require.ErrorIs(t, err, os.ErrNotExist)
				return
			}

			require.NoError(t, err)
			require.NoError(t, runner.Finish())
			require.NoError(t, runner.Finish())
			checkDumpZIP(t, filename, validZIP)
		})
	}
}

func TestPlanReplayerErrorLog(t *testing.T) {
	server := httptest.NewServer(http.NotFoundHandler())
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
	os.Stdout = stdout

	_, err = output.Seek(0, io.SeekStart)
	require.NoError(t, err)
	contents, err := io.ReadAll(output)
	require.NoError(t, err)
	require.Equal(t, "dump query q1 plan replayer failed execute query plan replayer dump explain select 1 failed diagnostic failed\nFinished\n", string(contents))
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
	_, err := os.Stat(filename)
	require.ErrorIs(t, err, os.ErrNotExist)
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
	return runner, filepath.Join(runner.Config.PlanReplayerDir, "replayer.zip")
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
