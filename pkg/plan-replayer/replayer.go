package plan_replayer

import (
	"archive/zip"
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	dumpDownloadTimeout = 5 * time.Minute
	maxDumpBytes        = 256 << 20
	maxExpandedBytes    = 1 << 30
	maxConcurrentDumps  = 4
)

var dumpHTTPClient = &http.Client{
	CheckRedirect: func(req *http.Request, via []*http.Request) error {
		req.Header.Del("Referer")
		if len(via) >= 10 {
			return errors.New("too many redirects")
		}
		return nil
	},
}

type PlanReplayerConfig struct {
	Host                 string
	StatusPort           int
	WorkloadName         string
	PlanReplayerDir      string
	PlanReplayerFileName string
}

type PlanReplayerRunner struct {
	sync.Mutex
	prepared      bool
	finished      bool
	dumpCount     int
	archiveErr    error
	finishErr     error
	inflight      sync.WaitGroup
	finishDone    chan struct{}
	downloadSlots chan struct{}
	finalPath     string
	Config        PlanReplayerConfig
	zf            *os.File
	zw            struct {
		writer *zip.Writer
	}
}

func (r *PlanReplayerRunner) Prepare() error {
	r.Lock()
	defer r.Unlock()
	if r.prepared {
		return nil
	}
	if r.Config.PlanReplayerDir == "" {
		dir, err := os.Getwd()
		if err != nil {
			return err
		}
		r.Config.PlanReplayerDir = dir
	}
	if r.Config.PlanReplayerFileName == "" {
		r.Config.PlanReplayerFileName = fmt.Sprintf("plan_replayer_%s_%s",
			r.Config.WorkloadName, time.Now().Format("2006-01-02-15:04:05"))
	}

	r.finalPath = filepath.Join(r.Config.PlanReplayerDir, r.Config.PlanReplayerFileName+".zip")
	// A same-name rerun must not expose an archive from an earlier run.
	if err := os.Remove(r.finalPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	zf, err := os.CreateTemp(filepath.Dir(r.finalPath), "."+filepath.Base(r.finalPath)+".tmp-*")
	if err != nil {
		return err
	}
	r.zf = zf
	r.zw.writer = zip.NewWriter(zf)
	r.finishDone = make(chan struct{})
	if r.downloadSlots == nil {
		r.downloadSlots = make(chan struct{}, maxConcurrentDumps)
	}
	r.prepared = true
	return nil
}

func (r *PlanReplayerRunner) Finish() error {
	r.Lock()
	if r.finished {
		r.Unlock()
		<-r.finishDone
		return r.finishErr
	}
	if !r.prepared {
		r.Unlock()
		return errors.New("plan replayer archive has not been prepared")
	}
	// Stop admitting dumps and let the already admitted ones finish without the lock.
	r.finished = true
	r.Unlock()
	r.inflight.Wait()

	r.Lock()
	defer r.Unlock()
	defer close(r.finishDone)
	r.finishErr = errors.Join(r.archiveErr, r.zw.writer.Close(), r.zf.Close())
	if r.dumpCount == 0 {
		r.finishErr = errors.Join(r.finishErr, errors.New("plan replayer archive contains no dumps"))
	}
	if r.finishErr == nil {
		r.finishErr = os.Rename(r.zf.Name(), r.finalPath)
	}
	if r.finishErr != nil {
		r.finishErr = errors.Join(r.finishErr, os.Remove(r.zf.Name()))
	}
	return r.finishErr
}

func (r *PlanReplayerRunner) DumpAndLogError(ctx context.Context, conn *sql.Conn, query, queryName string) {
	if err := r.Dump(ctx, conn, query, queryName); err != nil {
		fmt.Printf("dump query %s plan replayer failed %v\n", queryName, err)
	}
}

func (r *PlanReplayerRunner) Dump(ctx context.Context, conn *sql.Conn, query, queryName string) error {
	r.Lock()
	if !r.prepared || r.finished {
		r.Unlock()
		return errors.New("plan replayer archive is not open")
	}
	if r.archiveErr != nil {
		err := r.archiveErr
		r.Unlock()
		return err
	}
	r.inflight.Add(1)
	r.Unlock()
	defer r.inflight.Done()

	rows, err := conn.QueryContext(ctx, query)
	if err != nil {
		return fmt.Errorf("execute query %s failed %v", query, err)
	}
	defer rows.Close()
	token, err := readDumpToken(rows)
	if err != nil {
		return fmt.Errorf("execute query %s failed: %w", query, err)
	}

	downloadURL, err := url.Parse(token)
	if err != nil {
		return errors.New("invalid plan replayer token")
	}
	if downloadURL.Scheme == "" && downloadURL.Host == "" {
		// TODO: support tls for the status endpoint
		host := r.Config.Host
		if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
			host = host[1 : len(host)-1]
		}
		downloadURL = &url.URL{
			Scheme: "http",
			Host:   net.JoinHostPort(host, strconv.Itoa(r.Config.StatusPort)),
			Path:   "/plan_replayer/dump/" + token,
		}
	} else if (downloadURL.Scheme != "http" && downloadURL.Scheme != "https") || downloadURL.Host == "" {
		return errors.New("invalid plan replayer download URL")
	}
	// Keep the slot until the downloaded bytes have been written to the archive.
	select {
	case r.downloadSlots <- struct{}{}:
		defer func() { <-r.downloadSlots }()
	case <-ctx.Done():
		return ctx.Err()
	}
	b, err := downloadDump(ctx, downloadURL, dumpDownloadTimeout, maxDumpBytes, maxExpandedBytes)
	if err != nil {
		return fmt.Errorf("get plan replayer for query %s failed: %w", queryName, err)
	}

	r.Lock()
	defer r.Unlock()
	if r.archiveErr != nil {
		return r.archiveErr
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := r.writeDataIntoZW(b, queryName); err != nil {
		r.archiveErr = fmt.Errorf("dump plan replayer for %s failed: %w", queryName, err)
		return r.archiveErr
	}
	r.dumpCount++
	return nil
}

func readDumpToken(rows *sql.Rows) (string, error) {
	columns, err := rows.Columns()
	if err != nil {
		return "", err
	}
	if len(columns) != 1 && (len(columns) != 2 || columns[0] != "Item" || columns[1] != "Value") {
		return "", fmt.Errorf("unexpected PLAN REPLAYER DUMP columns: %v", columns)
	}

	var token string
	for rows.Next() {
		if len(columns) == 1 {
			if err := rows.Scan(&token); err != nil {
				return "", err
			}
			continue
		}
		// TiDB #69439 returns a file token or download URL plus optional guidance rows.
		var item, value sql.NullString
		if err := rows.Scan(&item, &value); err != nil {
			return "", err
		}
		if item.Valid && (item.String == "File token" || item.String == "Download URL") {
			if !value.Valid || strings.TrimSpace(value.String) == "" {
				return "", errors.New("PLAN REPLAYER DUMP returned no token")
			}
			token = value.String
		}
	}
	if err := rows.Err(); err != nil {
		return "", err
	}
	if strings.TrimSpace(token) == "" {
		return "", errors.New("PLAN REPLAYER DUMP returned no token")
	}
	return token, nil
}

func downloadDump(ctx context.Context, downloadURL *url.URL, timeout time.Duration, maxBytes, maxExpanded int64) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, downloadURL.String(), nil)
	if err != nil {
		return nil, errors.New("invalid plan replayer download request")
	}
	resp, err := dumpHTTPClient.Do(req)
	if err != nil {
		// Transport and redirect errors can contain presigned URLs, even in nested errors.
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.New("plan replayer HTTP request failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP status %d", resp.StatusCode)
	}
	if resp.ContentLength > maxBytes {
		return nil, errors.New("plan replayer download exceeds size limit")
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.New("read plan replayer HTTP response failed")
	}
	if int64(len(data)) > maxBytes {
		return nil, errors.New("plan replayer download exceeds size limit")
	}
	if err := validateDump(ctx, data, maxExpanded); err != nil {
		return nil, err
	}
	return data, nil
}

type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

func validateDump(ctx context.Context, data []byte, maxExpanded int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	dump, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return err
	}
	if len(dump.File) == 0 {
		return errors.New("downloaded plan replayer ZIP contains no members")
	}
	remaining := maxExpanded
	for _, file := range dump.File {
		if err := ctx.Err(); err != nil {
			return err
		}
		if file.UncompressedSize64 > uint64(remaining) {
			return errors.New("plan replayer ZIP exceeds expanded size limit")
		}
		reader, err := file.Open()
		if err != nil {
			return err
		}
		// Limit actual bytes as well as the advertised size, and still read to EOF for CRC checks.
		n, err := io.Copy(io.Discard, io.LimitReader(contextReader{ctx: ctx, r: reader}, remaining+1))
		if err := errors.Join(err, reader.Close()); err != nil {
			return err
		}
		if n > remaining {
			return errors.New("plan replayer ZIP exceeds expanded size limit")
		}
		remaining -= n
	}
	return ctx.Err()
}

// writeDataIntoZW will dump query stats information by following format in zip
/*
 |-q1_time.zip
 |-q2_time.zip
 |-q3_time.zip
 |-...
*/
func (r *PlanReplayerRunner) writeDataIntoZW(b []byte, queryName string) error {
	k := make([]byte, 16)
	//nolint: gosec
	_, err := rand.Read(k)
	if err != nil {
		return err
	}
	key := base64.URLEncoding.EncodeToString(k)
	wr, err := r.zw.writer.Create(fmt.Sprintf("%v_%v_%v.zip",
		queryName, time.Now().Format("2006-01-02-15:04:05"), key))
	if err != nil {
		return err
	}
	_, err = wr.Write(b)
	if err != nil {
		return err
	}
	return nil
}
