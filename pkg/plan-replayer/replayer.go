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
	"sync"
	"time"
)

type PlanReplayerConfig struct {
	Host                 string
	StatusPort           int
	WorkloadName         string
	PlanReplayerDir      string
	PlanReplayerFileName string
}

type PlanReplayerRunner struct {
	sync.Mutex
	prepared   bool
	finished   bool
	dumpCount  int
	archiveErr error
	finishErr  error
	Config     PlanReplayerConfig
	zf         *os.File
	zw         struct {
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

	fileName := fmt.Sprintf("%s.zip", r.Config.PlanReplayerFileName)
	zf, err := os.Create(filepath.Join(r.Config.PlanReplayerDir, fileName))
	if err != nil {
		return err
	}
	r.zf = zf
	// Create zip writer
	r.zw.writer = zip.NewWriter(zf)
	r.prepared = true
	return nil
}

func (r *PlanReplayerRunner) Finish() error {
	r.Lock()
	defer r.Unlock()
	if r.finished {
		return r.finishErr
	}
	if !r.prepared {
		return errors.New("plan replayer archive has not been prepared")
	}
	r.finished = true
	r.finishErr = errors.Join(r.archiveErr, r.zw.writer.Close(), r.zf.Close())
	if r.dumpCount == 0 {
		r.finishErr = errors.Join(r.finishErr, errors.New("plan replayer archive contains no dumps"))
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
	defer r.Unlock()
	if !r.prepared || r.finished {
		return errors.New("plan replayer archive is not open")
	}
	if r.archiveErr != nil {
		return r.archiveErr
	}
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
		downloadURL = &url.URL{
			Scheme: "http",
			Host:   net.JoinHostPort(r.Config.Host, strconv.Itoa(r.Config.StatusPort)),
			Path:   "/plan_replayer/dump/" + token,
		}
	} else if (downloadURL.Scheme != "http" && downloadURL.Scheme != "https") || downloadURL.Host == "" {
		return errors.New("invalid plan replayer download URL")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, downloadURL.String(), nil)
	if err != nil {
		return fmt.Errorf("create plan replayer download request for %s failed", queryName)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		// Avoid logging a presigned URL, which can contain credentials.
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			err = urlErr.Err
		}
		return fmt.Errorf("get plan replayer for query %s failed: %w", queryName, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("get plan replayer for query %s failed: HTTP status %d", queryName, resp.StatusCode)
	}
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("get plan replayer for query %s failed: %w", queryName, err)
	}
	if err := validateDump(b); err != nil {
		return fmt.Errorf("get plan replayer for query %s failed: %w", queryName, err)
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
		var item, value string
		if err := rows.Scan(&item, &value); err != nil {
			return "", err
		}
		if item == "File token" || item == "Download URL" {
			token = value
		}
	}
	if err := rows.Err(); err != nil {
		return "", err
	}
	if token == "" {
		return "", errors.New("PLAN REPLAYER DUMP returned no token")
	}
	return token, nil
}

func validateDump(data []byte) error {
	dump, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return err
	}
	if len(dump.File) == 0 {
		return errors.New("downloaded plan replayer ZIP contains no members")
	}
	for _, file := range dump.File {
		reader, err := file.Open()
		if err != nil {
			return err
		}
		_, err = io.Copy(io.Discard, reader)
		if err := errors.Join(err, reader.Close()); err != nil {
			return err
		}
	}
	return nil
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
