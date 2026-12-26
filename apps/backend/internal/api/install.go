package api

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/asadawan01/frondro/apps/backend/internal/enrollment"
	"github.com/asadawan01/frondro/apps/backend/internal/install"
	"github.com/asadawan01/frondro/internal/installfiles"
	"github.com/asadawan01/frondro/packages/logging"
)

// install.go serves what a new host downloads from the enrollment listener (spec L2-M5-I09 §6.2): the install
// script, the agent image and the agent unit. None of them is secret, so none of them wants a token. The files
// are read again for each request, because hostctl replaces them while the backend runs (D7).
//
//	/install                       200 the script, or 200 a script that says why there is none: curl -f drops the
//	                               body of an error, and the admin would see only its number (D8)
//	/install/agent-image.tar       200 the image / 503 busy, Retry-After 15 / 503 install_files_missing
//	/install/docker-compose.yml    200 the unit / 503 install_files_missing

const (
	installPath      = "/install"
	installImagePath = "/install/agent-image.tar"
	installUnitPath  = "/install/docker-compose.yml"
)

// The limits of the image, the one large answer of the listener (D17).
const (
	maxImageDownloads = 8                // of the listener's 64 connections, so enrolling always finds room
	imageStall        = 30 * time.Second // a reader that takes nothing for this long is gone
	imageTotal        = 15 * time.Minute // the script gives curl the same time: 22 MB at about 200 kbit/s
	imageBusyRetry    = 15               // seconds; curl --retry waits for them
	imageChunk        = 32 << 10
)

// installFiles serves the three paths. dir is hostctl's install directory; empty means that there are no files.
type installFiles struct {
	log          *slog.Logger
	dir          string
	central      *enrollment.Central
	places       chan struct{} // one for each image download that may run now
	stall, total time.Duration
}

func newInstallFiles(log *slog.Logger, d EnrollDeps) *installFiles {
	return &installFiles{log: log, dir: d.InstallDir, central: d.Enrollment, places: make(chan struct{}, maxImageDownloads),
		stall: imageStall, total: imageTotal}
}

func (f *installFiles) routes() []enrollRoute {
	return []enrollRoute{
		{http.MethodGet, installPath, f.script},
		{http.MethodGet, installImagePath, f.image},
		{http.MethodGet, installUnitPath, f.unit},
	}
}

// load is the present set.
func (f *installFiles) load() (installfiles.Set, error) {
	if f.dir == "" {
		return installfiles.Set{}, errors.New("no install directory is set")
	}
	return installfiles.Load(f.dir)
}

// open is one file of a set. It must be complete: the size is checked here, the checksum by the script.
func (f *installFiles) open(name string, bytes int64) (*os.File, error) {
	file, err := os.Open(filepath.Join(f.dir, name)) //nolint:gosec // G304: the name is made of the manifest's checked hex digits
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err == nil && (!info.Mode().IsRegular() || info.Size() != bytes) {
		err = fmt.Errorf("%s is not a file of %d bytes", name, bytes)
	}
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	return file, nil
}

// unusable says once for each request why there is nothing to install. The cause names no part of the request.
func (f *installFiles) unusable(r *http.Request, err error) {
	f.log.LogAttrs(r.Context(), slog.LevelDebug, "no usable install files", logging.RequestID(RequestIDFromContext(r.Context())),
		slog.String("error", err.Error()))
}

func (f *installFiles) missing(w *enrollResponse, r *http.Request, err error) {
	f.unusable(r, err)
	writeError(w, http.StatusServiceUnavailable, codeInstallFilesMissing)
}

func (f *installFiles) script(w *enrollResponse, r *http.Request) {
	text, err := f.scriptText()
	if err != nil {
		f.unusable(r, err)
		text = install.NotReady()
	}
	w.Header().Set("Content-Type", "text/x-shellscript; charset=utf-8")
	_, _ = w.Write(text)
}

// scriptText is the script for the present set. Both files must be there, or the script would only fail later.
func (f *installFiles) scriptText() ([]byte, error) {
	set, err := f.load()
	if err != nil {
		return nil, err
	}
	for name, bytes := range map[string]int64{set.ImageName(): set.Image.Bytes, set.UnitName(): set.Unit.Bytes} {
		file, err := f.open(name, bytes)
		if err != nil {
			return nil, err
		}
		_ = file.Close()
	}
	return install.Script(install.Values{BaseURL: f.central.URL, Pin: f.central.Pin, AgentVersion: set.AgentVersion,
		ImageSHA256: set.Image.SHA256, UnitSHA256: set.Unit.SHA256})
}

func (f *installFiles) unit(w *enrollResponse, r *http.Request) {
	set, err := f.load()
	if err != nil {
		f.missing(w, r, err)
		return
	}
	file, err := f.open(set.UnitName(), set.Unit.Bytes)
	if err != nil {
		f.missing(w, r, err)
		return
	}
	defer func() { _ = file.Close() }()
	w.Header().Set("Content-Type", "application/yaml")
	w.Header().Set("Content-Length", strconv.FormatInt(set.Unit.Bytes, 10))
	_, _ = io.CopyN(w, file, set.Unit.Bytes) // the server's WriteTimeout bounds it
}

func (f *installFiles) image(w *enrollResponse, r *http.Request) {
	select {
	case f.places <- struct{}{}:
		defer func() { <-f.places }()
	default:
		w.Header().Set("Retry-After", strconv.Itoa(imageBusyRetry))
		writeError(w, http.StatusServiceUnavailable, codeBusy)
		return
	}
	set, err := f.load()
	if err != nil {
		f.missing(w, r, err)
		return
	}
	file, err := f.open(set.ImageName(), set.Image.Bytes)
	if err != nil {
		f.missing(w, r, err)
		return
	}
	defer func() { _ = file.Close() }()
	w.Header().Set("Content-Type", "application/x-tar")
	w.Header().Set("Content-Length", strconv.FormatInt(set.Image.Bytes, 10))
	f.copyImage(w, io.LimitReader(file, set.Image.Bytes))
}

// copyImage sends src within the two time limits, which replace the server's WriteTimeout. An error ends it early:
// the server then closes the connection, and the client has fewer bytes than Content-Length promised.
//
// It does not watch the request's context: a client that left fails the next write, and one that stopped meets
// the deadline. So nothing but these limits can end a download, however net/http treats the context of a request
// that outlives the server's ReadTimeout.
func (f *installFiles) copyImage(w http.ResponseWriter, src io.Reader) {
	rc := http.NewResponseController(w)
	end := time.Now().Add(f.total)
	buf := make([]byte, imageChunk)
	for {
		n, readErr := src.Read(buf)
		if n > 0 {
			deadline := time.Now().Add(f.stall)
			if deadline.After(end) {
				deadline = end
			}
			if err := rc.SetWriteDeadline(deadline); err != nil {
				return
			}
			if _, err := w.Write(buf[:n]); err != nil {
				return
			}
		}
		if readErr != nil {
			return
		}
	}
}
