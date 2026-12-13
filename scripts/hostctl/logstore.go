package main

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
)

// The log store's settings and secrets (spec L1-M8-I12 §6.3). init validates the store's .env keys
// with its other inputs, derives the one disk flag compose hands the store (D3; the store image has
// no shell to branch in), mints the Basic Auth password the logstore, archiver and backend services
// bind (D4), and mints the delete key only logstore and backend bind (spec L1-M9-B28 D4). Neither
// secret ever reaches stdout or stderr.

const (
	logstoreMaxDiskEnv       = "LOGSTORE_MAX_DISK"
	logstoreRetentionEnv     = "LOGSTORE_RETENTION"
	logstoreMemoryPercentEnv = "LOGSTORE_MEMORY_PERCENT"
	logstoreMemoryLimitEnv   = "LOGSTORE_MEMORY_LIMIT"
	backfillMaxAgeEnv        = "LOG_ARCHIVE_BACKFILL_MAX_AGE"

	secretsDirName        = "secrets"
	logstorePasswordName  = "logstore_password"
	logstorePasswordRel   = secretsDirName + "/" + logstorePasswordName
	logstoreDeleteKeyName = "logstore_delete_key" //nolint:gosec // G101: a file name, not a credential
	logstoreDeleteKeyRel  = secretsDirName + "/" + logstoreDeleteKeyName

	diskBytesFlag   = "retention.maxDiskSpaceUsageBytes"
	diskPercentFlag = "retention.maxDiskUsagePercent"

	maxRetentionHours = 100 * 8760 // 100y, the store's and the scope's default (D2)
	secretBytes       = 32         // crypto/rand bytes, written as 64 hex characters (D4)
	maxSecretLen      = 1024       // after trailing whitespace is trimmed: the store's and the client's rule
	maxSecretFile     = 64 << 10
)

var (
	diskPercent    = regexp.MustCompile(`^([0-9]{1,3})%$`)
	retentionValue = regexp.MustCompile(`^([0-9]{1,7})([dwy])$`)
	wholeNumber    = regexp.MustCompile(`^[0-9]{1,3}$`)
	retentionHours = map[string]int64{"d": 24, "w": 168, "y": 8760}
)

// logstoreSettings is what init derives from the store's keys: the one disk flag and D18's warning.
type logstoreSettings struct {
	diskFlag, diskValue string
	warning             string // "" unless a shortened retention needs a backfill floor (D18)
}

// logstoreFromEnv validates LOGSTORE_MAX_DISK, _RETENTION, _MEMORY_PERCENT and _MEMORY_LIMIT (unset or
// empty = the .env.example default) and returns every bad value in one joined error naming its key
// and the accepted form. Nothing is clamped (D2, D3).
func logstoreFromEnv(env lookupEnv) (logstoreSettings, error) {
	var s logstoreSettings
	var errs []error
	value := func(key, def string) string {
		if v := env(key); v != "" {
			return v
		}
		return def
	}
	refuse := func(key, v, want string) { errs = append(errs, fmt.Errorf("%s %q: want %s", key, v, want)) }

	disk := value(logstoreMaxDiskEnv, "5GB")
	if m := diskPercent.FindStringSubmatch(disk); m != nil {
		if n, _ := strconv.Atoi(m[1]); n >= 1 && n <= 100 {
			s.diskFlag, s.diskValue = diskPercentFlag, strconv.Itoa(n)
		}
	} else if n, err := parseByteSize(disk); err == nil && n >= 64<<20 && n <= 65536<<30 {
		s.diskFlag, s.diskValue = diskBytesFlag, strconv.FormatInt(n, 10)
	}
	if s.diskFlag == "" {
		refuse(logstoreMaxDiskEnv, disk, "a whole number with B, KB, MB or GB (binary, 1GB = 1024^3 bytes) from 64MB to 65536GB, "+
			"or a whole 1%-100% of the filesystem holding Docker's data")
	}

	retention := value(logstoreRetentionEnv, "100y")
	hours := retentionHoursOf(retention)
	if hours == 0 {
		refuse(logstoreRetentionEnv, retention, "a whole number with d, w or y from 1d to 100y (a bare number, h, M or s is refused)")
	} else if hours < maxRetentionHours {
		age := env(backfillMaxAgeEnv) // the agent validates it; here it only decides the warning
		if d, err := time.ParseDuration(age); err != nil || d <= 0 || d > time.Duration(hours)*time.Hour {
			s.warning = fmt.Sprintf("%s %s drops rows older than %dh; set %s=%dh in .env and every agent.env (runbook §9)",
				logstoreRetentionEnv, retention, hours, backfillMaxAgeEnv, hours)
		}
	}

	percent := value(logstoreMemoryPercentEnv, "10")
	if n, _ := strconv.Atoi(percent); !wholeNumber.MatchString(percent) || n < 1 || n > 100 {
		refuse(logstoreMemoryPercentEnv, percent, "a whole number 1-100")
	}

	if limit := value(logstoreMemoryLimitEnv, "0"); limit != "0" {
		if n, err := parseByteSize(limit); err != nil || n < 256<<20 || n > 1024<<30 {
			refuse(logstoreMemoryLimitEnv, limit, "unset or 0 (no cap), or a whole number with B, KB, MB or GB (binary) from 256MB to 1024GB")
		}
	}
	return s, errors.Join(errs...)
}

// planSecret is D4's plan for one minted store secret, <state>/secrets/<name> (rel names it in
// messages): created (data holds the new file) when absent, kept (data nil) when it is a regular
// file of 1-1024 bytes after trailing whitespace is trimmed. Anything else is refused, naming the
// file, never replaced (spec L1-M8-I12 D4; L1-M9-B28 D4: an empty delete key would reopen the
// store's /delete/* to Basic Auth).
func planSecret(secretsDir, name, rel string) (verb string, data []byte, err error) {
	path := filepath.Join(secretsDir, name)
	bad := fmt.Errorf("%s is not a valid secret file; delete it to mint a new one", rel)
	info, err := os.Lstat(path)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		b := make([]byte, secretBytes)
		if _, err := rand.Read(b); err != nil {
			return "", nil, fmt.Errorf("minting %s: %w", rel, err)
		}
		return "created", []byte(hex.EncodeToString(b) + "\n"), nil
	case err != nil:
		return "", nil, fmt.Errorf("inspecting %s: %w", rel, err)
	case !info.Mode().IsRegular() || info.Size() > maxSecretFile:
		return "", nil, bad
	}
	old, err := os.ReadFile(path) //nolint:gosec // G304: hostctl's own state file, Lstat-checked regular
	if err != nil {
		return "", nil, fmt.Errorf("reading %s: %w", rel, err)
	}
	if n := len(bytes.TrimRightFunc(old, unicode.IsSpace)); n < 1 || n > maxSecretLen {
		return "", nil, bad
	}
	return "kept", nil, nil
}

// logstoreLines are init's store lines (§6.3): the password, the delete key (spec L1-M9-B28 D4), the
// one disk flag make up hands compose, and D18's warning when it applies.
func logstoreLines(s logstoreSettings, passwordVerb, deleteKeyVerb string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "hostctl init: logstore password %s (%s)\n", passwordVerb, logstorePasswordRel)
	fmt.Fprintf(&b, "hostctl init: logstore delete key %s (%s)\n", deleteKeyVerb, logstoreDeleteKeyRel)
	fmt.Fprintf(&b, "hostctl init: logstore disk limit -%s=%s\n", s.diskFlag, s.diskValue)
	if s.warning != "" {
		fmt.Fprintf(&b, "hostctl init: warning: %s\n", s.warning)
	}
	return b.String()
}
