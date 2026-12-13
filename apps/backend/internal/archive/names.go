// Package archive is the archiver (L1_SCOPE.md §3.4.18; ARCHITECTURE.md §6.9; spec L1-M8-B25):
// the only writer of the log store and of OBS_ARCHIVE_STATE. It binds the durable log-archiver
// on OBS_ARCHIVE, admits each batch by its subject (invariant 8), and hands it to its host's lane
// (invariant 9). A lane writes in stream order through logstore.Writer, drops overlap at a
// per-(container, stream) high-water mark, and acks a batch — and advances the host's state
// document — only once the store holds its rows durably (D6, measurements.md §11.12).
//
// The settle rules are this consumer's own (D1): never Nak, InProgress for every unsettled
// message, Term only for a terminal class, MaxDeliver unlimited. No log content reaches a log or
// an error: ids, sequences, counts, sizes and durations only (D14).
package archive

// The stream and durable, granted literally in deploy/nats/permissions.json users.archiver, so
// they are constants (as jetstream/names.go's are).
const (
	StreamArchive    = "OBS_ARCHIVE"
	ConsumerArchiver = "log-archiver"
)
