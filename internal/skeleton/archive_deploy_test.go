package skeleton

import (
	"strings"
	"testing"
)

// T5a-e (spec L1-M8-I12 AC4, D10; L2-M1-I01 AC4, D12): `make disk-check` warns when free + store < limit + 20 % of the
// filesystem (an N% limit counts everything else on it, so N > 80 warns), prints ok otherwise, and exits 0 either way.
// Its metrics line warns when free - archive growth - rollup growth < the metric stores' floor. DISK_CHECK_INPUT stands
// in for the Docker probe: <flag>=<value> <fs> <free> <store> KiB [<floor B> <budget B> <raw KiB> <rollup KiB>].
func TestDiskCheck(t *testing.T) {
	requireTool(t, "make")
	for _, tc := range []struct {
		name, input string
		want        []string
	}{
		{"a_size_fits", "retention.maxDiskSpaceUsageBytes=5368709120 104857600 52428800 0",
			[]string{"make disk-check: ok: limit 5120 MiB; free 51200 MiB + store 0 MiB >= limit + 20% of 102400 MiB"}},
		{"b_size_too_big", "retention.maxDiskSpaceUsageBytes=5368709120 10485760 2097152 0",
			[]string{"make disk-check: warning: the filesystem holding Docker's data cannot fit the store's limit: free 2048 MiB + store 0 MiB < limit 5120 MiB + 20% of 10240 MiB"}},
		{"c_percent_above_80", "retention.maxDiskUsagePercent=90 104857600 52428800 1048576",
			[]string{"make disk-check: warning: the filesystem holding Docker's data cannot fit the store's limit: free 51200 MiB + store 1024 MiB < limit 41984 MiB + 20% of 102400 MiB"}},
		{"d_metrics_fit", "retention.maxDiskSpaceUsageBytes=5368709120 104857600 52428800 0 1073741824 6442450944 0 0",
			[]string{"make disk-check: ok: limit 5120 MiB; free 51200 MiB + store 0 MiB >= limit + 20% of 102400 MiB",
				"make disk-check: metrics ok: free 51200 MiB - archive growth 5120 MiB - rollup growth 6144 MiB >= floor 1024 MiB"}},
		{"e_archive_fits_floor_does_not", "retention.maxDiskSpaceUsageBytes=5368709120 20971520 9437184 1048576 1073741824 6442450944 524288 1048576",
			[]string{"make disk-check: ok: limit 5120 MiB; free 9216 MiB + store 1024 MiB >= limit + 20% of 20480 MiB",
				"make disk-check: metrics warning: free 9216 MiB - archive growth 4096 MiB - rollup growth 5120 MiB < floor 1024 MiB"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, code := runCmd(t, repoRoot(t), nil, "make", "--no-print-directory", "disk-check", "DISK_CHECK_INPUT="+tc.input)
			for _, want := range tc.want {
				if code != 0 || !strings.Contains(out, want) {
					t.Errorf("exit %d, output %q; want exit 0 and %q", code, out, want)
				}
			}
		})
	}
}
