package runner

import (
	"errors"
	"strings"
	"testing"
)

// wantClickHouseReasons fails the test unless got holds one reason for each of
// want, and each reason says every part that want lists for it.
func wantClickHouseReasons(t *testing.T, got []string, want ...[]string) {
	t.Helper()

	if len(got) != len(want) {
		t.Fatalf("reasons = %q, want %d", got, len(want))
	}
	for i, parts := range want {
		for _, part := range parts {
			if !strings.Contains(got[i], part) {
				t.Fatalf("reason %d = %q, want it to say %q", i, got[i], part)
			}
		}
	}
}

// A run that lost 10 rows and stored 10 others twice has the expected row
// count. The row count alone passes it, and the count of different messages
// fails it.
func TestClickHouseVerdictCatchesRowsLostAndOthersStoredTwice(t *testing.T) {
	got := clickHouseCounts{Rows: 1000, Distinct: 990}

	wantClickHouseReasons(t, judgeClickHouseTarget(1000, true, got), []string{
		"distinct message check failed",
		"count() is 1,000",
		"uniqExact(message) is 990",
		"expected 1,000 for both",
		"10 messages are missing",
		"10 rows are copies of others",
	})

	// Without unique lines every line the generator sends is the same, so
	// the different messages say nothing and the row count decides, as before.
	wantClickHouseReasons(t, judgeClickHouseTarget(1000, false, got))
}

// A clean run has the expected rows, each with a different message.
func TestClickHouseVerdictPassesACleanRun(t *testing.T) {
	wantClickHouseReasons(t, judgeClickHouseTarget(1000, true, clickHouseCounts{Rows: 1000, Distinct: 1000}))
	wantClickHouseReasons(t, judgeClickHouseTarget(1000, false, clickHouseCounts{Rows: 1000}))
}

// The reason names the check that failed, and gives both counts.
func TestClickHouseVerdictNamesTheCheckThatFailed(t *testing.T) {
	tests := []struct {
		name string
		got  clickHouseCounts
		want []string
	}{
		{
			name: "rows stored twice, none lost",
			got:  clickHouseCounts{Rows: 1010, Distinct: 1000},
			want: []string{"row count check failed", "count() is 1,010", "uniqExact(message) is 1,000", "10 rows are copies of others"},
		},
		{
			name: "rows lost, none stored twice",
			got:  clickHouseCounts{Rows: 980, Distinct: 980},
			want: []string{"row count and distinct message checks failed", "count() is 980", "uniqExact(message) is 980", "20 messages are missing"},
		},
		{
			name: "more rows lost than stored twice",
			got:  clickHouseCounts{Rows: 995, Distinct: 985},
			want: []string{"row count and distinct message checks failed", "count() is 995", "uniqExact(message) is 985", "15 messages are missing", "10 rows are copies of others"},
		},
		{
			name: "more different messages than the generator sent",
			got:  clickHouseCounts{Rows: 1005, Distinct: 1005},
			want: []string{"row count and distinct message checks failed", "count() is 1,005", "uniqExact(message) is 1,005", "5 more different messages than expected"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reasons := judgeClickHouseTarget(1000, true, tt.got)
			wantClickHouseReasons(t, reasons, append(tt.want, "expected 1,000 for both"))
			for _, part := range []string{"missing", "copies", "more different messages"} {
				if strings.Contains(reasons[0], part) != strings.Contains(strings.Join(tt.want, " "), part) {
					t.Fatalf("reason = %q, which should mention %q only where the counts show it", reasons[0], part)
				}
			}
		})
	}
}

// A count of different messages that can't be read fails the run, even with
// the expected row count: that row count proves nothing by itself.
func TestClickHouseVerdictFailsWhenTheDistinctCountCannotBeRead(t *testing.T) {
	unread := errors.New("clickhouse-client: exit status 47")

	wantClickHouseReasons(t, judgeClickHouseTarget(1000, true, clickHouseCounts{Rows: 1000, DistinctErr: unread}),
		[]string{"distinct message check failed", "could not be read", "exit status 47"})

	wantClickHouseReasons(t, judgeClickHouseTarget(1000, true, clickHouseCounts{Rows: 900, DistinctErr: unread}),
		[]string{"row count check failed", "count() is 900", "expected 1,000"},
		[]string{"distinct message check failed", "could not be read"})

	// A case without unique lines never reads that count, so its error is not looked at
	wantClickHouseReasons(t, judgeClickHouseTarget(1000, false, clickHouseCounts{Rows: 1000, DistinctErr: unread}))
}

// The two counts arrive as one row, with a tab between them. Anything else is
// an error that carries what ClickHouse answered.
func TestParseClickHouseCounts(t *testing.T) {
	rows, distinct, err := parseClickHouseCounts("1000\t990\n")
	if err != nil || rows != 1000 || distinct != 990 {
		t.Fatalf("parsed (%d, %d, %v), want (1000, 990, nil)", rows, distinct, err)
	}

	for _, out := range []string{"", "1000", "1000\t990\t5", "many\t990", "1000\tmany"} {
		_, _, err := parseClickHouseCounts(out)
		if err == nil {
			t.Fatalf("parsing %q gave no error", out)
		}
		if out != "" && !strings.Contains(err.Error(), strings.Fields(out)[0]) {
			t.Fatalf("the error for %q is %q, which does not carry the answer", out, err)
		}
	}
}

// A case that does not track unique lines keeps the verdict and the wording it
// had before the second check.
func TestClickHouseVerdictWithoutUniqueLinesIsUnchanged(t *testing.T) {
	tests := []struct {
		rows int64
		want string
	}{
		{rows: 1000},
		{rows: 990, want: "under-ingest: 990 of 1000 rows in clickhouse"},
		{rows: 1010, want: "over-ingest: 1010 rows, expected 1000 (duplicate inserts?)"},
	}
	for _, tt := range tests {
		reasons := judgeClickHouseTarget(1000, false, clickHouseCounts{Rows: tt.rows, Distinct: 1})
		if tt.want == "" {
			if len(reasons) != 0 {
				t.Fatalf("%d rows: reasons = %q, want none", tt.rows, reasons)
			}
			continue
		}
		if len(reasons) != 1 || reasons[0] != tt.want {
			t.Fatalf("%d rows: reasons = %q, want %q", tt.rows, reasons, tt.want)
		}
	}
}
