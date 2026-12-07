package runner

import (
	"fmt"
	"strconv"
	"strings"
)

// clickHouseCounts is what the ClickHouse target driver read from the table
// when the run ended.
type clickHouseCounts struct {
	// Rows is the table's row count, from SELECT count().
	Rows int64
	// Distinct is how many different messages the table holds, from
	// SELECT uniqExact(message). The driver reads it only for a case that
	// tracks unique lines, in the same statement as Rows, so that both
	// describe the same rows.
	Distinct int64
	// DistinctErr is why Distinct could not be read, or nil.
	DistinctErr error
}

// parseClickHouseCounts reads the one row that
// SELECT count(), uniqExact(message) answers: the two counts, with a tab
// between them.
func parseClickHouseCounts(out string) (rows, distinct int64, err error) {
	fields := strings.Fields(out)
	if len(fields) != 2 {
		return 0, 0, fmt.Errorf("clickhouse answered %q, want a row count and a count of different messages", out)
	}
	if rows, err = strconv.ParseInt(fields[0], 10, 64); err != nil {
		return 0, 0, fmt.Errorf("clickhouse answered %q: %w", out, err)
	}
	if distinct, err = strconv.ParseInt(fields[1], 10, 64); err != nil {
		return 0, 0, fmt.Errorf("clickhouse answered %q: %w", out, err)
	}
	return rows, distinct, nil
}

// judgeClickHouseTarget returns the reasons a clickhouse_target_correctness run
// failed. It returns none when the run passed.
//
// The row count alone cannot tell a clean run from one that lost rows and
// stored as many others twice, because both total the expected count. A case
// that tracks unique lines (config.TestCase.TracksUniqueLines) makes the
// generator send a different line each time. So its table must also hold
// exactly the expected number of different messages. For such a case the reason
// names the check that failed, and gives both counts.
//
// A case that does not track unique lines is judged by its row count alone, as
// it was before the second check existed.
func judgeClickHouseTarget(expected int64, unique bool, got clickHouseCounts) []string {
	if !unique {
		switch {
		case got.Rows < expected:
			return []string{fmt.Sprintf("under-ingest: %d of %d rows in clickhouse", got.Rows, expected)}
		case got.Rows > expected:
			return []string{fmt.Sprintf("over-ingest: %d rows, expected %d (duplicate inserts?)", got.Rows, expected)}
		}
		return nil
	}

	if got.DistinctErr != nil {
		// A row count that matches proves nothing without the second count,
		// so a count that can't be read fails the run.
		var reasons []string
		if got.Rows != expected {
			reasons = append(reasons, fmt.Sprintf("row count check failed: count() is %s, expected %s",
				formatCount(got.Rows), formatCount(expected)))
		}
		return append(reasons, fmt.Sprintf("distinct message check failed: uniqExact(message) could not be read: %v", got.DistinctErr))
	}

	rowsOff, distinctOff := got.Rows != expected, got.Distinct != expected
	var failed string
	switch {
	case rowsOff && distinctOff:
		failed = "row count and distinct message checks failed"
	case rowsOff:
		failed = "row count check failed"
	case distinctOff:
		failed = "distinct message check failed"
	default:
		return nil
	}

	// What the two counts say together: the messages that never arrived, and
	// the rows that repeat a message another row already holds.
	var found []string
	if missing := expected - got.Distinct; missing > 0 {
		found = append(found, formatCount(missing)+" messages are missing")
	}
	if extra := got.Distinct - expected; extra > 0 {
		found = append(found, formatCount(extra)+" more different messages than expected")
	}
	if copies := got.Rows - got.Distinct; copies > 0 {
		found = append(found, formatCount(copies)+" rows are copies of others")
	}
	if short := got.Distinct - got.Rows; short > 0 {
		// More different messages than rows cannot be: the two counts were
		// read while the table still changed.
		found = append(found, "the table changed between the two counts")
	}

	return []string{fmt.Sprintf("%s: count() is %s and uniqExact(message) is %s, expected %s for both (%s)",
		failed, formatCount(got.Rows), formatCount(got.Distinct), formatCount(expected), strings.Join(found, ", and "))}
}
