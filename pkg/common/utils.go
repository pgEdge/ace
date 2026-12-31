// ///////////////////////////////////////////////////////////////////////////
//
// # ACE - Active Consistency Engine
//
// Copyright (C) 2023 - 2026, pgEdge (https://www.pgedge.com/)
//
// This software is released under the PostgreSQL License:
// https://opensource.org/license/postgresql
//
// ///////////////////////////////////////////////////////////////////////////

package common

import (
	"fmt"
	"io"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/pgedge/ace/pkg/types"
)

const (
	CheckMark = "\u2714"
	CrossMark = "\u2718"
)

func Contains(slice []string, value string) bool {
	return slices.Contains(slice, value)
}

func SafeCut(s string, n int) string {
	if len(s) < n {
		return s
	}
	return s[:n]
}

// RowKeyFromStrings joins already-rendered primary-key parts into the
// in-memory key that matches a row across nodes.
//
// Joined raw, the composite keys ("a|b","c") and ("a","b|c") produce the same
// string, so one of the two rows silently drops out of the comparison -- in a
// consistency checker that is a missed difference, not a cosmetic bug. So a
// part is quoted, but only when it has to be: when it is empty, or contains
// the delimiter or a quote. An ordinary key therefore still reads as
// 123|abc, which matters because these keys are interpolated into
// operator-facing messages ("row missing on n2 (pk 123)").
//
// That rule keeps distinct part lists distinct. Reading left to right, every
// element says where it ends: a bare element holds no quote, so it cannot be
// mistaken for a quoted one, and holds no delimiter, so it ends at the next
// one; a quoted element starts with a quote and ends where the string literal
// closes. ("a|b","c") is "a|b"|c and ("a","b|c") is a|"b|c".
//
// The result is a matching key, not a primary key: it is never persisted, sent
// to the server or parsed back. Code that needs real pkey values has to carry
// them separately.
func RowKeyFromStrings(parts []string) string {
	encoded := make([]string, len(parts))
	for i, p := range parts {
		if p == "" || strings.ContainsAny(p, "|\"") {
			encoded[i] = strconv.Quote(p)
		} else {
			encoded[i] = p
		}
	}
	return strings.Join(encoded, "|")
}

// RowMetadataKey is the key of the metadata in a row of a diff result: the
// commit timestamp and the replication origin of the row.
const RowMetadataKey = "_spock_metadata_"

func TranslateNodeOrigin(raw any, nodeNames map[string]string) any {
	if raw == nil {
		return nil
	}
	origin := strings.TrimSpace(fmt.Sprintf("%v", raw))
	if origin == "" {
		return nil
	}
	if origin == "0" {
		return "local"
	}
	if nodeNames != nil {
		if name, ok := nodeNames[origin]; ok {
			return name
		}
	}
	return raw
}

func DiffStringSlices(a, b []string) (missing, extra []string) {
	sort.Strings(a)
	sort.Strings(b)

	aMap := make(map[string]struct{}, len(a))
	for _, s := range a {
		aMap[s] = struct{}{}
	}

	bMap := make(map[string]struct{}, len(b))
	for _, s := range b {
		bMap[s] = struct{}{}
	}

	for _, s := range a {
		if _, found := bMap[s]; !found {
			missing = append(missing, s)
		}
	}

	for _, s := range b {
		if _, found := aMap[s]; !found {
			extra = append(extra, s)
		}
	}

	return missing, extra
}

func OrderedMapToMap(om types.OrderedMap) map[string]any {
	m := make(map[string]any, len(om))
	for _, kv := range om {
		m[kv.Key] = kv.Value
	}
	return m
}

// StringifyOrderedMapKey renders the primary-key columns of a row into the
// in-memory key that matches that row against the same row on another node. The
// parts are encoded with RowKeyFromStrings, so a value that itself contains the
// delimiter cannot collide with a different composite key.
//
// Like every RowKeyFromStrings result, this is a matching key and not a pkey
// value: it must not reach SQL or a report.
func StringifyOrderedMapKey(row types.OrderedMap, pkeyCols []string) (string, error) {
	pkeyParts := make([]string, len(pkeyCols))
	for i, pkeyCol := range pkeyCols {
		val, ok := row.Get(pkeyCol)
		if !ok {
			return "", fmt.Errorf("pkey column %s not found in row", pkeyCol)
		}
		pkeyParts[i] = fmt.Sprintf("%v", val)
	}
	return RowKeyFromStrings(pkeyParts), nil
}

// ProgressOutput returns the output of the progress bars of a command. A quiet
// command does not show them.
func ProgressOutput(quiet bool) io.Writer {
	if quiet {
		return io.Discard
	}
	return os.Stderr
}
