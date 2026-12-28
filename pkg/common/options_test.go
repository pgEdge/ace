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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

type innerOptions struct {
	Size  int      `json:"size"`
	Ratio float64  `json:"ratio"`
	Limit *int     `json:"limit"`
	Tags  []string `json:"tags"`
}

type testOptions struct {
	innerOptions

	Name  string   `json:"name"`
	Quiet bool     `json:"quiet"`
	Nodes []string `json:"nodes"`
}

func TestDecodeOptions(t *testing.T) {
	var got testOptions
	require.NoError(t, DecodeOptions(strings.NewReader(
		`{"size": 5, "ratio": 1, "limit": 0, "name": "x", "quiet": true, "nodes": ["a"]}`), &got))
	limit := 0
	require.Equal(t, testOptions{
		innerOptions: innerOptions{Size: 5, Ratio: 1, Limit: &limit},
		Name:         "x", Quiet: true, Nodes: []string{"a"},
	}, got)
}

func TestDecodeOptionsNullIsUnset(t *testing.T) {
	var got testOptions
	require.NoError(t, DecodeOptions(strings.NewReader(
		`{"size": null, "ratio": null, "limit": null, "name": null, "quiet": null, "nodes": null}`), &got))
	require.Equal(t, testOptions{}, got)
}

func TestDecodeOptionsRefusesWrongOptions(t *testing.T) {
	for body, want := range map[string]string{
		`{"sise": 5}`:          `unknown option "sise"`,
		`{"size": "5"}`:        `option "size": expected an integer, got string`,
		`{"size": 5.5}`:        `option "size": expected an integer, got number 5.5`,
		`{"ratio": "0.5"}`:     `option "ratio": expected a number, got string`,
		`{"limit": true}`:      `option "limit": expected an integer, got bool`,
		`{"name": 5}`:          `option "name": expected a string in quotes, got number`,
		`{"quiet": "yes"}`:     `option "quiet": expected true or false, got string`,
		`{"nodes": "n1,n2"}`:   `option "nodes": expected a list of strings, got string`,
		`{"nodes": ["n1", 5]}`: `option "nodes": expected a string in quotes, got number`,
		`{"tags": [5]}`:        `option "tags": expected a string in quotes, got number`,
	} {
		err := DecodeOptions(strings.NewReader(body), &testOptions{})
		require.EqualError(t, err, want, body)
	}
	for _, body := range []string{"", "{", "[]", "5", `{"size": 5}{"sise": 5}`, `{"size": 5} x`, `{"size": 5}}`} {
		err := DecodeOptions(strings.NewReader(body), &testOptions{})
		require.EqualError(t, err, "invalid JSON payload", body)
	}
}
