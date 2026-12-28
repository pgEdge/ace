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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"regexp"
	"strings"
)

// optionInField finds the name of the option in the field of a JSON error.
// Depending on the version of Go, the field also has the names of the structs
// around the option and the index of a list element.
var optionInField = regexp.MustCompile(`([^.]+)(\.[0-9]+)?$`)

// DecodeOptions reads the options in the JSON object r into dst, a pointer to
// a struct. An option that dst does not have and a value of a wrong type are
// an error that names the option.
//
// null leaves an option of any type unset, because many clients write null for
// a field that they do not set, and a YAML key without a value is null too.
// The HTTP API does not promise this: its schemas do not have null.
func DecodeOptions(r io.Reader, dst any) error {
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()
	err := dec.Decode(dst)
	if err == nil {
		// Nothing may follow the object.
		if _, err := dec.Token(); err != io.EOF {
			return errors.New("invalid JSON payload")
		}
		return nil
	}
	var wrongType *json.UnmarshalTypeError
	if errors.As(err, &wrongType) && wrongType.Field != "" {
		name := optionInField.FindStringSubmatch(wrongType.Field)[1]
		return fmt.Errorf("option %q: expected %s, got %s", name, optionKind(wrongType.Type), wrongType.Value)
	}
	if name, ok := strings.CutPrefix(err.Error(), "json: unknown field "); ok {
		return fmt.Errorf("unknown option %s", name)
	}
	return errors.New("invalid JSON payload")
}

// optionKind names the values of the type t for the user.
func optionKind(t reflect.Type) string {
	switch t.Kind() {
	case reflect.Bool:
		return "true or false"
	case reflect.Int, reflect.Int64:
		return "an integer"
	case reflect.Float64:
		return "a number"
	case reflect.String:
		return "a string in quotes"
	case reflect.Slice:
		return "a list of strings"
	}
	return "a " + t.String()
}
