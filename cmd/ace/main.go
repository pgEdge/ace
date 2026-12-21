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

package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"

	"github.com/pgedge/ace/internal/cli"
	utils "github.com/pgedge/ace/pkg/common"
	"github.com/pgedge/ace/pkg/config"
	"github.com/pgedge/ace/pkg/logger"
)

// version is the ACE release version. It defaults to the value below for
// local builds and is overridden at release time via -ldflags "-X main.version=..."
// (see .goreleaser.yaml).
var version = "3.0.0"

func main() {
	utils.ACEVersion = version
	var cfgPath string
	if !shouldSkipConfig(os.Args[1:]) {
		potentialPaths := []string{}

		// This is the order of precedence for finding the config file.
		// 1. env var (ACE_CONFIG)
		// 2. current dir
		// 3. $HOME/.config/ace/
		// 4. /etc/ace/
		if envPath := os.Getenv("ACE_CONFIG"); envPath != "" {
			potentialPaths = append(potentialPaths, envPath)
		}

		potentialPaths = append(potentialPaths, "ace.yaml")
		if home, err := os.UserHomeDir(); err == nil {
			p := filepath.Join(home, ".config", "ace", "ace.yaml")
			potentialPaths = append(potentialPaths, p)
		}

		potentialPaths = append(potentialPaths, "/etc/ace/ace.yaml")

		for _, p := range potentialPaths {
			if _, err := os.Stat(p); err == nil {
				cfgPath = p
				break
			}
		}

		switch {
		case cfgPath != "":
			if err := config.Init(cfgPath); err != nil {
				logger.Fatal("loading config (%s): %v", cfgPath, err)
			}
		case !configOptional(os.Args[1:]):
			logger.Fatal("config file 'ace.yaml' not found")
		}
	}

	app := cli.SetupCLI(version)
	err := app.Run(context.Background(), os.Args)
	if err != nil {
		// An exit code without an error is a result, such as differences
		// found by a diff, and the command has already logged it.
		var result *utils.ExitCodeError
		if errors.As(err, &result) && result.Err == nil {
			os.Exit(result.Code)
		}
		logger.Error("%v", err)

		// Default exit code is 1. A command can carry a more specific
		// code by wrapping its error in pkg/common.ExitCodeError.
		os.Exit(utils.ExitCodeOf(err))
	}
}

// configOptional tells whether the command can run without a config file:
// it reads the file when there is one, and uses its defaults otherwise.
// diff-report needs no database, so it must also work on a host that has
// only the result directory.
func configOptional(args []string) bool {
	for _, arg := range args {
		if arg == "--" {
			break
		}
		if strings.HasPrefix(arg, "-") {
			continue
		}
		return arg == "diff-report"
	}
	return false
}

func shouldSkipConfig(args []string) bool {
	if len(args) == 0 {
		return true
	}

	for _, arg := range args {
		if arg == "--help" || arg == "-h" || arg == "help" ||
			arg == "--version" || arg == "-V" {
			return true
		}
	}

	var commandPath []string
	for _, arg := range args {
		if arg == "--" {
			break
		}
		if strings.HasPrefix(arg, "-") {
			continue
		}
		commandPath = append(commandPath, arg)
		if len(commandPath) >= 2 {
			break
		}
	}

	if len(commandPath) == 0 {
		return true
	}

	switch commandPath[0] {
	case "config":
		if len(commandPath) == 1 || commandPath[1] == "init" {
			return true
		}
	case "cluster":
		if len(commandPath) == 1 || commandPath[1] == "init" {
			return true
		}
	}

	return false
}
