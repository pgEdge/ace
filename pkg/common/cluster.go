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
	"bufio"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/pgedge/ace/pkg/config"
	"github.com/pgedge/ace/pkg/logger"
	"github.com/pgedge/ace/pkg/types"
)

// AllNodes is the list of nodes that selects every active node of a cluster.
const AllNodes = "all"

// cluster is the configuration of a cluster before a command selects its
// nodes.
type cluster struct {
	name string
	// active and inactive have the names of the nodes, in the order in which
	// the commands work with them.
	active, inactive []string
	// node returns the active node with the given name. It returns an error if
	// the configuration does not have everything that a connection needs, so
	// a mistake in a node that is not selected does not stop a command.
	node func(name string) (types.Node, error)
}

// SelectNodes reads the configuration of the cluster and returns the nodes
// that list selects, in the order of the configuration, and the names of the
// active nodes that it does not select. list is AllNodes, or node names with
// commas between them; each name must be an active node of the cluster.
// dbName is the database of the nodes, or empty for the database that the
// configuration gives.
func SelectNodes(clusterName, dbName, list string) (selected []types.Node, others []string, err error) {
	names, err := ParseNodes(list)
	if err != nil {
		return nil, nil, err
	}
	c, err := readCluster(clusterName, dbName)
	if err != nil {
		return nil, nil, err
	}
	if err := c.checkNames(names); err != nil {
		return nil, nil, err
	}
	for _, name := range c.active {
		if names != nil && !slices.Contains(names, name) {
			others = append(others, name)
			continue
		}
		node, err := c.node(name)
		if err != nil {
			return nil, nil, err
		}
		selected = append(selected, node)
	}
	if len(selected) == 0 {
		return nil, nil, fmt.Errorf("cluster %s has no active node", clusterName)
	}
	logger.Info("Cluster %s exists", clusterName)
	return selected, others, nil
}

// ParseNodes returns the node names of list without repeated names, or nil
// if list is AllNodes. A list without a name is an error.
func ParseNodes(list string) ([]string, error) {
	if strings.TrimSpace(list) == AllNodes {
		return nil, nil
	}
	var names []string
	for name := range strings.SplitSeq(list, ",") {
		name = strings.TrimSpace(name)
		if name != "" && !slices.Contains(names, name) {
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		return nil, fmt.Errorf("the list of nodes %q names no node; give node names with commas between them, or %q", list, AllNodes)
	}
	return names, nil
}

// checkNames returns an error that has every name of names that is not an
// active node of c.
func (c *cluster) checkNames(names []string) error {
	var unknown, inactive []string
	for _, name := range names {
		switch {
		case slices.Contains(c.active, name):
		case slices.Contains(c.inactive, name):
			inactive = append(inactive, name)
		default:
			unknown = append(unknown, name)
		}
	}
	var problems []string
	if len(unknown) > 0 {
		problems = append(problems, fmt.Sprintf("node(s) %s not present in cluster %s", strings.Join(unknown, ", "), c.name))
	}
	if len(inactive) > 0 {
		problems = append(problems, fmt.Sprintf("node(s) %s not active in cluster %s", strings.Join(inactive, ", "), c.name))
	}
	if len(problems) > 0 {
		return errors.New(strings.Join(problems, "; "))
	}
	return nil
}

// readCluster reads the configuration of the cluster name from the
// pg_service file, or from the file <name>.json if the pg_service file does
// not have the cluster.
func readCluster(name, dbName string) (*cluster, error) {
	c, err := clusterFromServiceFile(name, dbName)
	if c != nil || err != nil {
		return c, err
	}
	return clusterFromJSON(name, dbName)
}

// findPgServiceFile returns the path of the first pg_service file that
// exists.
func findPgServiceFile() (string, error) {
	candidates := []string{os.Getenv("ACE_PGSERVICEFILE"), os.Getenv("PGSERVICEFILE"), "pg_service.conf"}
	if home, err := os.UserHomeDir(); err == nil {
		candidates = append(candidates, filepath.Join(home, ".pg_service.conf"))
	}
	candidates = append(candidates, "/etc/pg_service.conf")

	for _, path := range candidates {
		if path == "" {
			continue
		}
		if _, err := os.Stat(path); err == nil {
			return path, nil
		} else if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
	}
	return "", os.ErrNotExist
}

// parsePgServiceFile returns the options of each section of the pg_service
// file path. The names of the options are in lower case. A line that is not an
// option is ignored.
func parsePgServiceFile(path string) (map[string]map[string]string, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	sections := make(map[string]map[string]string)
	scanner := bufio.NewScanner(file)
	var current map[string]string

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, ";") {
			continue
		}
		if strings.HasPrefix(line, "[") && strings.HasSuffix(line, "]") {
			name := strings.TrimSpace(line[1 : len(line)-1])
			if name == "" {
				current = nil
				continue
			}
			current = make(map[string]string)
			sections[name] = current
			continue
		}
		if current == nil {
			continue
		}
		parts := strings.SplitN(line, "=", 2)
		if len(parts) != 2 {
			continue
		}
		key := strings.TrimSpace(parts[0])
		if key == "" {
			continue
		}
		value := strings.TrimSpace(parts[1])
		current[strings.ToLower(key)] = value
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return sections, nil
}

// clusterFromServiceFile returns the cluster name of the pg_service file, or
// nil if there is no such file or it does not have the cluster. Every node of
// this file is active.
func clusterFromServiceFile(name, dbName string) (*cluster, error) {
	path, err := findPgServiceFile()
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to locate pg service file: %w", err)
	}
	sections, err := parsePgServiceFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to parse pg service file %s: %w", path, err)
	}

	c := &cluster{name: name}
	for section := range sections {
		if node, ok := strings.CutPrefix(section, name+"."); ok && node != "" {
			c.active = append(c.active, node)
		}
	}
	if len(c.active) == 0 {
		return nil, nil
	}
	slices.Sort(c.active)
	c.node = func(node string) (types.Node, error) {
		service := name + "." + node
		opts := make(map[string]string)
		maps.Copy(opts, sections[name])
		maps.Copy(opts, sections[service])
		return serviceNode(node, service, path, dbName, opts)
	}
	return c, nil
}

// serviceNode returns the node name with the options opts of the pg_service
// file path. The options come from the sections of this node only. An option
// that they do not have stays empty: the driver then takes its default, as
// psql does, for example the password from the password file.
func serviceNode(name, service, path, dbName string, opts map[string]string) (types.Node, error) {
	node := types.Node{
		Name: name,
		Host: cmp.Or(opts["host"], opts["hostaddr"]),
		Port: cmp.Or(opts["port"], "5432"),
	}
	node.DBName = cmp.Or(opts["dbname"], dbName)
	switch {
	case node.Host == "":
		return types.Node{}, fmt.Errorf("service %s missing host/hostaddr in %s", service, path)
	case node.DBName == "":
		return types.Node{}, fmt.Errorf("service %s missing dbname in %s", service, path)
	case dbName != "" && node.DBName != dbName:
		return types.Node{}, fmt.Errorf("service %s refers to database %s; expected %s", service, node.DBName, dbName)
	}

	node.DBUser = opts["user"]
	if cfg := config.Get(); cfg != nil && cfg.CertAuth.UseCertAuth {
		node.SSLMode = opts["sslmode"]
		node.SSLCert = opts["sslcert"]
		node.SSLKey = opts["sslkey"]
		node.SSLRootCert = opts["sslrootcert"]
	} else {
		node.DBPassword = opts["password"]
	}
	return node, nil
}

// clusterFromJSON returns the cluster of the file <name>.json. The file has
// one description of each database, for all nodes.
func clusterFromJSON(name, dbName string) (*cluster, error) {
	path := name + ".json"
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("cluster configuration not found for %s: expected pg_service entry or %s", name, path)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to read cluster configuration: %w", err)
	}
	var file types.ClusterConfig
	if err := json.Unmarshal(data, &file); err != nil {
		return nil, fmt.Errorf("failed to parse cluster configuration: %w", err)
	}
	if file.ClusterName != name {
		return nil, fmt.Errorf("cluster name in configuration (%s) does not match requested cluster (%s)", file.ClusterName, name)
	}

	var db types.Database
	databases := file.PGEdge.Databases
	if dbName != "" {
		i := slices.IndexFunc(databases, func(d types.Database) bool { return d.DBName == dbName })
		if i < 0 {
			return nil, fmt.Errorf("database %s not found in cluster configuration", dbName)
		}
		db = databases[i]
	} else if len(databases) > 0 {
		db = databases[0]
	}

	c := &cluster{name: name}
	nodes := make(map[string]types.Node)
	for _, n := range file.NodeGroups {
		if n.IsActive != "on" && n.IsActive != "yes" {
			c.inactive = append(c.inactive, n.Name)
			continue
		}
		c.active = append(c.active, n.Name)
		nodes[n.Name] = types.Node{Name: n.Name, Host: n.PublicIP, Port: n.Port, Database: db}
	}
	c.node = func(node string) (types.Node, error) { return nodes[node], nil }
	return c, nil
}
