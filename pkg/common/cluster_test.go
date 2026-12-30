package common

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/pgedge/ace/pkg/config"
	"github.com/pgedge/ace/pkg/types"
	"github.com/stretchr/testify/require"
)

// readCredentials returns the database, the user and the ways to log in of
// each node of the cluster.
func readCredentials(t *testing.T, cluster string) map[string]types.Database {
	t.Helper()
	nodes, _, err := SelectNodes(cluster, "", AllNodes)
	require.NoError(t, err)
	got := make(map[string]types.Database)
	for _, n := range nodes {
		got[n.Name] = n.Database
	}
	return got
}

// A node gets its connection settings from the section of the cluster and
// from its own section, and never from the section of another node.
func TestServiceFileKeepsNodeCredentialsApart(t *testing.T) {
	t.Chdir(t.TempDir())
	t.Setenv("ACE_PGSERVICEFILE", "service.conf")
	require.NoError(t, os.WriteFile("service.conf", []byte(`
[own]
host=127.0.0.1
dbname=app
[own.n1]
user=u1
password=p1
sslmode=require
sslcert=n1.crt
sslkey=n1.key
sslrootcert=n1.ca
[own.n2]
[own.n3]
user=u3
password=p3

[shared]
host=127.0.0.1
dbname=app
user=u
password=p
sslcert=shared.crt
[shared.n1]
[shared.n2]
password=p2
sslcert=n2.crt
`), 0o600))
	prev := config.Cfg
	t.Cleanup(func() { config.Set(prev) })

	config.Set(&config.Config{})
	require.Equal(t, map[string]types.Database{
		"n1": {DBName: "app", DBUser: "u1", DBPassword: "p1"},
		"n2": {DBName: "app"},
		"n3": {DBName: "app", DBUser: "u3", DBPassword: "p3"},
	}, readCredentials(t, "own"))
	require.Equal(t, map[string]types.Database{
		"n1": {DBName: "app", DBUser: "u", DBPassword: "p"},
		"n2": {DBName: "app", DBUser: "u", DBPassword: "p2"},
	}, readCredentials(t, "shared"))

	certs := &config.Config{}
	certs.CertAuth.UseCertAuth = true
	config.Set(certs)
	require.Equal(t, map[string]types.Database{
		"n1": {DBName: "app", DBUser: "u1", SSLMode: "require", SSLCert: "n1.crt", SSLKey: "n1.key", SSLRootCert: "n1.ca"},
		"n2": {DBName: "app"},
		"n3": {DBName: "app", DBUser: "u3"},
	}, readCredentials(t, "own"))
	require.Equal(t, map[string]types.Database{
		"n1": {DBName: "app", DBUser: "u", SSLCert: "shared.crt"},
		"n2": {DBName: "app", DBUser: "u", SSLCert: "n2.crt"},
	}, readCredentials(t, "shared"))
}

// A JSON file describes the database once, for all nodes.
func TestJSONFileGivesEveryNodeTheDatabase(t *testing.T) {
	t.Chdir(t.TempDir())
	t.Setenv("ACE_PGSERVICEFILE", "service.conf")
	require.NoError(t, os.WriteFile("service.conf", nil, 0o600))
	require.NoError(t, os.WriteFile("c.json", []byte(`{"cluster_name": "c",
		"pgedge": {"databases": [{"db_name": "app", "db_user": "u", "db_password": "p", "ssl_cert": "u.crt"}]},
		"node_groups": [
			{"name": "n1", "is_active": "on", "public_ip": "127.0.0.1", "port": "1"},
			{"name": "n2", "is_active": "on", "public_ip": "127.0.0.1", "port": "2"}]}`), 0o600))
	want := types.Database{DBName: "app", DBUser: "u", DBPassword: "p", SSLCert: "u.crt"}
	require.Equal(t, map[string]types.Database{"n1": want, "n2": want}, readCredentials(t, "c"))
}

// The rule that selects the nodes is the same for both formats of the cluster
// configuration. Only a JSON file can have a node that is not active.
func TestSelectNodes(t *testing.T) {
	t.Chdir(t.TempDir())
	t.Setenv("ACE_PGSERVICEFILE", "service.conf")
	require.NoError(t, os.WriteFile("service.conf", []byte(
		"[service]\nhost=127.0.0.1\ndbname=app\n[service.n1]\n[service.n2]\n[service.n3]\n"), 0o600))
	require.NoError(t, os.WriteFile("json.json", []byte(`{"cluster_name": "json",
		"pgedge": {"databases": [{"db_name": "app"}]},
		"node_groups": [
			{"name": "n1", "is_active": "on", "public_ip": "127.0.0.1"},
			{"name": "n2", "is_active": "yes", "public_ip": "127.0.0.1"},
			{"name": "off", "is_active": "off", "public_ip": "127.0.0.1"},
			{"name": "n3", "is_active": "on", "public_ip": "127.0.0.1"}]}`), 0o600))
	require.NoError(t, os.WriteFile("idle.json", []byte(`{"cluster_name": "idle",
		"node_groups": [{"name": "n1", "is_active": "off"}]}`), 0o600))

	for _, cluster := range []string{"service", "json"} {
		for _, tc := range []struct {
			list             string
			selected, others []string
			err              string
		}{
			{list: "all", selected: []string{"n1", "n2", "n3"}},
			{list: " all ", selected: []string{"n1", "n2", "n3"}},
			{list: "n3, n1", selected: []string{"n1", "n3"}, others: []string{"n2"}},
			{list: "n1,n1,", selected: []string{"n1"}, others: []string{"n2", "n3"}},
			{list: "n1,typo,n2,x", err: "node(s) typo, x not present in cluster " + cluster},
			{list: "all,n1", err: "node(s) all not present in cluster " + cluster},
			{list: "", err: `the list of nodes "" names no node`},
			{list: " , ", err: `the list of nodes " , " names no node`},
		} {
			t.Run(cluster+"/"+tc.list, func(t *testing.T) {
				nodes, others, err := SelectNodes(cluster, "", tc.list)
				if tc.err != "" {
					require.ErrorContains(t, err, tc.err)
					return
				}
				require.NoError(t, err)
				require.Equal(t, tc.selected, types.NodeNames(nodes))
				require.Equal(t, tc.others, others)
			})
		}
	}

	_, _, err := SelectNodes("json", "", "n1,off,typo")
	require.EqualError(t, err, "node(s) typo not present in cluster json; node(s) off not active in cluster json")
	_, _, err = SelectNodes("idle", "", AllNodes)
	require.EqualError(t, err, "cluster idle has no active node")
	_, _, err = SelectNodes("absent", "", AllNodes)
	require.ErrorContains(t, err, "cluster configuration not found for absent")
}

// A mistake in the configuration of a node stops only a command that works
// with this node.
func TestSelectNodesReadsOnlySelectedNodes(t *testing.T) {
	t.Setenv("ACE_PGSERVICEFILE", filepath.Join(t.TempDir(), "service.conf"))
	require.NoError(t, os.WriteFile(os.Getenv("ACE_PGSERVICEFILE"), []byte(`
[c.n1]
host=127.0.0.1
dbname=app
[c.n2]
hostaddr=127.0.0.2
port=6432
[c.nohost]
dbname=app
[c.other]
host=127.0.0.1
dbname=other
`), 0o600))

	nodes, others, err := SelectNodes("c", "app", "n1,n2")
	require.NoError(t, err)
	require.Equal(t, []string{"nohost", "other"}, others)
	require.Equal(t, []types.Node{
		{Name: "n1", Host: "127.0.0.1", Port: "5432", Database: types.Database{DBName: "app"}},
		{Name: "n2", Host: "127.0.0.2", Port: "6432", Database: types.Database{DBName: "app"}},
	}, nodes)

	_, _, err = SelectNodes("c", "app", "n1,nohost")
	require.ErrorContains(t, err, "service c.nohost missing host/hostaddr")
	_, _, err = SelectNodes("c", "app", "n1,other")
	require.ErrorContains(t, err, "service c.other refers to database other; expected app")
	_, _, err = SelectNodes("c", "", "n1,n2")
	require.ErrorContains(t, err, "service c.n2 missing dbname")
}
