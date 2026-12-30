package common

import (
	"os"
	"testing"

	"github.com/pgedge/ace/pkg/config"
	"github.com/pgedge/ace/pkg/types"
	"github.com/stretchr/testify/require"
)

// clusterReader keeps what the loader of the cluster configuration returns.
type clusterReader struct {
	cluster, dbName, nodes string
	nodeList               []string
	database               types.Database
	clusterNodes           []map[string]any
}

func (r *clusterReader) GetClusterName() string              { return r.cluster }
func (r *clusterReader) GetDBName() string                   { return r.dbName }
func (r *clusterReader) SetDBName(name string)               { r.dbName = name }
func (r *clusterReader) GetNodes() string                    { return r.nodes }
func (r *clusterReader) GetNodeList() []string               { return r.nodeList }
func (r *clusterReader) SetNodeList(nodes []string)          { r.nodeList = nodes }
func (r *clusterReader) SetDatabase(db types.Database)       { r.database = db }
func (r *clusterReader) GetClusterNodes() []map[string]any   { return r.clusterNodes }
func (r *clusterReader) SetClusterNodes(cn []map[string]any) { r.clusterNodes = cn }

// readCredentials returns the database, the user and the ways to log in of
// each node of the cluster.
func readCredentials(t *testing.T, cluster string) map[string]types.Database {
	t.Helper()
	r := &clusterReader{cluster: cluster, nodes: "all"}
	require.NoError(t, ReadClusterInfo(r))
	got := make(map[string]types.Database)
	for _, n := range r.clusterNodes {
		text := func(key string) string { return n[key].(string) }
		got[text("Name")] = types.Database{DBName: text("DBName"), DBUser: text("DBUser"), DBPassword: text("DBPassword"),
			SSLMode: text("SSLMode"), SSLCert: text("SSLCert"), SSLKey: text("SSLKey"), SSLRootCert: text("SSLRootCert")}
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
