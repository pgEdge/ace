# spock-diff

Compares Spock metadata across nodes.

**Usage**

```
./ace spock-diff [flags] [cluster]
```

**Arguments**

- `[cluster_name]` — Optional; overrides `default_cluster`.

**Flags**

| Flag | Alias | Description | Default |
|------|-------|-------------|---------|
| `--dbname` | `-d` | Database name |  |
| `--nodes` | `-n` | Nodes to include (comma or `all`) | `all` |
| `--output` | `-o` | Output format | `json` |
| `--quiet` | `-q` | Log only warnings and errors | `false` |
| `--debug` | `-v` | Debug logging | `false` |

**Example**

```sh
./ace spock-diff --dbname=mydatabase my-cluster
```
