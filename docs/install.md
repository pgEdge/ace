# Installing ACE

ACE supports Linux and macOS only. It does not build on Windows. On a
Windows host, run ACE in WSL or in the container image. Keep its output
directory on the Linux file system, not on a Windows drive: ACE protects
reports with POSIX file modes, and Windows drives do not keep them.

Reports written by earlier Windows builds keep their Windows ACLs, even
after you move ACE to WSL. Other local users may be able to read the
table rows in them. Delete these reports, or restrict their ACLs by hand.

## Requirements

ACE needs PostgreSQL 15 or later on every node of the cluster. ACE does not check the server version when it connects. On an older server, a command can fail with an SQL error in the middle of a run, or report differences that do not exist.

## Choosing an Installation Method

Choose the option that fits your environment:

- Download a release tarball
- Build from source with Go
- Run the published container image

## Download a release tarball

Download the archive of the latest release for your platform and install the `ace` binary from it. Set `OS` to `Linux` or `Darwin` (macOS), and `ARCH` to `x86_64` or `arm64`:

```sh
OS=Linux
ARCH=x86_64

DIR=$(mktemp -d) &&
  curl -fsSL "https://github.com/pgEdge/ace/releases/latest/download/ace_${OS}_${ARCH}.tar.gz" -o "$DIR/ace.tgz" &&
  tar -xzf "$DIR/ace.tgz" -C "$DIR" --strip-components=1 &&
  sudo install -m 0755 "$DIR/ace" /usr/local/bin/ace &&
  rm -rf "$DIR"
```

## Build from source

Requires Go 1.26.10+. No CGO or system SQLite libraries needed — the project uses a pure-Go SQLite driver.

Run the commands in a directory that has no `ace` subdirectory. Replace `v3.0.0` with the tag of the latest release from GitHub Releases:

```sh
git clone --branch v3.0.0 https://github.com/pgEdge/ace.git &&
  cd ace &&
  go build -o ace ./cmd/ace &&
  sudo install -m 0755 ace /usr/local/bin/ace
```

Do not use `go install github.com/pgedge/ace/cmd/ace@latest`: it installs an old 1.x release.

## Run with Docker/Podman

Use the published multi-arch image (amd64/arm64):

```sh
docker run --rm -it ghcr.io/pgedge/ace:latest --help
```

For real use, mount your configs and workspace; see [Running ACE with Docker](./docker.md) for full examples (ephemeral runs, API server, scheduler).

## After install: bootstrap config

Generate starter configs (if you don’t have them yet):

```sh
ace config init --path ./ace.yaml
ace cluster init --path ./pg_service.conf
```

Edit both files for your clusters/nodes before running commands.
