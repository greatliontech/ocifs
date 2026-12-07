module github.com/greatliontech/ocifs/mount

go 1.27.4

require (
	github.com/ebitengine/purego v0.10.1
	github.com/google/go-containerregistry v0.22.0
	github.com/greatliontech/fskit-go v0.0.0-20260620205607-69c8738759fc
	github.com/greatliontech/ocifs v0.13.1
	github.com/greatliontech/oslock v0.1.0
	github.com/greatliontech/projfs-go v0.0.0-20260525064235-9bffba15968f
	github.com/hanwen/go-fuse/v2 v2.12.1
	github.com/spf13/cobra v1.10.2
	golang.org/x/sys v0.48.0
	pgregory.net/rapid v1.3.0
)

replace (
	github.com/greatliontech/ocifs => ..
	github.com/greatliontech/oslock => ../../oslock
	github.com/greatliontech/pando => ../../pando
)

require (
	github.com/Microsoft/go-winio v0.6.2 // indirect
	github.com/docker/cli v29.7.2+incompatible // indirect
	github.com/docker/docker-credential-helpers v0.9.3 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/greatliontech/hamt v0.1.2 // indirect
	github.com/greatliontech/pando v0.1.1 // indirect
	github.com/greatliontech/xaes v0.1.0 // indirect
	github.com/inconshreveable/mousetrap v1.1.0 // indirect
	github.com/klauspost/compress v1.19.2 // indirect
	github.com/klauspost/cpuid/v2 v2.2.10 // indirect
	github.com/opencontainers/go-digest v1.0.0 // indirect
	github.com/opencontainers/image-spec v1.1.1 // indirect
	github.com/sirupsen/logrus v1.9.4 // indirect
	github.com/spf13/pflag v1.0.10 // indirect
	github.com/zeebo/xxh3 v1.1.0 // indirect
	golang.org/x/sync v0.22.0 // indirect
)
