module github.com/bnema/nefertty

go 1.26

require (
	github.com/bnema/neferwl v0.0.0
	github.com/creack/pty v1.1.24
	github.com/moby/sys/user v0.4.0
	github.com/stretchr/testify v1.11.1
	go.etcd.io/bbolt v1.5.0
	golang.org/x/sys v0.45.0
	google.golang.org/protobuf v1.36.11
)

require (
	github.com/davecgh/go-spew v1.1.1 // indirect
	github.com/pmezard/go-difflib v1.0.0 // indirect
	github.com/stretchr/objx v0.5.2 // indirect
	gopkg.in/yaml.v3 v3.0.1 // indirect
)

replace github.com/bnema/neferwl => ../neferwl
