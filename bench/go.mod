module github.com/hmdsefi/tenure/bench

go 1.26.0

require (
	github.com/dgryski/go-farm v0.0.0-20240924180020-3414d57e47da
	github.com/hmdsefi/tenure v0.0.0-00010101000000-000000000000
	github.com/temporalio/ringpop-go v0.1.1
	golang.org/x/perf v0.0.0-20261117185222-4febdb082b2c
)

require (
	github.com/aclements/go-moremath v0.0.0-20210112150236-f10218a38794 // indirect
	github.com/cactus/go-statsd-client/statsd v0.0.0-20200423205355-cb0885a1018c // indirect
	github.com/sirupsen/logrus v1.0.2-0.20170726183946-abee6f9b0679 // indirect
	github.com/uber-common/bark v1.0.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
)

replace github.com/hmdsefi/tenure => ..
