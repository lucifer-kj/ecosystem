module ecosystem/job-spawner

go 1.23

require (
	ecosystem/pkg/common v0.0.0
	github.com/nats-io/nats.go v1.39.1
)

replace ecosystem/pkg/common => ../../../pkg/go/common
