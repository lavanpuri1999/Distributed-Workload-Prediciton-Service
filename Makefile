build-query-server:
	cd queryServer; rm -f logserver; go install .; go build *

run-query-server:
	make build-query-server; queryServer

build-query-client:
	cd queryClient; rm -f client; go install .; go build *

run-query-client:
	make build-query-client; queryClient

build-server:
	cd server; rm -f introducer; go install .; go build *

run-server:
	make build-server; server

build-client:
	cd client; rm -f client; go install .; go build *

run-client:
	make build-client; client

#runserver:
#	cd queryServer; go install .; go build *; go run .
#
#runclient:
#	cd queryClient; go install .; go build *; go run .