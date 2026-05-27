# CS 425 MP3

## For MP4


## Prerequisites

- Ensure you have Go installed in all the Virtual Machines (VMs) or your local machine. You can follow the instructions [here](https://golang.org/doc/install) to install Go.
`go version` should return the version of Go installed on your machine.

- Ensure proto compilers are installed. You can follow the instructions [here](https://grpc.io/docs/protoc-installation/) to install the proto compilers.
`protoc --version` will fetch proto compiler version installed on your machine.
- Add an `.env file` with the `VM_ID=<fill in VM_ID>` for each corresponding VM for identifying the VMs in the network.
- Clone the repository in all the VMs or your local machine.
- Ensure you have python installed along with `pipenv`. You can follow the instructions [here](https://pipenv.pypa.io/en/latest/install/#installing-pipenv) 
to install `pipenv`.
- Go to `cd IDunnoService` and run `pipenv install --dev` to install the dependencies for the image prediction service. 
This is a one time step, and you can skip this step if you have already installed pipenv and its dependencies.

## Getting Started
- Proceed to the root of the project directory and run the following commands to start the server and client.

### How to run

To run the Go server, run the following command in the root of the project for all the VMs.

```bash
- cd server
- go run .
```
- This will start each servent (server +client) and is succesfully a member of the group


To run the IDunnoService for model prediction, run the following command in the root of the project for all the VMs.

```bash
- cd IDunnoService
- pipenv run python3 server.py
```
Keep this server on for the entire duration of a run for each of the VMs.

## Testing

In this project we have created a test file for the server and client for the querying functionality. To run the tests,
- Run `cd queryServer` and then `go test -v` to run the tests for the server.