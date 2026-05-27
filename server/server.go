package main

import (
	utils "gitlab.engr.illinois.edu/kk77/CS425-MP1/common"
	"gitlab.engr.illinois.edu/kk77/CS425-MP1/fileClient"
	"gitlab.engr.illinois.edu/kk77/CS425-MP1/fileServer"
	"gitlab.engr.illinois.edu/kk77/CS425-MP1/memListClient"
	"gitlab.engr.illinois.edu/kk77/CS425-MP1/memListServer"
	"os"
	"sync"
)

var wgo sync.WaitGroup

func main() {

	utils.VMID = utils.GetVMId()

	// Disk Cleanup
	os.RemoveAll("../sdfs/")
	os.MkdirAll("../sdfs", os.ModePerm)

	os.RemoveAll("../testingData/")
	os.MkdirAll("../testingData", os.ModePerm)

	os.RemoveAll("../results/")
	os.MkdirAll("../results", os.ModePerm)

	wgo.Add(1)
	go memListServer.MemListServer()
	wgo.Add(1)
	go memListClient.MemListClient()

	wgo.Add(1)
	go fileServer.FileServer()
	wgo.Add(1)
	go fileClient.FileClient(wgo)

	wgo.Wait()
}
