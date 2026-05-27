package common

import (
	"bytes"
	"fmt"
	"github.com/joho/godotenv"
	"github.com/montanaflynn/stats"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"
)

var MembershipList []string
var SuccessorList map[string]bool
var LocalTimerList map[string][]string
var InceptionQueryRates []float32
var ResnetQueryRates []float32
var InceptionQueryTimes []float32
var ResnetQueryTimes []float32
var TotalInceptionJobsList [][]string
var TotalResnetJobsList [][]string

const INCEPTION = "INCEPTION"
const RESNET = "RESNET"
const IntroducerAddr = "fa22-cs425-5903.cs.illinois.edu"

// var CoordinatorVMMap map[string][]string   // {  vm1: ["l.txt", "k.txt"]}
var CoordinatorFileMap = make(map[string][]string) // {  l.txt: ["vm1", "vm2"], k.txt: ["vm1", "vm2"]}
var JobsMap = make(map[string][][]string)          // {  "INCEPTION": [["a.txt", "b.txt"], ["c.txt", "d.txt"]],   }
var VMJobsMap = make(map[string][]string)          // {  "INCEPTION":[], "RESNET":[]  }

const ByteSize = 1024 * 24 // 12 KB
const K = 4

var INCEPTION_BATCH_SIZE = 10
var RESNET_BATCH_SIZE = 10

const (
	Join             string = "1"
	Ping                    = "2"
	AddNodeToList           = "3"
	RemoveNodeUpdate        = "4"
)

var ServerList = [10]string{
	"fa22-cs425-5901.cs.illinois.edu",
	"fa22-cs425-5902.cs.illinois.edu",
	"fa22-cs425-5903.cs.illinois.edu",
	"fa22-cs425-5904.cs.illinois.edu",
	"fa22-cs425-5905.cs.illinois.edu",
	"fa22-cs425-5906.cs.illinois.edu",
	"fa22-cs425-5907.cs.illinois.edu",
	"fa22-cs425-5908.cs.illinois.edu",
	"fa22-cs425-5909.cs.illinois.edu",
	"fa22-cs425-5910.cs.illinois.edu",
}

var FailureTime time.Time
var HasFailed = false

var NonCoordinatorFailure time.Time
var NonCoordinatorFailureTime = false

func GetVMId() string {
	err := godotenv.Load(".env")
	if err != nil {
		fmt.Println("Unable to load any .env file")
	}
	//vmId := os.Getenv("VM_ID")
	vmAddress := os.Getenv("VM_ID")

	return vmAddress
}

func getVMIdFromServer(serverid string) string {
	serverIdList := strings.Split(serverid, "_")
	return serverIdList[0]
}

func getVMTimetsampFromServer(serverid string) string {
	serverIdList := strings.Split(serverid, "_")
	return serverIdList[1]
}

var VMID string

func UpdateSuccessors() {
	// TODO: Handle case where VM IP addresses are used instead of VM IDs (numbers)
	memberLength := len(MembershipList)
	pingSet := make(map[string]bool)
	if memberLength < 2 {
		fmt.Printf("Not enough members to ping")
	}
	if memberLength == 2 {
		for _, member := range MembershipList {
			if !strings.Contains(member, GetVMId()) {
				pingSet[member] = true
			}
		}
	} else {
		k := K
		if memberLength <= 4 {
			k = memberLength - 1
		}

		var vmIndex int
		for currentIndex, member := range MembershipList {
			if strings.Contains(member, GetVMId()) {
				vmIndex = currentIndex
			}
		}

		for i := 1; i <= k; i++ {
			pingNodeIndex := (vmIndex + i) % memberLength
			pingSet[MembershipList[pingNodeIndex]] = true
		}
	}
	fmt.Printf("Servers to ping: %v\n", pingSet)
	timeSet := make(map[string][]string)
	for member, _ := range pingSet {
		timeSet[member] = []string{}
	}
	LocalTimerList = timeSet
	SuccessorList = pingSet
}

func GetMembershipListBytes() []byte {
	var membershipListBytes []byte
	for _, member := range MembershipList {
		membershipListBytes = append(membershipListBytes, []byte(member+";")...)
	}
	// fmt.Printf("Membership list string %v\n", string(membershipListBytes))
	return membershipListBytes
}

func GetCoordinator() string {
	return MembershipList[0]
}

func GetBackupCoordinator() string {
	return MembershipList[1]
}

func RegisterMembersFromResponse(response []byte) {
	res := bytes.NewBuffer(response).String()
	members := strings.Split(res, ";")
	for j := 0; j < len(members)-1; j++ {
		isNewMember := true
		for _, existingMember := range MembershipList {
			if AreEqualMembers(members[j], existingMember) { //TODO check if timestamp
				isNewMember = false
			}
		}
		if isNewMember {
			fmt.Println("New member being added", members[j])
			MembershipList = append(MembershipList, members[j])
		}
	}

	newFile, err := os.Create("../logs/memList.log")
	if err != nil {
		fmt.Println(err)
	} else {
		defer newFile.Close()
		for _, member := range MembershipList {
			_, err2 := newFile.Write([]byte(member + "\n"))
			if err != nil {
				fmt.Println(err2)
			}
		}
	}

	sort.Strings(MembershipList)
}

func RemoveFaultyNode(server string) {
	var newMembershipList []string
	for _, member := range MembershipList {
		if !AreEqualMembers(member, server) {
			newMembershipList = append(newMembershipList, member)
		}
	}
	sort.Strings(newMembershipList)
	MembershipList = newMembershipList
}

func IsMemberPresent(server string) bool {
	for _, member := range MembershipList {
		if AreEqualMembers(member, server) {
			return true
		}
	}
	return false
}

func CheckIfSuccessor(response []byte) bool {
	res := bytes.NewBuffer(response).String()
	memberList := strings.Split(res, ";")

	isSuccessor := false
	sort.Strings(memberList)
	var newMember string
	memberMap := map[string]int{}
	for _, member := range memberList {
		memberMap[member] = 1
	}
	for _, member := range MembershipList {
		memberMap[member] = memberMap[member] + 1
	}
	for key, val := range memberMap {
		if val == 1 {
			newMember = key
		}
	}
	var currentNodeIndex int
	for index, member := range memberList {
		if strings.Contains(member, GetVMId()) {
			currentNodeIndex = index
		}
	}

	var newMemberIndex int
	for index, member := range memberList {
		if AreEqualMembers(newMember, member) {
			newMemberIndex = index
		}
	}
	k := K
	if len(memberList) <= 4 {
		k = len(memberList) - 1
	}
	for i := 1; i <= k; i++ {
		validIndex := (newMemberIndex + i) % len(memberList)
		if validIndex == currentNodeIndex {
			isSuccessor = true
		}
	}
	return isSuccessor
}

func IsNodeAlreadyPresent(response []byte) bool {
	res := bytes.NewBuffer(response).String()
	memberList := strings.Split(res, ";")

	isNodePresent := false
	sort.Strings(memberList)
	var newMember string
	memberMap := map[string]int{}
	for _, member := range memberList {
		memberMap[member] = 1
	}
	for _, member := range MembershipList {
		memberMap[member] = memberMap[member] + 1
	}
	for key, val := range memberMap {
		if val == 1 {
			newMember = key
		}
	}

	for _, member := range MembershipList {
		if AreEqualMembers(member, newMember) {
			isNodePresent = true
		}
	}
	return isNodePresent
}

func AreEqualMembers(member1 string, member2 string) bool {
	member1 = strings.Split(member1, "_")[0]
	member2 = strings.Split(member2, "_")[0]
	return member1 == member2
}

// This will return the starting index of the VM in the membership list where the files need to be stored
// If hash(file) returns 9, then the file will correspond to the 9,10,1,2 VMs in the membership list
func hash(data string) int {
	var hash int
	for _, b := range data {
		hash += int(b) / 2
	}

	return hash % 10
}

func GetNextAliveVMs(hash int) []string {
	currentIndex := hash
	var nextVMs []string
	//fmt.Println("Current index", currentIndex)
	for len(nextVMs) < 4 {
		if IsMemberPresent(ServerList[currentIndex]) {
			nextVMs = append(nextVMs, ServerList[currentIndex])
		}
		currentIndex = (currentIndex + 1) % 10
	}
	return nextVMs
}

func GetUDPMemberFromTimestampedMember(timestampedMember string) string {
	return strings.Split(timestampedMember, "_")[0] + ":1234"
}

func GetGRPCMemberFromTimestampedMember(timestampedMember string) string {
	return strings.Split(timestampedMember, "_")[0] + ":5001"
}

func GetMemberFromTimestampedMember(timestampedMember string) string {
	return strings.Split(timestampedMember, "_")[0]
}

func GetReplicaTargets(fileName string) []string {
	pos := hash(fileName)
	nextAliveVMs := GetNextAliveVMs(pos)

	return nextAliveVMs
}

func GetFileNameFromUnversionedFile(unversionedFile string) string {
	return strings.Split(unversionedFile, ".")[0]
}

func GetFileName(fileName string) string {
	return strings.Split(fileName, "_v")[0]
}

func GetFileVersion(fileName string) int {
	checkFileName := GetFileNameFromUnversionedFile(fileName)
	version, _ := strconv.Atoi(strings.Split(checkFileName, "_v")[1])
	return version
}

func GetFileExtension(fileName string) string {
	return strings.Split(fileName, ".")[1]
}

func UpdateCoordinatorFileMap(fileName string, replicaAddrs []string) {
	CoordinatorFileMap[fileName] = replicaAddrs
}

func IsVMInCoordinatorFileMap(vm string) bool {
	for _, vms := range CoordinatorFileMap {
		for _, vmInMap := range vms {
			if AreEqualMembers(vm, vmInMap) {
				return true
			}
		}
	}
	return false
}

func GetFileNamesFromVM(vm string) []string {
	var files []string
	fmt.Println("CoordinatorFileMap", CoordinatorFileMap)
	for fileName, replicaAddrs := range CoordinatorFileMap {
		for _, replicaAddr := range replicaAddrs {
			if AreEqualMembers(vm, replicaAddr) {
				files = append(files, fileName)
				fmt.Println("File name", fileName)
			}
		}
	}
	return files
}

func Contains(elt string, array []string) bool {
	for _, item := range array {
		if item == elt {
			return true
		}
	}
	return false
}

func ContainsVMInList(vm string, array []string) bool {
	for _, item := range array {
		if AreEqualMembers(vm, item) {
			return true
		}
	}
	return false
}

func FindVMId() string {
	for _, member := range MembershipList {
		if AreEqualMembers(GetVMId(), member) {
			return member
			break
		}
	}
	return GetVMId()
}

func CalculateAvgSpeed(SpeedList []float32) float32 {
	var sum float32
	for _, speed := range SpeedList {
		sum = sum + speed
	}
	return sum / float32(len(SpeedList))
}

func CalculateAvgSpeedPerQuery(SpeedList []float32, batchLength int) float32 {
	var sum float32
	for _, speed := range SpeedList {
		sum = sum + speed
	}
	return (sum / float32(len(SpeedList))) / float32(batchLength)
}

func CalculateMedianSpeed(SpeedList []float32, batchLength int) float32 {
	sort.Slice(SpeedList, func(i, j int) bool {
		return SpeedList[i] < SpeedList[j]
	})
	return SpeedList[len(SpeedList)/2] / float32(batchLength)
}

func CalculateStdDevSpeed(SpeedList []float32, batchLength int) float32 {
	answer, _ := stats.StandardDeviation(make_float64_slice(SpeedList, batchLength))
	return float32(answer)
}

func Calculate90PercentileSpeed(SpeedList []float32, batchLength int) float32 {
	answer, _ := stats.Percentile(make_float64_slice(SpeedList, batchLength), 90)
	return float32(answer)
}

func Calculate95PercentileSpeed(SpeedList []float32, batchLength int) float32 {
	answer, _ := stats.Percentile(make_float64_slice(SpeedList, batchLength), 95)
	return float32(answer)
}

func Calculate99PercentileSpeed(SpeedList []float32, batchLength int) float32 {
	answer, _ := stats.Percentile(make_float64_slice(SpeedList, batchLength), 99)
	return float32(answer)
}

func TotalInceptionQueryCount() int {
	return len(InceptionQueryTimes) * INCEPTION_BATCH_SIZE
}

func TotalResnetQueryCount() int {
	return len(ResnetQueryTimes) * RESNET_BATCH_SIZE
}

func make_float64_slice(slice []float32, batchLength int) []float64 {
	result := make([]float64, len(slice))
	for i, v := range slice {
		result[i] = float64(v) / float64(batchLength)
	}
	return result
}

func PackList(list [][]string) []string {
	var packedList []string
	for _, item := range list {
		packedList = append(packedList, strings.Join(item, ";"))
	}
	return packedList
}

func UnpackList(list []string) [][]string {
	var unPackedList [][]string
	for _, item := range list {
		tempList := strings.Split(item, ";")
		unPackedList = append(unPackedList, tempList)
	}
	return unPackedList
}
