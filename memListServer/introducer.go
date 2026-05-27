package memListServer

import (
	"bufio"
	"fmt"
	utils "gitlab.engr.illinois.edu/kk77/CS425-MP1/common"
	"os"
	"sort"
	"strconv"
	"time"
)

func initiateMembershipList() []string {
	now := time.Now().Unix()
	nowString := strconv.FormatInt(now, 10)
	// Added log file as well, in case we want to change the data strucutre we are referring to for mem List
	file, err := os.Create("../logs/memList.log")
	if err != nil {
		fmt.Println(err)
	}
	defer file.Close()
	_, err2 := file.Write([]byte(utils.VMID + "_" + nowString + "\n"))
	if err != nil {
		fmt.Println(err2)
	}
	// End of file append
	fmt.Println("New node msg: ", utils.VMID+"_"+nowString)
	return []string{utils.VMID + "_" + nowString}
}

func addMemberToList(newNodeMsg string, messageLength int) []string {
	newMember := newNodeMsg[2:messageLength]

	// Added file update when new member joins
	file, err := os.Open("../logs/memList.log")
	if !os.IsNotExist(err) {
		// Scan the file line by line and construct a list of matched lines
		scanner := bufio.NewScanner(file)
		var memListArray []string
		isNewMember := true
		for scanner.Scan() {
			line := scanner.Text()
			if line == newMember {
				isNewMember = false
				fmt.Println("Member already exists in the list")
			}
			memListArray = append(memListArray, line)
		}
		if isNewMember {
			memListArray = append(memListArray, newMember)
		}
		sort.Strings(memListArray)
		newFile, err := os.Create("../logs/memList.log")
		if err != nil {
			fmt.Println(err)
		}
		defer newFile.Close()
		for _, member := range memListArray {
			_, err2 := newFile.Write([]byte(member + "\n"))
			if err != nil {
				fmt.Println(err2)
			}
		}
		// End of file update
	}
	defer file.Close()

	for _, member := range utils.MembershipList {
		if utils.AreEqualMembers(newMember, member) {
			fmt.Println("Member already exists in the list")
			return utils.MembershipList
		}
	}
	fmt.Println("New node msg: ", newMember)
	now := time.Now().Unix()
	nowString := strconv.FormatInt(now, 10)
	newMemberWithTimestamp := newMember + "_" + nowString
	utils.MembershipList = append([]string{newMemberWithTimestamp}, utils.MembershipList...)
	fmt.Println("New member being added", newMemberWithTimestamp)
	sort.Strings(utils.MembershipList)
	fmt.Println(utils.MembershipList)
	return utils.MembershipList
}
