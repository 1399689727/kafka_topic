package topic

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"kafka_topic/logger"
	"math/rand"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"time"
)


type OpTopicInterface interface {

	// if run
	getIsRun() bool
	// plan
	old_plan() error
	new_plan() error
	write() error
	// run
	exec() error
	verify(command_shell string) (int, error)
}


func plan(op OpTopicInterface) (err error) {

	if err = op.old_plan(); err != nil {
		return err
	}
	if err = op.new_plan(); err != nil {
		return err
	}
	return op.write()
}

func OpRun(op OpTopicInterface) (err error) {

	if err = plan(op); err != nil {
		return err
	}
	if op.getIsRun() {
		if err = op.exec(); err != nil {
			return err
		}
	}
	return nil
}


type OperateTopic struct {
	Topic
	newFname			   string
	oldPP 			   	   PartitionPlan
	newPP			       PartitionPlan
	LeftBrokers            string
	ZkAddr                 string
	IsRun			       bool
	Brokers			       map[int32]*Broker
}

type PartitionAttr struct {
	Topic 	  string     `json:"topic"`
	Partition int 	     `json:"partition"`
	Replica   []int32    `json:"replicas"`
	LogDirs   []string   `json:"log_dirs"`
}

type PartitionPlan struct {
	Version    int  		   `json:"version"`
	Partitions []PartitionAttr `json:"partitions"`
}

func (op *OperateTopic)getIsRun() bool {
	return op.IsRun
}

func (op *OperateTopic)getTopicName() string {
	return op.Topic.TopicName
}

func (op *OperateTopic)exec() error {

	cmd := exec.Command("./kafka-reassign-partitions.sh",
		"--zookeeper",
		op.ZkAddr,
		"--reassignment-json-file",
		op.newFname,
		"--execute",
	)

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	err := cmd.Run()
	if err != nil {
		logger.Error("cmd.Run() failed with %s\n", err)
		return err
	}
	outStr, errStr := strings.ReplaceAll(string(stdout.Bytes()), "\n",""), string(stderr.Bytes())
	logger.Debug(fmt.Sprintf("out:\n%s\nerr:\n%s\n", outStr, errStr))
	match, err := regexp.MatchString(`There is an existing assignment running`, outStr)
	logger.Debug("Match: ", match, " Error: ", err)

	if match {
		logger.Error("There is an existing assignment running, exit..")
		return nil
	}
	tick := 5
	// time.Sleep(time.Duration(tick)*time.Second)
	for {
		in_progress_cmd := fmt.Sprintf("./kafka-reassign-partitions.sh --zookeeper %s --reassignment-json-file %s --verify|grep 'in progress'|wc -l", op.ZkAddr, op.newFname)
		is_process, err := op.verify(in_progress_cmd)
		if err != nil {
			return err
		}
		have_complete_cmd := fmt.Sprintf("./kafka-reassign-partitions.sh --zookeeper %s --reassignment-json-file %s --verify|grep 'completed successfully'|wc -l", op.ZkAddr, op.newFname)
		have_complete, err := op.verify(have_complete_cmd)
		if err != nil {
			return err
		}
		logger.Info(fmt.Sprintf("data %s is processing, sleep %d seconds. is_process: %d have_complete: %d", op.newFname, tick, is_process, have_complete))
		time.Sleep(time.Duration(tick)*time.Second)
		if is_process == 0 && have_complete > 0 {
			logger.Info(fmt.Sprintf("fname %s reassign succeed", op.newFname))
			break
		}
	}

	return nil
}

func (op *OperateTopic)verify(command_shell string) (int, error) {

	// https://blog.kowalczyk.info/article/wOYk/advanced-command-execution-in-go-with-osexec.html
	cmd := exec.Command("bash",
		"-c",
		command_shell,
	)

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	err := cmd.Run()
	if err != nil {
		logger.Error("cmd.Run() failed with %s\n", err)
		return 0, err
	}
	outStr, errStr := strings.ReplaceAll(string(stdout.Bytes()), "\n",""), string(stderr.Bytes())
	logger.Debug(fmt.Sprintf("out:\n%s\nerr:\n%s\n", outStr, errStr))
	result, _ := strconv.Atoi(outStr)
	if err != nil {
		logger.Error(err.Error())
		return 0, err
	}
	return result, nil

}

func (op *OperateTopic)old_plan() error {

	var err error
	var pp PartitionPlan

	content := fmt.Sprintf("{ \n    \"topics\": [\n        {\"topic\": \"%s\"}\n    ],\n    \"version\": 1\n}",
		op.TopicName)
	fname := fmt.Sprintf("./topic_%s.json", op.TopicName)
	f, err := os.OpenFile(fname, os.O_WRONLY|os.O_TRUNC|os.O_CREATE, 0644)
	if err != nil {
		return err
	}
	// offset
	//os.Truncate(filename, 0) //clear
	n, _ := f.Seek(0, os.SEEK_END)
	_, err = f.WriteAt([]byte(content), n)
	logger.Debug(fmt.Sprintf("write %s succeed!", fname))
	defer f.Close()

	//new_fname := fmt.Sprintf("./topic_new_%s.json", op.TopicName)
	//op.Fname = new_fname
	logger.Debug("op.LeftBrokers:", op.LeftBrokers)
	generate_cmd := fmt.Sprintf("./kafka-reassign-partitions.sh --zookeeper %s --topics-to-move-json-file %s --broker-list %s --generate", op.ZkAddr, fname, op.LeftBrokers)
    //  20230321， 发现如果只有2个brokers，而副本数量有3个，generate会报错;
    //  [lhdb@gz-vm-30-65-37 kafka_topics_f]$ ./kafka-reassign-partitions.sh --zookeeper 172.31.49.191:2181 --topics-to-move-json-file ./topic_margin-change.json --broker-list 2,1 --generate
    //	Partitions reassignment failed due to Replication factor: 3 larger than available brokers: 2.
    //	org.apache.kafka.common.errors.InvalidReplicationFactorException: Replication factor: 3 larger than available brokers: 2.

	cmd := exec.Command("bash",
		"-c",
		generate_cmd,
	)
	logger.Info("generate_cmd:", generate_cmd)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	err = cmd.Run()
	if err != nil {
		logger.Error("cmd.Run() failed with %s\n", err)
		return err
	}

	outStr, errStr := string(stdout.Bytes()), string(stderr.Bytes())
	logger.Debug(fmt.Sprintf("out:\n%s\nerr:\n%s\n", outStr, errStr))
	//logrus.Info(fmt.Sprintf("write %s succeed!", op.Fname))
	out_slice := strings.Split(outStr, "\n")
	if strings.Contains(out_slice[(len(out_slice)-3):(len(out_slice)-2)][0], "Proposed partition reassignment configuration") {
		_old_plan := out_slice[(len(out_slice)-2):(len(out_slice)-1)][0]
		logger.Debug("original_plan:", _old_plan)
		err = json.Unmarshal([]byte(_old_plan), &pp)
		if err != nil {
			return err
		}
		op.oldPP = pp
		return nil
	} else {
		return errors.New("some things go wrong, please check")
	}


}

func (op *OperateTopic)new_plan()  error {
	op.newPP = op.oldPP
	return nil
}

func (op *OperateTopic)write() error {

	//fmt.Println(pp.Version, pp.Partitions)
	content_byte, err := json.Marshal(op.newPP)
	op.newFname = fmt.Sprintf("./topic_new_%s.json", op.TopicName)
	f, err := os.OpenFile(op.newFname, os.O_WRONLY|os.O_TRUNC|os.O_CREATE, 0644)
	if err != nil {
		return err
	}
	defer f.Close()
	n, _ := f.Seek(0, os.SEEK_END)
	_, err = f.WriteAt(content_byte, n)
	if err != nil {
		return err
	}
	logger.Debug(fmt.Sprintf("write %s succeed!", op.newFname))
	return nil
}

func rf_getNStr(input_a []string, cnt int) []string {

	rand.Seed(time.Now().UnixNano())
	expSlice := input_a
	rand.Shuffle(len(expSlice), func(i, j int){
		expSlice[i], expSlice[j] = expSlice[j], expSlice[i]
	})

	return 	expSlice[0:cnt]
}

func rf_getN(input_a []int32, cnt int) []int32 {

	rand.Seed(time.Now().UnixNano())
	expSlice := input_a
	rand.Shuffle(len(expSlice), func(i, j int){
		expSlice[i], expSlice[j] = expSlice[j], expSlice[i]
	})

	return 	expSlice[0:cnt]
}
