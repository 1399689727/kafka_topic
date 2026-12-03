package topics

import (
	"errors"
	"fmt"
	"github.com/Shopify/sarama"
	"kafka_topic/logger"
	"kafka_topic/topic"
	"sort"
	"strconv"
	"strings"
)


type OpTopicsInterface interface {

	// if run
	GetIsRun() bool
	// analyze
	AnalyzeInputTopics() error
	// run
	Operate() error
}

func Run(ts OpTopicsInterface) (err error) {

	if err = ts.AnalyzeInputTopics(); err != nil {
		return err
	}
	if ts.GetIsRun() {
		if err = ts.Operate(); err != nil {
			return err
		}
	}
	return nil
}


type OpTopics struct {
	Topics
	IsRun 				bool
}

func (ts *OpTopics)GetIsRun() bool {
	return ts.IsRun
}

// 当增加、删除topics的时候不能支持fuzzy search
func (ts *OpTopics)AnalyzeInputTopics() error {

	var err error
	if err = ts.GetAllTopics(); err != nil {
		return err
	}

	exist_topic := map[string]*topic.Topic{}
	noexist_topic := []string{}

	for _, t := range strings.Split(ts.InputTopicStr, ",") {

		if attr, ok := ts.AllTP[t]; ok {
			exist_topic[t] = attr
		} else  {
			noexist_topic = append(noexist_topic, t)
		}
	}

	sort.Strings(noexist_topic)
	ts.NotExistTP = noexist_topic
	ts.ExistTP = exist_topic
	logger.Info("noExistTopics:", ts.NotExistTP)

	if err = ts.GetPrint(); err != nil {
		return err
	}
	return nil
}

func (ts *OpTopics)Operate() error {
	return nil
}


type DropTopics struct {
	OpTopics
	PlanDropTopics 	    map[string]*topic.Topic
}

func (ts *DropTopics)Operate() error {

	var err error
	ts.PlanDropTopics = ts.ExistTP

	if !ts.GetIsRun() {
		logger.Info("fake run..")
		return nil
	}
	if len(ts.PlanDropTopics) == 0 {
		logger.Error("topics not exist.")
		return err
	}
	logger.Info("real drop topics..")
	for topic, _  := range ts.PlanDropTopics {
		//logger.Debug(topic)
		err := ts.AD.DeleteTopic(topic)
		if err != nil {
			if strings.Contains(err.Error(), "kafka server: Topic with this name not exists") {
				logger.Info(err)
				return nil
			} else {
				logger.Info(err)
				return err
			}
		} else {
			logger.Info(fmt.Sprintf("drop topic %s success", topic))
		}
	}
	return nil
}


func DropTopicsRun(kafka_servers string, drop_topics string, is_run bool) error {

	var err error
	ot := &DropTopics{}

	servers := strings.Split(kafka_servers, ",")
	ot.AD, err = sarama.NewClusterAdmin(servers, nil)
	if err != nil {
		return err
	}
	defer ot.AD.Close()
	ot.InputTopicStr = drop_topics
	ot.IsRun = is_run

	return Run(ot)
}

type CreateTopics struct {
	OpTopics
	PlanCreateTopics 	[]string
	CreateNumPartitions int32
	CreateReplicaFactor int16
}

func (ts *CreateTopics)Operate() error {


	if !ts.IsRun {
		logger.Info("fake run..")
		return nil
	}
	ts.PlanCreateTopics = ts.NotExistTP
	d := &sarama.TopicDetail{}
	d.NumPartitions = ts.CreateNumPartitions
	d.ReplicationFactor = ts.CreateReplicaFactor
	for _, topic  := range ts.PlanCreateTopics {

		err := ts.AD.CreateTopic(topic, d, false)
		if err != nil {
			if strings.Contains(err.Error(), "kafka server: Topic with this name already exists") {
				logger.Info(err)
				return nil
			} else {
				logger.Info(err)
				return err
			}
		}
	}
	return nil
}

func CreateTopicsRun(kafka_servers string, create_topics string, create_num_partition int32, create_replica_factor int16, is_run bool) error {

	var err error
	ot := &CreateTopics{}

	servers := strings.Split(kafka_servers, ",")
	ot.AD, err = sarama.NewClusterAdmin(servers, nil)
	if err != nil {
		return err
	}
	defer ot.AD.Close()

	ot.CreateNumPartitions = create_num_partition
	ot.CreateReplicaFactor = create_replica_factor
	ot.InputTopicStr = create_topics
	ot.IsRun = is_run
	return Run(ot)

}

type ModifyTopics struct {
	OpTopics
	PlanModiTopics      map[string]*topic.Topic
	AttrKey				string
	AttrVal				string
}

func (ts *ModifyTopics)Operate() error {

	if !ts.GetIsRun() {
		logger.Info("fake run..")
		return nil
	}
	ts.PlanModiTopics = ts.ExistTP

	if ts.AttrKey == "partition" {

		num_partition, err := strconv.ParseInt(ts.AttrVal, 10, 64)
		if err != nil {
			return err
		}
		num_partition_int32 := int32(num_partition)
		for topic, _ := range ts.PlanModiTopics {
			if err = ts.AD.CreatePartitions(topic, num_partition_int32, nil, false); err != nil {
				return err
			}
		}

	} else if ts.AttrKey == "retention_ms" {

		var value string
		entries := make(map[string]*string)
		value = ts.AttrVal
		entries["retention.ms"] = &value
		for topic, _ := range ts.PlanModiTopics {
			if err := ts.AD.AlterConfig(sarama.TopicResource, topic, entries, false); err != nil {
				return err
			}
		}
	} else {
		return errors.New("only support modify partition num and retention_ms")
	}
	return nil

}

func ModifyTopicsRun(kafka_servers string, modify_topics string, modify_topic_attr string, is_run bool) error {

	var err error
	servers := strings.Split(kafka_servers, ",")
	ot := &ModifyTopics{}
	ot.AD, err = sarama.NewClusterAdmin(servers, nil)
	if err != nil {
		return err
	}
	ot.AttrKey = strings.Split(modify_topic_attr, ":")[0]
	ot.AttrVal = strings.Split(modify_topic_attr, ":")[1]

	ot.IsRun = is_run
	ot.InputTopicStr = modify_topics
	defer ot.AD.Close()
	return Run(ot)

}
