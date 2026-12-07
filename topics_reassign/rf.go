package topics_reassign

import (
	"errors"
	"kafka_topic/logger"
	"kafka_topic/topic"
	"kafka_topic/topics"
	"strconv"
	"strings"

	"github.com/Shopify/sarama"
)

// 先确定哪些topic需要改副本数量，指定brokers数量，最后调用partition-reassign
type OperateRFs struct {
	OperateBrokers
	AllMatchTP map[string]*topic.Topic // 所有topics里匹配的topics
	Brokers    map[int32]*topic.Broker
	NewRF      int16
}

func (rf *OperateRFs) AnalyzeInputTopics() error {

	var err error
	// 1, 先找出来所有不匹配rf的topics AllMatchTP
	// 2, 进一步过滤想调整的topics
	// 3，想调整的topics的replicas是否满足rf
	if err := rf.GetAllTopics(); err != nil {
		return err
	}
	// 1, 获取所有不满足rf的topics
	all_modify_topics_m := map[string]*topic.Topic{}
	for t, attr := range rf.AllTP {
		if attr.ReplicationFactor != rf.NewRF {
			all_modify_topics_m[t] = attr
		}
	}
	// 2, 替换ATP为所有等待修改的topics;
	rf.AllMatchTP = all_modify_topics_m
	//rf.AllTP = all_modify_topics_m
	rf.ExistTP = topics.FuzzySearch(rf.InputTopicStr, rf.AllMatchTP)
	logger.Info("noExistTopics:", rf.NotExistTP)
	logger.Info("ExistTP:", rf.ExistTP)

	PlanDropTopics := map[string]topic.OpTopicInterface{}
	for t, attr := range rf.ExistTP {
		op := &topic.OperateTopicRF{}
		op.Topic = *attr
		op.ZkAddr = rf.ZkAddr
		op.IsRun = rf.IsRun
		op.LeftBrokers = rf.LeftBrokers
		op.NewRF = rf.NewRF
		op.Brokers = rf.Brokers
		PlanDropTopics[t] = op
	}
	//logrus.Info("PlanMoveTopics:", _plan_modify_topics)
	rf.PlanMoveTopics = PlanDropTopics

	if err = rf.GetPrint(); err != nil {
		return err
	}

	return nil
}

func (rf *OperateRFs) AnalyzeBroker() error {

	var err error
	rf.Brokers, err = rf.GetAllBrokers()
	if err != nil {
		return err
	}
	// 所有的brokers都可用；
	left_brokers := []string{}
	for b, _ := range rf.Brokers {
		left_brokers = append(left_brokers, strconv.Itoa(int(b)))
	}
	rf.LeftBrokers = strings.Join(left_brokers, ",")

	return nil
}

func ModifyRfRun(kafka_servers string, zookeeper_servers string, in_topics string, new_rf_or_new_leaderRack string, is_run bool) error {

	// rf:3|leader_rack:1
	specific_key := strings.Split(new_rf_or_new_leaderRack, ":")[0]
	_specific_val := strings.Split(new_rf_or_new_leaderRack, ":")[1]

	var err error
	servers := strings.Split(kafka_servers, ",")
	AD, err := sarama.NewClusterAdmin(servers, nil)
	if err != nil {
		return err
	}
	defer AD.Close()

	if specific_key == "rf" {

		op := &OperateRFs{}
		op.AD = AD
		specific_val, err := strconv.Atoi(_specific_val)
		if err != nil {
			return err
		}
		new_specific_val := int16(specific_val)

		if new_specific_val < 2 {
			return errors.New("new_rf must at least 2")
		}

		op.ZkAddr = zookeeper_servers
		op.IsRun = is_run
		op.NewRF = new_specific_val
		op.InputTopicStr = in_topics

		if err = Run(op); err != nil {
			return err
		}

	} else {
		return errors.New("not support key: " + specific_key)
	}
	return nil
}
