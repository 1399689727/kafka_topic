package topics_reassign

import (
	"fmt"
	"github.com/Shopify/sarama"
	"kafka_topic/prettyjson"
	"kafka_topic/topic"
	"kafka_topic/topics"
	"strings"
)


func QueryBrokersRun(kafka_servers string) error {

	var err error
	servers := strings.Split(kafka_servers, ",")
	ts := &OperateBrokers{}
	ts.AD, err = sarama.NewClusterAdmin(servers, nil)
	if err != nil {
		return err
	}
	defer ts.AD.Close()

	brokers, err := ts.GetAllBrokers()
	if err != nil {
		return err
	}
	// print
	f := prettyjson.NewFormatter()
	f.Indent = 0
	f.Newline = ""
	for _, v := range brokers {
		s, _ := f.Marshal(v)
		fmt.Println(string(s))
	}
	return nil
}


type OpBrokerInterface interface {

	AnalyzeBroker() error
	AnalyzeInputTopics() error
	getLeftBrokers() 	string
	getPlanMoveTopics() map[string]topic.OpTopicInterface
}

func Run(op OpBrokerInterface) (err error) {

	// 从所有topics找需要迁移的topics；
	if err = op.AnalyzeBroker(); err != nil {
		return
	}
	if err = op.AnalyzeInputTopics(); err != nil {
		return
	}
	fmt.Println(fmt.Sprintf("AvailableBrokers: %s, AffectedTopics: %v", op.getLeftBrokers(), op.getPlanMoveTopics()))

	for _, t := range op.getPlanMoveTopics() {

		if err = topic.OpRun(t); err != nil {
			return
		}
	}

	return nil
}


type OperateBrokers struct {
	topics.OpTopics
	LeftBrokers            string								  // 剩余的brokers
	PlanMoveTopics	       map[string]topic.OpTopicInterface      // 需要迁移的topics
	ZkAddr                 string
}

func (dts *OperateBrokers)AnalyzeBroker() error {
	return nil
}

func (ts *OperateBrokers)AnalyzeInputTopics() error {
	return nil
}

func (dts *OperateBrokers)getLeftBrokers() string {

	return dts.LeftBrokers
}

func (ts *OperateBrokers)getPlanMoveTopics() map[string]topic.OpTopicInterface {

	return ts.PlanMoveTopics
}

func (ts *OperateBrokers)GetAllBrokers() (brokers map[int32]*topic.Broker, err error) {

	_brokers, _, err := ts.AD.DescribeCluster()
	brokers = make(map[int32]*topic.Broker)
	for _, x := range _brokers {
		b := &topic.Broker{}
		b.BrokerID = x.ID()
		b.Rack = x.Rack()
		b.Addr = x.Addr()
		brokers[b.BrokerID] = b
	}
	return brokers, err
}

func (dts *OperateBrokers)GetIsRun() bool {

	return dts.IsRun
}

func isMove(t *topic.Topic, delete_brokers map[int32]bool, left_brokers string) bool {

	// DeleteBrokers：
	// 已经存在的broker true
	// 不存在的broker，但是发现topic里面存在不存在的broker，需要修复
	left_brokers_slice := strings.Split(left_brokers, ",")

	for _, pattr := range t.PMs {
		for _, r := range pattr.Replicas {
			_, ok := delete_brokers[r]
			if ok {
				// 20230214: 排除rf数据量比所有剩下brokers数量大的情况，这种情况生成文件会报错；
				if int(t.ReplicationFactor) <= len(left_brokers_slice) {
					return true
				}
			}
		}
	}
	return false
}
