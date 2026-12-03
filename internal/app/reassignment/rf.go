// Package reassignment 编排 topic 副本因子调整。
package reassignment

import (
	"errors"
	"kafka_topic/internal/app/ports"
	"kafka_topic/internal/app/topics"
	"kafka_topic/internal/domain/topic"
	"kafka_topic/internal/platform/logger"
	"kafka_topic/internal/platform/matching"
	"sort"
	"strconv"
	"strings"
)

// OperateRFs 保存 RF 调整所需的 broker、topic 和目标副本因子。
type OperateRFs struct {
	OperateBrokers
	AllMatchTP map[string]*topic.Topic // 所有匹配的topics
	Brokers    map[int32]*topic.Broker
	NewRF      int16
}

// AnalyzeInputTopics 筛选 RF 不同于目标值的 topics 并构造调整计划。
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
	rf.ExistTP, err = topics.FuzzySearch(rf.InputTopicStr, rf.AllMatchTP)
	if err != nil {
		return err
	}
	logger.Info("noExistTopics:", rf.NotExistTP)
	logger.Info("ExistTP:", rf.ExistTP)

	PlanDropTopics := map[string]OpTopicInterface{}
	for t, attr := range rf.ExistTP {
		op := &OperateTopicRF{}
		op.Topic = *attr
		op.ZkAddr = rf.ZkAddr
		op.IsRun = rf.IsRun
		op.LeftBrokers = rf.LeftBrokers
		op.NewRF = rf.NewRF
		op.Brokers = rf.Brokers
		op.IO = rf.IO
		PlanDropTopics[t] = op
	}
	//logrus.Info("PlanMoveTopics:", _plan_modify_topics)
	rf.PlanMoveTopics = PlanDropTopics

	if err = rf.GetPrint(); err != nil {
		return err
	}

	return nil
}

// AnalyzeBroker 读取 broker 列表并按 ID 排序构造扩容目标集合。
func (rf *OperateRFs) AnalyzeBroker() error {

	var err error
	rf.Brokers, err = rf.GetAllBrokers()
	if err != nil {
		return err
	}
	// 所有的brokers都可用；
	brokerIDs := make([]int32, 0, len(rf.Brokers))
	for b, _ := range rf.Brokers {
		brokerIDs = append(brokerIDs, b)
	}
	sort.Slice(brokerIDs, func(i, j int) bool { return brokerIDs[i] < brokerIDs[j] })
	left_brokers := make([]string, 0, len(brokerIDs))
	for _, id := range brokerIDs {
		left_brokers = append(left_brokers, strconv.Itoa(int(id)))
	}
	rf.LeftBrokers = strings.Join(left_brokers, ",")

	return nil
}

// ModifyRfRun 校验 RF 参数并执行目标 topic 的副本因子调整。
func ModifyRfRun(newAdmin ports.AdminFactory, reassignmentIO ports.ReassignmentIO, kafka_servers string, zookeeper_servers string, in_topics string, new_rf_or_new_leaderRack string, is_run bool) error {

	// rf:3|leader_rack:1
	parts := strings.SplitN(new_rf_or_new_leaderRack, ":", 2)
	if len(parts) != 2 || strings.TrimSpace(parts[0]) == "" || strings.TrimSpace(parts[1]) == "" {
		return errors.New("修改参数格式必须为 key:value")
	}
	specific_key := strings.TrimSpace(parts[0])
	_specific_val := strings.TrimSpace(parts[1])
	if specific_key != "rf" {
		return errors.New("not support key: " + specific_key)
	}
	specific_val, err := strconv.ParseInt(_specific_val, 10, 16)
	if err != nil || specific_val < 2 {
		return errors.New("new_rf must be an integer between 2 and 32767")
	}
	if err := matching.Validate(in_topics); err != nil {
		return err
	}

	servers := strings.Split(kafka_servers, ",")
	AD, err := newAdmin(servers)
	if err != nil {
		return err
	}
	defer AD.Close()

	if specific_key == "rf" {

		op := &OperateRFs{}
		op.AD = AD
		new_specific_val := int16(specific_val)

		op.ZkAddr = zookeeper_servers
		op.IO = reassignmentIO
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
