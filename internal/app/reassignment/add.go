// Package reassignment 编排 broker 迁移及其 topic 计划。
package reassignment

import (
	"errors"
	"fmt"
	"kafka_topic/internal/app/ports"
	"kafka_topic/internal/app/topics"
	"kafka_topic/internal/domain/topic"
	"kafka_topic/internal/platform/logger"
	"kafka_topic/internal/platform/matching"
	"sort"
	"strconv"
	"strings"
)

// AddBrokers 保存新增 broker 时的 topic 迁移状态。
type AddBrokers struct {
	OperateBrokers
}

// AnalyzeInputTopics 按输入的 topic 精确或通配匹配结果构造迁移计划。
func (ab *AddBrokers) AnalyzeInputTopics() error {

	var err error
	if err = ab.GetAllTopics(); err != nil {
		return err
	}
	if ab.InputTopicStr == "*" {
		ab.ExistTP = ab.AllTP
	} else {
		ab.ExistTP, err = topics.FuzzySearch(ab.InputTopicStr, ab.AllTP)
		if err != nil {
			return err
		}
	}
	logger.Info("noExistTopics:", ab.NotExistTP)

	// in_topics存在的topics，都需要参与生成迁移计划；
	PlanDropTopics := map[string]OpTopicInterface{}
	for t, attr := range ab.ExistTP {
		op := &OperateTopic{Topic: *attr, IO: ab.IO}
		op.ZkAddr = ab.ZkAddr
		op.IsRun = ab.IsRun
		op.LeftBrokers = ab.LeftBrokers
		PlanDropTopics[t] = op
	}

	ab.PlanMoveTopics = PlanDropTopics
	return nil

}

// AnalyzeBroker 读取所有 broker 并按 ID 排序构造目标列表。
func (ab *AddBrokers) AnalyzeBroker() error {
	// 所有的brokers都可用
	// 哪些topics需要迁移，可支持部分/全量topic
	brokers, err := ab.GetAllBrokers()
	if err != nil {
		return err
	}
	brokerIDs := make([]int32, 0, len(brokers))
	for b, _ := range brokers {
		brokerIDs = append(brokerIDs, b)
	}
	sort.Slice(brokerIDs, func(i, j int) bool { return brokerIDs[i] < brokerIDs[j] })
	left_brokers := make([]string, 0, len(brokerIDs))
	for _, brokerID := range brokerIDs {
		left_brokers = append(left_brokers, strconv.Itoa(int(brokerID)))
	}
	// 所有的brokers都可用；
	ab.LeftBrokers = strings.Join(left_brokers, ",")

	return nil
}

// AddBrokersRun 校验参数、创建客户端并执行新增 broker 迁移用例。
func AddBrokersRun(newAdmin ports.AdminFactory, reassignmentIO ports.ReassignmentIO, kafka_servers string, add_topics string, zookeeper_servers string, is_run bool) error {
	if err := matching.Validate(add_topics); err != nil {
		return err
	}
	if strings.TrimSpace(zookeeper_servers) == "" {
		return errors.New("zookeeper server 地址不能为空")
	}

	var err error
	servers := strings.Split(kafka_servers, ",")
	db := &AddBrokers{}
	db.AD, err = newAdmin(servers)
	if err != nil {
		logger.Error(err.Error())
		return err
	}

	defer db.AD.Close()
	db.ZkAddr = zookeeper_servers
	db.IO = reassignmentIO
	db.IsRun = is_run
	db.InputTopicStr = add_topics

	err = Run(db)
	if err != nil {
		return err
	}
	return nil

}

// DropBrokers 保存删除 broker 时需要修复的 topic 和 broker 状态。
type DropBrokers struct {
	OperateBrokers
	DeleteBrokerStr string
	DeleteBrokers   map[int32]bool
}

// AnalyzeBroker 解析待删除 broker 并计算剩余目标 broker 列表。
func (db *DropBrokers) AnalyzeBroker() (err error) {

	// 输入删除的brokers，计算可用的broker(all brokers - delete broker)
	// 获取需要调整的topics(包含delete broker的topics)
	brokers, err := db.GetAllBrokers()
	if err != nil {
		return err
	}
	// 获取真实存在的待删除brokers map
	delete_brokers_map := map[int32]bool{}
	left_brokers := []string{}
	deleteBrokerIDs, err := parseBrokerIDs(db.DeleteBrokerStr)
	if err != nil {
		return err
	}
	for _, db_32 := range deleteBrokerIDs {
		_, ok := brokers[db_32]
		// 当前存在的brokers被删除
		if ok {
			delete_brokers_map[db_32] = true
		} else {
			// 20230215 bug fix，修复broker已经删掉，但是topics里面存在的；
			delete_brokers_map[db_32] = false
		}

	}
	// DeleteBrokers：
	// 已经存在的broker true
	// 不存在的broker，但是发现topic里面存在不存在的broker，需要修复
	db.DeleteBrokers = delete_brokers_map
	logger.Info("delete_brokers_map:", delete_brokers_map)

	// 获取计划保留的brokers slice
	leftBrokerIDs := make([]int32, 0, len(brokers))
	for id := range brokers {
		_, ok := db.DeleteBrokers[id]
		if !ok {
			leftBrokerIDs = append(leftBrokerIDs, id)
		}
	}
	sort.Slice(leftBrokerIDs, func(i, j int) bool { return leftBrokerIDs[i] < leftBrokerIDs[j] })
	if len(leftBrokerIDs) == 0 {
		return errors.New("至少需要保留一个 broker 才能迁移 topic 副本")
	}
	for _, id := range leftBrokerIDs {
		left_brokers = append(left_brokers, strconv.Itoa(int(id)))
	}
	// 已经存在的broker
	db.LeftBrokers = strings.Join(left_brokers, ",")

	return nil

}

// AnalyzeInputTopics 筛选包含待删除副本且可迁移的 topics。
func (db *DropBrokers) AnalyzeInputTopics() error {

	var err error
	if err = db.GetAllTopics(); err != nil {
		return err
	}

	if db.InputTopicStr == "*" {
		db.ExistTP = db.AllTP
	} else {
		return errors.New("drop broker currently requires '*' as the topic selector")
	}

	logger.Info("noExistTopics:", db.NotExistTP)
	//if err = db.GetPrint(); err != nil {
	//	return err
	//}
	// 获取需要迁移的topics；
	move_topics := map[string]*topic.Topic{}
	for name, t := range db.ExistTP {
		if isMove(t, db.DeleteBrokers, db.LeftBrokers) {
			move_topics[name] = t
		}
	}
	//logrus.Debug("move_topics:", move_topics)
	// 20230214: 排除rf数据量比所有剩下brokers数量大的情况，这种情况生成文件会报错，这个路逻辑迁移到isMove
	PlanDropTopics := map[string]OpTopicInterface{}
	for t, attr := range move_topics {
		op := &OperateTopic{Topic: *attr, IO: db.IO}
		op.ZkAddr = db.ZkAddr
		op.IsRun = db.IsRun
		op.LeftBrokers = db.LeftBrokers
		PlanDropTopics[t] = op
	}
	db.PlanMoveTopics = PlanDropTopics
	logger.Info("PlanMoveTopics:", db.PlanMoveTopics)
	return nil
}

// DropBrokersRun 校验参数、创建客户端并执行删除 broker 前的迁移用例。
func DropBrokersRun(newAdmin ports.AdminFactory, reassignmentIO ports.ReassignmentIO, kafka_servers string, delete_brokers string, zookeeper_servers string, is_run bool) error {
	if _, err := parseBrokerIDs(delete_brokers); err != nil {
		return err
	}
	if strings.TrimSpace(zookeeper_servers) == "" {
		return errors.New("zookeeper server 地址不能为空")
	}

	var err error
	servers := strings.Split(kafka_servers, ",")
	db := &DropBrokers{}
	db.AD, err = newAdmin(servers)
	if err != nil {
		return err
	}

	defer db.AD.Close()
	db.ZkAddr = zookeeper_servers
	db.IO = reassignmentIO
	db.IsRun = is_run
	db.DeleteBrokerStr = delete_brokers
	db.InputTopicStr = "*"
	if err = Run(db); err != nil {
		return err
	}
	return nil

}

// parseBrokerIDs 解析逗号分隔的 broker ID，并校验范围、空项和重复项。
// parseBrokerIDs 解析逗号分隔的 broker ID，并校验范围、空项和重复项。
func parseBrokerIDs(input string) ([]int32, error) {
	parts := strings.Split(input, ",")
	ids := make([]int32, 0, len(parts))
	seen := make(map[int32]struct{}, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			return nil, errors.New("broker ID 不能为空")
		}
		value, err := strconv.ParseInt(part, 10, 32)
		if err != nil || value < 0 {
			return nil, fmt.Errorf("无效 broker ID %q", part)
		}
		id := int32(value)
		if _, exists := seen[id]; exists {
			continue
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids, nil
}
