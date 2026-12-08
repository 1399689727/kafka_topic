// Package topics 查询 Kafka topic 元数据并执行 topic 管理操作。
package topics

import (
	"context"
	"errors"

	"kafka_topic/internal/app/ports"
	"kafka_topic/internal/domain/topic"
	"kafka_topic/internal/platform/logger"
	"kafka_topic/internal/platform/matching"
	"kafka_topic/internal/platform/retry"
)

// Topics 保存 topic 匹配条件和查询结果。
type Topics struct {
	InputTopicStr string // 调用方输入的 topic 名称或匹配条件。
	IsDetail      bool   // 是否在查询结果中输出 partition 详情。

	AllTP      map[string]*topic.Topic // 集群中读取到的全部 topic。
	ExistTP    map[string]*topic.Topic // 匹配条件中存在于集群的 topic。
	NotExistTP []string                // 匹配条件中不存在于集群的 topic 名称。
}

// GetAllTopics 通过应用端口读取 topic 概要和 partition 元数据。
func (ts *Topics) GetAllTopics(ctx context.Context, admin ports.TopicAdmin) error {
	if admin == nil {
		return errors.New("topic 管理端口未配置")
	}
	var allTopics map[string]*topic.Topic
	err := retry.DoReadOnly(ctx, "查询 Kafka topics", func() error {
		var callErr error
		allTopics, callErr = admin.ListTopics()
		return callErr
	})
	if err != nil {
		return err
	}
	ts.AllTP = allTopics
	return nil
}

// GetPrint 将查询结果交给应用注入的输出端口展示。
func (ts *Topics) GetPrint(output ports.TopicOutput) error {
	if output == nil {
		return errors.New("topic 输出端口未配置")
	}
	return output.PrintTopics(ts.ExistTP, ts.IsDetail)
}

// analyzeInputTopics 查询 topics 并按星号通配符筛选结果。
func (ts *Topics) analyzeInputTopics(ctx context.Context, admin ports.TopicAdmin, output ports.TopicOutput) error {

	var err error
	if err = ts.GetAllTopics(ctx, admin); err != nil {
		return err
	}
	ts.ExistTP, err = FuzzySearch(ts.InputTopicStr, ts.AllTP)
	if err != nil {
		return err
	}
	logger.Info("noExistTopics:", ts.NotExistTP)
	if err = ts.GetPrint(output); err != nil {
		return err
	}

	return nil
}

// FuzzySearch 使用共享匹配器按精确名称或星号通配符筛选 topic。
func FuzzySearch(inTopicsStr string, allTopics map[string]*topic.Topic) (map[string]*topic.Topic, error) {
	candidates := make([]string, 0, len(allTopics))
	for name := range allTopics {
		candidates = append(candidates, name)
	}
	names, err := matching.Names(inTopicsStr, candidates)
	if err != nil {
		return nil, err
	}
	existTopic := make(map[string]*topic.Topic, len(names))
	for _, name := range names {
		existTopic[name] = allTopics[name]
	}
	return existTopic, nil
}

// QueryTopicsRun 创建 Kafka 管理客户端并查询指定的 topic。
func QueryTopicsRun(ctx context.Context, newAdmin ports.TopicAdminFactory, output ports.TopicOutput, kafkaServers string, queryTopics string, isDetail bool) (result Topics, err error) {

	ts := Topics{}
	if newAdmin == nil {
		return ts, errors.New("topic Admin 工厂未配置")
	}
	if output == nil {
		return ts, errors.New("topic 输出端口未配置")
	}
	if err = matching.Validate(queryTopics); err != nil {
		return ts, err
	}
	servers, err := parseKafkaServers(kafkaServers)
	if err != nil {
		return ts, err
	}
	ts.IsDetail = isDetail
	ts.InputTopicStr = queryTopics
	admin, err := newAdmin(ctx, servers)
	if err != nil {
		return ts, err
	}
	if admin == nil {
		return ts, errors.New("topic Admin 工厂返回空客户端")
	}
	defer closeTopicAdmin(admin, &err)

	if err = ts.analyzeInputTopics(ctx, admin, output); err != nil {
		return ts, err
	}

	return ts, nil

}
