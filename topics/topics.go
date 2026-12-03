package topics

import (
	"fmt"
	"github.com/Shopify/sarama"
	"kafka_topic/logger"
	"kafka_topic/prettyjson"
	"kafka_topic/topic"
	"regexp"
	"sort"
	"strings"
)



type Topics struct {
	AD 				    sarama.ClusterAdmin
	AllTP 			    map[string]*topic.Topic
	InputTopicStr		string                  // 希望输入的修改
	ExistTP 			map[string]*topic.Topic // 希望输入的修改中，哪些是存在的
	NotExistTP			[]string	            // 希望输入的修改中，哪些是不存在的
	IsDetail			bool
}


func (ts *Topics)GetAllTopics() error {

	all_topics := map[string]*topic.Topic{}
	//_all_topics := []string{}
	topic_map, err := ts.AD.ListTopics()
	if err != nil {
		return err
	}

	for topic_, detail := range topic_map {

		t := &topic.Topic{}
		t.TopicName = topic_
		if val, ok := detail.ConfigEntries["retention.ms"]; ok {
			t.RetentionMs = val
		}
		t.NumPartitions = detail.NumPartitions
		t.ReplicationFactor = detail.ReplicationFactor
		logger.Debug("topic:", topic_)

		t_pm := map[int32]*topic.PartitionMetadata{}
		meta, err := ts.AD.DescribeTopics(strings.Split(topic_, ","))
		if err != nil {
			return err
		}

		for _, part_meta := range meta[0].Partitions {
			pm := &topic.PartitionMetadata{}
			pm.ID = part_meta.ID
			pm.Leader = part_meta.Leader
			pm.Replicas = part_meta.Replicas
			pm.OfflineReplicas = part_meta.OfflineReplicas
			pm.Isr = part_meta.Isr
			t_pm[part_meta.ID] = pm
		}
		t.PMs = t_pm
		all_topics[topic_] = t
	}
	ts.AllTP = all_topics
	//logrus.Info("nihao:", ts.ATP["nihao"].PMs[0].Isr)
	return err
}

func (ts *Topics)GetPrint() error {

	f := prettyjson.NewFormatter()
	f.Indent = 0
	f.Newline = ""

	// 为了print好看
	exist_short_topics := make(map[string]*topic.ShortTopic)
	exist_topics := []string{}
	//logrus.Info("ExistTP:", ts.ExistTP)
	for topic_, attr := range ts.ExistTP {
		//logrus.Info(attr)
		short_t := &topic.ShortTopic{}
		short_t.TopicName = attr.TopicName
		short_t.NumPartitions = attr.NumPartitions
		short_t.ReplicationFactor = attr.ReplicationFactor
		short_t.RetentionMs = attr.RetentionMs
		exist_short_topics[topic_] = short_t
		exist_topics = append(exist_topics, topic_)
	}

	sort.Strings(exist_topics)
	for _, t := range exist_topics {
		s, _ := f.Marshal(exist_short_topics[t])
		fmt.Println(string(s))

		if ts.IsDetail {
			for _, v := range ts.ExistTP[t].PMs {
				s, _ := f.Marshal(v)
				fmt.Println(string(s))
			}
		}
	}

	return nil
}

// 默认支持：fuzzy search
func (ts *Topics)AnalyzeInputTopics() error {

	var err error
	if err = ts.GetAllTopics(); err != nil {
		return err
	}
	ts.ExistTP = FuzzySearch(ts.InputTopicStr, ts.AllTP)
	logger.Info("noExistTopics:", ts.NotExistTP)
	if err = ts.GetPrint(); err != nil {
		return err
	}

	return nil
}

func FuzzySearch(in_topics_str string, all_topics map[string]*topic.Topic) map[string]*topic.Topic {

	exist_topic := map[string]*topic.Topic{}
	for _, t := range strings.Split(in_topics_str, ",") {
		new_input := strings.ReplaceAll(t, "*", "(.*)")
		if len(t) != len(new_input) {
			// Fuzzy
			r, _ := regexp.Compile(new_input)
			// tps.ATP
			for at, attr := range all_topics {
				if len(r.FindString(at)) > 0 {
					exist_topic[at] = attr
				}
			}

		} else {
			if attr, ok := all_topics[t]; ok {
				exist_topic[t] = attr
			}
		}
	}
	return exist_topic
}

func QueryTopicsRun(kafka_servers string, query_topics string, isDetail bool) (Topics, error) {


	var err error
	ts := Topics{}
	servers := strings.Split(kafka_servers, ",")
	ts.IsDetail = isDetail
	ts.InputTopicStr = query_topics
	ts.AD, err = sarama.NewClusterAdmin(servers, nil)
	if err != nil {
		return ts, err
	}
	defer ts.AD.Close()

	if err = ts.AnalyzeInputTopics(); err != nil {
		return ts, err
	}

	return ts, nil


}