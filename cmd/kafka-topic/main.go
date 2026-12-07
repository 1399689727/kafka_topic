// 本文件注册命令行接口并将 Kafka 管理命令分派到对应功能包。
package main

import (
	"fmt"
	"kafka_topic/internal/adapters/kafkaclient"
	"kafka_topic/internal/adapters/reassignmentio"
	"kafka_topic/internal/app/consumergroups"
	"kafka_topic/internal/app/reassignment"
	"kafka_topic/internal/app/topics"
	"kafka_topic/internal/platform/logger"
	"os"

	"github.com/alecthomas/kingpin/v2"
	"github.com/sirupsen/logrus"
)

var (
	app                  = kingpin.New("kafka_topics", "Kafka topic and broker management CLI.")
	debug                = app.Flag("debug", "Enable debug mode.").Bool()
	broker_list          = app.Command("query_brokers", "broker list.")
	broker_kafka_servers = broker_list.Arg("kafka_servers", "172.30.65.67:9092").Required().String()

	rebalanceTopicReplicasAfterBrokerAddition = app.Command("rebalance_topic_replicas_after_broker_addition", "rebalance selected topic replicas after adding brokers; keep the current RF.")
	addKafkaServers                           = rebalanceTopicReplicasAfterBrokerAddition.Arg("kafka_servers", "172.30.65.67:9092").Required().String()
	addZookeeperServers                       = rebalanceTopicReplicasAfterBrokerAddition.Arg("zookeeper_servers", "172.30.65.67:2181").Required().String()
	addTopics                                 = rebalanceTopicReplicasAfterBrokerAddition.Arg("topics", "test,test001|*").Required().String()
	addIsRun                                  = rebalanceTopicReplicasAfterBrokerAddition.Flag("run", "true|false").Bool()

	repairTopicReplicasForBrokerRemoval = app.Command("repair_topic_replicas_for_broker_removal", "repair affected topic replicas before broker removal; keep the current RF.")
	removeKafkaServers                  = repairTopicReplicasForBrokerRemoval.Arg("kafka_servers", "172.30.65.67:9092").Required().String()
	removeZookeeperServers              = repairTopicReplicasForBrokerRemoval.Arg("zookeeper_servers", "172.30.65.67:2181").Required().String()
	brokerIDsToRemove                   = repairTopicReplicasForBrokerRemoval.Arg("broker_ids_to_remove", "2,3,4").Required().String()
	removeIsRun                         = repairTopicReplicasForBrokerRemoval.Flag("run", "true|false").Bool()

	adjustTopicsRF     = app.Command("adjust_topics_rf", "change the replication factor of selected topics.")
	rfKafkaServers     = adjustTopicsRF.Arg("kafka_servers", "172.30.65.67:9092").Required().String()
	rfZookeeperServers = adjustTopicsRF.Arg("zookeeper_servers", "172.30.65.67:2181").Required().String()
	rfTopics           = adjustTopicsRF.Arg("topics", "test,test001").Required().String()
	targetRF           = adjustTopicsRF.Arg("rf_spec", "rf:3").Required().String()
	rfIsRun            = adjustTopicsRF.Flag("run", "true|false").Bool()

	create                = app.Command("create_topics", "create topics.")
	create_kafka_servers  = create.Arg("kafka_servers", "172.30.65.67:9092").Required().String()
	create_topics         = create.Arg("topics", "test,test001").Required().String()
	create_num_partition  = create.Arg("num_partition", "3").Default("3").Int32()
	create_replica_factor = create.Arg("replica_factor", "3").Default("3").Int16()
	create_run            = create.Flag("run", "true|false").Bool()

	drop               = app.Command("drop_topics", "drop topics.")
	drop_kafka_servers = drop.Arg("kafka_servers", "172.30.65.67:9092").Required().String()
	drop_topics        = drop.Arg("drop_topics", "test,test001").Required().String()
	drop_run           = drop.Flag("run", "true|false").Bool()

	// 修改topic的partition数量
	modify               = app.Command("modify_topics_attr", "modify partition num or retention ms for topics.")
	modify_kafka_servers = modify.Arg("kafka_servers", "172.30.65.67:9092").Required().String()
	modify_topics        = modify.Arg("modify_topics", "test,test001").Required().String()
	modify_topic_attr    = modify.Arg("topic_attr", "partition:12|retention_ms:86400000(1天)").Required().String()
	modify_run           = modify.Flag("run", "true|false").Bool()

	query               = app.Command("query_topics", "query topics.")
	query_kafka_servers = query.Arg("kafka_servers", "172.30.65.67:9092").Required().String()
	query_topics        = query.Arg("topics", "test,test001|*").Required().String()

	desc_topics               = app.Command("desc_topics", "query topics partitions.")
	desc_topics_kafka_servers = desc_topics.Arg("kafka_servers", "172.30.65.67:9092").Required().String()
	desc_topics_topics        = desc_topics.Arg("query_topics", "test,test001|*").Required().String()

	// 查询consumer group
	query_cg               = app.Command("query_cg", "list all consumer groups.")
	query_cg_kafka_servers = query_cg.Arg("kafka_servers", "172.31.222.253:19093").Required().String()
	query_cg_groups        = query_cg.Arg("groups", "cg_01,cg02|*").Required().String()

	desc_cg               = app.Command("desc_cg", "desc consumer groups.")
	desc_cg_kafka_servers = desc_cg.Arg("kafka_servers", "172.31.222.253:19093").Required().String()
	desc_cg_groups        = desc_cg.Arg("groups", "cg_01,cg02|*").Required().String()
)

// main 解析命令行参数、配置日志级别并执行选定的管理命令。
func main() {

	var err error

	param := kingpin.MustParse(app.Parse(os.Args[1:]))
	fmt.Println("debug:", *debug)

	// 对指针进行取值操作
	if *debug {
		logger.Log.SetLevel(logrus.DebugLevel)
	} else {
		logger.Log.SetLevel(logrus.InfoLevel)
	}

	switch param {

	// broker
	case broker_list.FullCommand():
		err = reassignment.QueryBrokersRun(kafkaclient.NewAdmin, *broker_kafka_servers)

		// DROP：计划下线 broker 前修复受影响 topic 的副本分配，保持原 RF；run=true 时执行。
	case repairTopicReplicasForBrokerRemoval.FullCommand():

		err = reassignment.RepairTopicReplicasForBrokerRemovalRun(kafkaclient.NewAdmin, reassignmentio.LocalAdapter{}, *removeKafkaServers, *brokerIDsToRemove, *removeZookeeperServers, *removeIsRun)

		// ADD：新增 broker 后重平衡指定 topic 的副本分配，保持原 RF；run=true 时执行。
	case rebalanceTopicReplicasAfterBrokerAddition.FullCommand():

		err = reassignment.RebalanceTopicReplicasAfterBrokerAdditionRun(kafkaclient.NewAdmin, reassignmentio.LocalAdapter{}, *addKafkaServers, *addTopics, *addZookeeperServers, *addIsRun)

		// RF：按指定 topic 和目标 RF 修改副本数；目标 RF 至少为 2。
	case adjustTopicsRF.FullCommand():

		err = reassignment.AdjustTopicsRFRun(kafkaclient.NewAdmin, reassignmentio.LocalAdapter{}, *rfKafkaServers, *rfZookeeperServers, *rfTopics, *targetRF, *rfIsRun)

	// topic
	case create.FullCommand():

		err = topics.CreateTopicsRun(kafkaclient.NewAdmin, *create_kafka_servers, *create_topics, *create_num_partition, *create_replica_factor, *create_run)

	case drop.FullCommand():

		err = topics.DropTopicsRun(kafkaclient.NewAdmin, *drop_kafka_servers, *drop_topics, *drop_run)

	case modify.FullCommand():

		err = topics.ModifyTopicsRun(kafkaclient.NewAdmin, *modify_kafka_servers, *modify_topics, *modify_topic_attr, *modify_run)

	case query.FullCommand():

		_, err = topics.QueryTopicsRun(kafkaclient.NewAdmin, *query_kafka_servers, *query_topics, false)

	case desc_topics.FullCommand():

		_, err = topics.QueryTopicsRun(kafkaclient.NewAdmin, *desc_topics_kafka_servers, *desc_topics_topics, true)

	// consumer group
	case query_cg.FullCommand():

		err = consumergroups.DescConGroups(kafkaclient.NewAdmin, *query_cg_kafka_servers, *query_cg_groups, false)

	case desc_cg.FullCommand():

		err = consumergroups.DescConGroups(kafkaclient.NewAdmin, *desc_cg_kafka_servers, *desc_cg_groups, true)

	}
	if err != nil {
		logrus.Error(err.Error())
		os.Exit(-1)
	}

}
