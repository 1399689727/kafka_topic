// 本文件注册命令行接口并将 Kafka 管理命令分派到对应功能包。
package main

import (
	"context"
	"fmt"
	"kafka_topic/internal/adapters/kafkaclient"
	"kafka_topic/internal/adapters/reassignmentio"
	"kafka_topic/internal/app/consumergroups"
	"kafka_topic/internal/app/reassignment"
	"kafka_topic/internal/app/topics"
	"kafka_topic/internal/platform/logger"
	"os"
	"os/signal"
	"syscall"

	"github.com/alecthomas/kingpin/v2"
	"github.com/sirupsen/logrus"
)

var (
	app                = kingpin.New("kafka_topics", "Kafka topic and broker management CLI.")
	debug              = app.Flag("debug", "Enable debug mode.").Bool()
	brokerList         = app.Command("query_brokers", "broker list.")
	brokerKafkaServers = brokerList.Arg("kafka_servers", "172.30.65.67:9092").Required().String()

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

	create              = app.Command("create_topics", "create topics.")
	createKafkaServers  = create.Arg("kafka_servers", "172.30.65.67:9092").Required().String()
	createTopics        = create.Arg("topics", "test,test001").Required().String()
	createNumPartition  = create.Arg("num_partition", "3").Default("3").Int32()
	createReplicaFactor = create.Arg("replica_factor", "3").Default("3").Int16()
	createRun           = create.Flag("run", "true|false").Bool()

	drop             = app.Command("drop_topics", "drop topics.")
	dropKafkaServers = drop.Arg("kafka_servers", "172.30.65.67:9092").Required().String()
	dropTopics       = drop.Arg("drop_topics", "test,test001").Required().String()
	dropRun          = drop.Flag("run", "true|false").Bool()

	// 修改topic的partition数量
	modify             = app.Command("modify_topics_attr", "modify partition num or retention ms for topics.")
	modifyKafkaServers = modify.Arg("kafka_servers", "172.30.65.67:9092").Required().String()
	modifyTopics       = modify.Arg("modify_topics", "test,test001").Required().String()
	modifyTopicAttr    = modify.Arg("topic_attr", "partition:12|retention_ms:86400000(1天)").Required().String()
	modifyRun          = modify.Flag("run", "true|false").Bool()

	query             = app.Command("query_topics", "query topics.")
	queryKafkaServers = query.Arg("kafka_servers", "172.30.65.67:9092").Required().String()
	queryTopics       = query.Arg("topics", "test,test001|*").Required().String()

	descTopics             = app.Command("desc_topics", "query topics partitions.")
	descTopicsKafkaServers = descTopics.Arg("kafka_servers", "172.30.65.67:9092").Required().String()
	descTopicsTopics       = descTopics.Arg("query_topics", "test,test001|*").Required().String()

	// 查询consumer group
	queryCg             = app.Command("query_cg", "list all consumer groups.")
	queryCgKafkaServers = queryCg.Arg("kafka_servers", "172.31.222.253:19093").Required().String()
	queryCgGroups       = queryCg.Arg("groups", "cg_01,cg02|*").Required().String()

	descCg             = app.Command("desc_cg", "desc consumer groups.")
	descCgKafkaServers = descCg.Arg("kafka_servers", "172.31.222.253:19093").Required().String()
	descCgGroups       = descCg.Arg("groups", "cg_01,cg02|*").Required().String()
)

// main 创建进程级上下文，执行命令并在失败时返回非零退出码。
func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		stop()
		logger.Error(err.Error())
		os.Exit(1)
	}
}

// run 解析命令行参数、配置日志级别并将命令分派给应用用例。
func run(ctx context.Context) error {
	param := kingpin.MustParse(app.Parse(os.Args[1:]))
	fmt.Println("debug:", *debug)

	if *debug {
		logger.Log.SetLevel(logrus.DebugLevel)
	} else {
		logger.Log.SetLevel(logrus.InfoLevel)
	}

	switch param {
	case brokerList.FullCommand():
		return reassignment.QueryBrokersRun(ctx, kafkaclient.NewAdmin, *brokerKafkaServers)
	case repairTopicReplicasForBrokerRemoval.FullCommand():
		return reassignment.RepairTopicReplicasForBrokerRemovalRun(ctx, kafkaclient.NewAdmin, reassignmentio.LocalAdapter{}, *removeKafkaServers, *brokerIDsToRemove, *removeZookeeperServers, *removeIsRun)
	case rebalanceTopicReplicasAfterBrokerAddition.FullCommand():
		return reassignment.RebalanceTopicReplicasAfterBrokerAdditionRun(ctx, kafkaclient.NewAdmin, reassignmentio.LocalAdapter{}, *addKafkaServers, *addTopics, *addZookeeperServers, *addIsRun)
	case adjustTopicsRF.FullCommand():
		return reassignment.AdjustTopicsRFRun(ctx, kafkaclient.NewAdmin, reassignmentio.LocalAdapter{}, *rfKafkaServers, *rfZookeeperServers, *rfTopics, *targetRF, *rfIsRun)
	case create.FullCommand():
		return topics.CreateTopicsRun(ctx, kafkaclient.NewAdmin, *createKafkaServers, *createTopics, *createNumPartition, *createReplicaFactor, *createRun)
	case drop.FullCommand():
		return topics.DropTopicsRun(ctx, kafkaclient.NewAdmin, *dropKafkaServers, *dropTopics, *dropRun)
	case modify.FullCommand():
		return topics.ModifyTopicsRun(ctx, kafkaclient.NewAdmin, *modifyKafkaServers, *modifyTopics, *modifyTopicAttr, *modifyRun)
	case query.FullCommand():
		_, err := topics.QueryTopicsRun(ctx, kafkaclient.NewAdmin, *queryKafkaServers, *queryTopics, false)
		return err
	case descTopics.FullCommand():
		_, err := topics.QueryTopicsRun(ctx, kafkaclient.NewAdmin, *descTopicsKafkaServers, *descTopicsTopics, true)
		return err
	case queryCg.FullCommand():
		return consumergroups.DescConGroups(ctx, kafkaclient.NewAdmin, *queryCgKafkaServers, *queryCgGroups, false)
	case descCg.FullCommand():
		return consumergroups.DescConGroups(ctx, kafkaclient.NewAdmin, *descCgKafkaServers, *descCgGroups, true)
	default:
		return fmt.Errorf("未知命令: %s", param)
	}
}
