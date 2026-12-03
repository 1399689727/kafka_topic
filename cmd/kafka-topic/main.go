// 本文件注册命令行接口并将 Kafka 管理命令分派到对应功能包。
package main

import (
	"fmt"
	"github.com/alecthomas/kingpin/v2"
	"github.com/sirupsen/logrus"
	"kafka_topic/internal/adapters/kafkaclient"
	"kafka_topic/internal/adapters/reassignmentio"
	"kafka_topic/internal/app/consumergroups"
	"kafka_topic/internal/app/reassignment"
	"kafka_topic/internal/app/topics"
	"kafka_topic/internal/platform/logger"
	"os"
)

var (
	app                  = kingpin.New("kafka_topics", "Kafka topic and broker management CLI.")
	debug                = app.Flag("debug", "Enable debug mode.").Bool()
	broker_list          = app.Command("query_brokers", "broker list.")
	broker_kafka_servers = broker_list.Arg("kafka_servers", "172.30.65.67:9092").Required().String()

	add_broker            = app.Command("add_broker", "add brokers.")
	add_kafka_servers     = add_broker.Arg("kafka_servers", "172.30.65.67:9092").Required().String()
	add_zookeeper_servers = add_broker.Arg("zookeeper_servers", "172.30.65.67:2181").Required().String()
	add_topics            = add_broker.Arg("topics", "test,test001|*").Required().String()
	add_is_run            = add_broker.Flag("run", "true|false").Bool()

	delete_broker            = app.Command("drop_broker", "drop brokers.")
	delete_kafka_servers     = delete_broker.Arg("kafka_servers", "172.30.65.67:9092").Required().String()
	delete_zookeeper_servers = delete_broker.Arg("zookeeper_servers", "172.30.65.67:2181").Required().String()
	delete_brokers           = delete_broker.Arg("drop_brokers_servers", "2,3,4").Required().String()
	delete_is_run            = delete_broker.Flag("run", "true|false").Bool()

	// 修改topic的replication factor或者leader rack
	// leader rack： 这个调整没有价值，因为kafka默认会rebalance，如果关掉rebalance会导致broker挂掉后，leader无法选举
	modify_specific                   = app.Command("modify_topics_rf", "modify replication factor or control rack for topics")
	modify_specific_kafka_servers     = modify_specific.Arg("kafka_servers", "172.30.65.67:9092").Required().String()
	modify_specific_zookeeper_servers = modify_specific.Arg("zookeeper_servers", "172.30.65.67:2181").Required().String()
	modify_specific_topics            = modify_specific.Arg("topics", "test,test001").Required().String()
	modify_specific_new               = modify_specific.Arg("specific_new", "rf:3").Required().String()
	modify_specific_run               = modify_specific.Flag("run", "true|false").Bool()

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

	case delete_broker.FullCommand():

		err = reassignment.DropBrokersRun(kafkaclient.NewAdmin, reassignmentio.Local{}, *delete_kafka_servers, *delete_brokers, *delete_zookeeper_servers, *delete_is_run)

	case add_broker.FullCommand():

		err = reassignment.AddBrokersRun(kafkaclient.NewAdmin, reassignmentio.Local{}, *add_kafka_servers, *add_topics, *add_zookeeper_servers, *add_is_run)

	case modify_specific.FullCommand():

		err = reassignment.ModifyRfRun(kafkaclient.NewAdmin, reassignmentio.Local{}, *modify_specific_kafka_servers, *modify_specific_zookeeper_servers, *modify_specific_topics, *modify_specific_new, *modify_specific_run)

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
