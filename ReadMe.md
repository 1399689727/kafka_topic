## go 1.17


## 模块

topic  op:   add/drop/attr（没有单独实现）
       move: move-op/move-rf

topics op:   add/drop/attr
       move: broker(add/del) 先确定哪些topic需要迁移，然后获取剩余的brokers，最后调用partition-reassign
             rf(partition)   先确定哪些topic需要改副本数量，指定brokers数量，最后调用partition-reassign

broker：
add和drop 调整的是broker--list
rf调整的是topic中partition的副本数

### kafka plan and execute example

./kafka-reassign-partitions.sh --zookeeper 172.31.49.191:2181 
--topics-to-move-json-file ./topic_margin-change.json --broker-list 2,1 --generate

--generate: 根据给予的Topic列表和Broker列表生成迁移计划。generate并不会真正进行消息迁移，而是将消息迁移计划计算出来，供execute命令使用。
--execute: 根据给予的消息迁移计划进行迁移。
--verify: 检查消息是否已经迁移完成。

### kafka 调整rf

1. 生成重新分配方案
2. 修改副本因子 （编辑生成的 reassignment.json 文件，调整每个分区的 replicas 列表）
3. 执行重新分配





## 功能

1，查看所有的brokers；
2，批量创建topcis，分区数量默认为3（推荐默认12个，ali的默认值），副本集默认数量为3；
3, 删除topics；
4, 修改topics的partition，retention_ms;
5，批量查询topic的属性；
6，批量查询topics的partition属性；
7，增加、删除brokers解决对应topics replica的迁移；
8，调整topics的副本数从2到3；
9，调整topics的副本数从4到2；


## 例子

查看所有brokers
./kafka_topics query_brokers 10.9.10.18:9092
创建topics
./kafka_topics create_topics 10.9.10.18:9092 "nihao,nihao01"
假删除topics
./kafka_topics drop_topics 10.9.10.18:9092 "nihao,nihao01"
删除topics
./kafka_topics drop_topics 10.9.10.18:9092 "nihao,nihao01" --run
真修改topics的retention_ms
./kafka_topics modify_topics "10.9.10.18:9092" "nihao" "retention_ms:86400000" --run
真修改topic的partition数量
./kafka_topics modify_topics "10.9.10.18:9092" "nihao" "partition:20" --run
查询所有topics
./kafka_topics query_topics "10.9.10.18:9092" "*"
查询部分topics
./kafka_topics query_topics "10.9.10.18:9092" "nihao01,nihao"
查询topics明细属性
./kafka_topics desc_topics "10.9.10.18:9092" "nihao01,nihao"
增加brokers
假增加
./kafka_topics add_broker 10.9.10.18:9092 10.9.10.18:2181 "*"
真增加
./kafka_topics add_broker 10.9.10.18:9092 10.9.10.18:2181 "*" --run
删除brokers
假删除
./kafka_topics drop_broker 10.9.10.18:9092 10.9.10.18:2181 "2"
真删除(注意：当副本数太多，比如4个副本，但是剩余的可用brokers不够，就不能删除)
./kafka_topics drop_broker 10.9.10.18:9092 10.9.10.18:2181 "2" --run
调整topics的副本数到4
假调整
./kafka_topics  modify_topics_specific 10.9.10.18:9092 10.9.10.18:2181 "test0002" "rf:4"
真调整
./kafka_topics  modify_topics_specific 10.9.10.18:9092 10.9.10.18:2181 "test0002" "rf:4" --run
检查调整
./kafka_topics  desc_topics 10.9.10.18:9092 "test0002"
调整topics的副本数到2
假调整
./kafka_topics  modify_topics_specific 10.9.10.18:9092 10.9.10.18:2181 "test0002" "rf:3"
真调整
./kafka_topics  modify_topics_specific 10.9.10.18:9092 10.9.10.18:2181 "test0002" "rf:3" --run
假调整
./kafka_topics modify_topics_specific 10.9.10.18:9092 10.9.10.18:2181 "*" "leader_rack:1"
65.37
/data0/scripts/kafka_topics_f/kafka_topics modify_topics_specific 10.9.10.18:9092 10.9.10.18:2181 "*" "leader_rack:1"
65.37
真调整
/data0/scripts/kafka_topics_f/kafka_topics modify_topics_specific 10.9.10.18:9092 10.9.10.18:2181 "*" "leader_rack:1" --run


./kafka_topics query_brokers 10.9.10.18:9092

./kafka_topics desc_topics  10.9.10.18:9092  "nihao"
./kafka_topics modify_topics_specific 10.9.10.18:9092 10.9.10.18:2181 "nihao" "leader_rack:1"


/usr/local/kafka_9092/bin/kafka-reassign-partitions.sh --zookeeper 10.9.10.18:2181 --reassignment-json-file ./topic_new_test02.json --verify
/usr/local/kafka_9092/bin/kafka-reassign-partitions.sh --zookeeper 10.9.10.18:2181 --reassignment-json-file ./topic_new_dba_test.json --verify
/usr/local/kafka_9092/bin/kafka-reassign-partitions.sh --zookeeper 10.9.10.18:2181 --reassignment-json-file ./topic_new_test0002.json --verify

所有消费组

/usr/local/kafka_2.11-1.1.0/bin/kafka-consumer-groups.sh --bootstrap-server 172.30.75.21:9092 --list
/usr/local/kafka_9092/bin/kafka-consumer-groups.sh --bootstrap-server 10.9.10.18:9092 --list
/usr/local/kafka_2.11-1.1.0/bin/kafka-consumer-groups.sh --bootstrap-server 172.31.222.253:19093 --list

一个消费组的属性

/usr/local/kafka_2.11-1.1.0/bin/kafka-consumer-groups.sh --bootstrap-server 172.30.75.21:9092 --describe --group test3
/usr/local/kafka_2.11-1.1.0/bin/kafka-consumer-groups.sh --bootstrap-server 172.31.222.253:19093 --describe --group select1234
Note: This will not show information about old Zookeeper-based consumers.

TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG             CONSUMER-ID                                                HOST            CLIENT-ID
screener-index  5          1205            1205            0               consumer-select1234-6-f1afdc18-bb58-4b44-bb74-cc8e4f5707a1 /10.244.237.212 consumer-select1234-6
screener-index  2          1426            1426            0               consumer-select1234-3-9fff5c5f-2876-46cd-85bf-f514f6405496 /10.244.237.212 consumer-select1234-3
screener-index  6          1243            1243            0               consumer-select1234-7-cd4dd73e-a2e4-46df-852e-86701e756d05 /10.244.237.212 consumer-select1234-7
screener-index  4          1481            1481            0               consumer-select1234-5-e2252fcc-1f4b-409f-92ed-3121215560bc /10.244.237.212 consumer-select1234-5
screener-index  1          1395            1395            0               consumer-select1234-2-6e96959c-c658-4131-afc4-f7ff88d80bf5 /10.244.237.212 consumer-select1234-2
screener-index  3          1483            1483            0               consumer-select1234-4-a9062b3b-140d-4a08-8610-8fc24b8b145b /10.244.237.212 consumer-select1234-4
screener-index  7          1261            1261            0               consumer-select1234-8-8cf6a5ee-7e8a-4eee-a71f-3140b78bc415 /10.244.237.212 consumer-select1234-8
screener-index  0          1645            1645            0               consumer-select1234-1-1af54f2f-5221-4213-83cd-645f0b1405e0 /10.244.237.212 consumer-select1234-1




	group := "my-group"
	topic := "my-topic"
	partition := int32(0)
	expectedOffset := int64(0)

	admin, err := NewClusterAdmin([]string{seedBroker.Addr()}, config)
	if err != nil {
		t.Fatal(err)
	}

	response, err := admin.ListConsumerGroupOffsets(group, map[string][]int32{
		topic: {0},
	})
	if err != nil {
		t.Fatalf("ListConsumerGroupOffsets failed with error %v", err)
	}


## 编译

export GOOS=linux
export GOARCH=amd64

go build main.go  
rm -f kafka_topics
mv main kafka_topics
scp kafka_topics root@10.9.10.18:/usr/local/kafka_9092/bin/
# scp kafka_topics root@172.30.65.37:/data0/scripts/

编译后环境就变成linux，在Mac下可以关闭端口。

## 测试

./kafka_topics "172.30.65.67:9092" "test"

./kafka_topics "10.9.10.18:9092" "test"

./kafka_topics "172.30.65.67:9092" "" --desc
./kafka_topics "172.30.65.67:9092" "my,test" --desc


## 用法

查询所有topics；


./kafka_topics "172.30.65.67:9092"  --query "ttt"
./kafka_topics "172.30.65.67:9092"  --query "*"
./kafka_topics "172.30.65.67:9092"  --query "ttt" --detail
./kafka_topics "172.30.65.67:9092"  --create "ttt"
./kafka_topics "172.30.65.67:9092"  --drop "ttt"




./kafka_topics broker_list 10.9.10.18:9092
./kafka_topics query 10.9.10.18:9092 "*"
./kafka_topics query_detail 10.9.10.18:9092 "*"
./kafka_topics create  10.9.10.18:9092 tttt
./kafka_topics drop  10.9.10.18:9092 tttt


./kafka_topics delete_broker  10.9.10.18:9092 10.9.10.18:2181 "1"  

./kafka_topics delete_broker  10.9.10.18:9092 10.9.10.18:2181 "1"

./kafka_topics delete_broker  10.9.10.18:9092 10.9.10.18:2181 "1" --run

./kafka_topics delete_broker  10.9.10.18:9092 10.9.10.18:2181 "4" --run

./kafka_topics  delete_broker 10.9.10.18:9092 10.9.10.18:2181 "3,4" --run