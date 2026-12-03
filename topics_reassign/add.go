package topics_reassign

import (
	"errors"
	"github.com/Shopify/sarama"
	"kafka_topic/logger"
	"kafka_topic/topic"
	"kafka_topic/topics"
	"strconv"
	"strings"
)


// add brokers
type AddBrokers struct {
	OperateBrokers
}

func (ab *AddBrokers)AnalyzeInputTopics() error {

	var err error
	if err = ab.GetAllTopics(); err != nil {
		return err
	}
	if ab.InputTopicStr == "*" {
	    ab.ExistTP = ab.AllTP
	} else {
		ab.ExistTP = topics.FuzzySearch(ab.InputTopicStr, ab.AllTP)
	}
	logger.Info("noExistTopics:", ab.NotExistTP)

	// in_topics存在的topics，都需要参与生成迁移计划；
	PlanDropTopics := map[string]topic.OpTopicInterface{}
	for t, attr := range ab.ExistTP {
		op := &topic.OperateTopic{Topic: *attr}
		op.ZkAddr = ab.ZkAddr
		op.IsRun = ab.IsRun
		op.LeftBrokers = ab.LeftBrokers
		PlanDropTopics[t] = op
	}

	ab.PlanMoveTopics = PlanDropTopics
	return nil

}

func (ab *AddBrokers)AnalyzeBroker() error {
	// 所有的brokers都可用
	// 哪些topics需要迁移，可支持部分/全量topic
	brokers, err := ab.GetAllBrokers()
	if err != nil {
		return err
	}
	left_brokers := []string{}
	for b, _ := range brokers {
		left_brokers = append(left_brokers, strconv.Itoa(int(b)))
	}
	// 所有的brokers都可用；
	ab.LeftBrokers = strings.Join(left_brokers,",")

	return nil
}

func AddBrokersRun(kafka_servers string, add_topics string, zookeeper_servers string, is_run bool) error {

	var err error
	servers := strings.Split(kafka_servers, ",")
	db := &AddBrokers{}
	db.AD, err = sarama.NewClusterAdmin(servers, nil)
	if err != nil {
		logger.Error(err.Error())
		return err
	}

	defer db.AD.Close()
	db.ZkAddr = zookeeper_servers
	db.IsRun = is_run
	db.InputTopicStr = add_topics

	err = Run(db)
	if err != nil {
		return err
	}
	return nil

}

// drop brokers，就需要修复topics的各种问题
type DropBrokers struct {
	OperateBrokers
	DeleteBrokerStr		   string
	DeleteBrokers 		   map[int32]bool
}

func (db *DropBrokers)AnalyzeBroker() (err error) {

	// 输入删除的brokers，计算可用的broker(all brokers - delete broker)
	// 获取需要调整的topics(包含delete broker的topics)
	brokers, err := db.GetAllBrokers()
	if err != nil {
		return err
	}
	// 获取真实存在的待删除brokers map
	delete_brokers_map := map[int32]bool{}
	left_brokers := []string{}
	for _, delete_broker := range strings.Split(db.DeleteBrokerStr, ",") {
		_db, err :=  strconv.ParseInt(delete_broker, 10, 64)
		if err != nil {
			return err
		}
		//logrus.Info(db)
		db_32 := int32(_db)
		_, ok := brokers[db_32]
		// 当前存在的brokers被删除
		if ok {
			delete_brokers_map[int32(_db)] = true
		} else {
			// 20230215 bug fix，修复broker已经删掉，但是topics里面存在的；
			delete_brokers_map[int32(_db)] = false
		}

	}
	// DeleteBrokers：
	// 已经存在的broker true
	// 不存在的broker，但是发现topic里面存在不存在的broker，需要修复
	db.DeleteBrokers = delete_brokers_map
	logger.Info("delete_brokers_map:", delete_brokers_map)

	// 获取计划保留的brokers slice
	for id, _ := range brokers {
		_, ok := db.DeleteBrokers[id]
		if !ok {
			left_brokers = append(left_brokers, strconv.Itoa(int(id)))
		}
	}
	// 已经存在的broker
	db.LeftBrokers = strings.Join(left_brokers,",")

	return nil

}

func (db *DropBrokers)AnalyzeInputTopics() error {

	var err error
	if err = db.GetAllTopics(); err != nil {
		return err
	}

	if db.InputTopicStr == "*" {
		db.ExistTP = db.AllTP
	} else {
		errors.New("not suppport")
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
	PlanDropTopics := map[string]topic.OpTopicInterface{}
	for t, attr := range move_topics {
		op := &topic.OperateTopic{Topic: *attr}
		op.ZkAddr = db.ZkAddr
		op.IsRun = db.IsRun
		op.LeftBrokers = db.LeftBrokers
		PlanDropTopics[t] = op
	}
	db.PlanMoveTopics = PlanDropTopics
	logger.Info("PlanMoveTopics:", db.PlanMoveTopics)
	return nil
}

func DropBrokersRun(kafka_servers string, delete_brokers string, zookeeper_servers string, is_run bool) error {

	var err error
	servers := strings.Split(kafka_servers, ",")
	db := &DropBrokers{}
	db.AD, err = sarama.NewClusterAdmin(servers, nil)
	if err != nil {
		return err
	}

	defer db.AD.Close()
	db.ZkAddr = zookeeper_servers
	db.IsRun = is_run
	db.DeleteBrokerStr = delete_brokers
	db.InputTopicStr = "*"
	if err = Run(db); err != nil {
		return err
	}
	return nil

}


