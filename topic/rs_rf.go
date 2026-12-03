package topic

import (
	"errors"
)

type OperateTopicRF struct {
	OperateTopic
	NewRF              	   int16
}

func (rf *OperateTopicRF)new_plan() error {

	var new_pp PartitionPlan
	pattr := []PartitionAttr{}
	new_pp.Version = rf.oldPP.Version
	for _, p := range rf.oldPP.Partitions {
		pa := PartitionAttr{}
		pa.Topic = p.Topic
		pa.Partition = p.Partition
		pa.LogDirs = p.LogDirs
		gap := rf.NewRF - int16(len(p.Replica))
		//logrus.Debug("gap:", gap)
		if gap < 0 {
			// 缩小
			pa.Replica = p.Replica[0:rf.NewRF]
			pa.LogDirs = p.LogDirs[0:rf.NewRF]
		} else if gap > 0 {
			// 调大
			left_ava_brokers := []int32{}
			old_brokers := map[int32]bool{}
			for _, r := range p.Replica {
				old_brokers[r] = true
			}
			//logrus.Debug("rf.Brokers:", rf.Brokers)
			//logrus.Debug("old_brokers:", old_brokers)
			for id, _ := range rf.Brokers {
				_, ok := old_brokers[id]
				if !ok {
					left_ava_brokers = append(left_ava_brokers, id)
				}
			}
			//logrus.Debug("left_ava_brokers:", left_ava_brokers)
			//logrus.Debug("gap:", gap)
			new_add_brokers := rf_getN(left_ava_brokers, int(gap))
			new_brokers := p.Replica
			new_brokers = append(new_brokers, new_add_brokers...)
			pa.Replica = new_brokers

			new_add_log_dirs := rf_getNStr(p.LogDirs, int(gap))
			new_log_dirs := p.LogDirs
			new_log_dirs = append(new_log_dirs, new_add_log_dirs...)
			pa.LogDirs = new_log_dirs

		} else {
			return errors.New("equal, no need adjust replica")
		}
		pattr = append(pattr, pa)
	}
	new_pp.Partitions = pattr
	rf.newPP = new_pp
	return nil
}


